// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package elasticsearchexporter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	"github.com/elastic/go-docappender/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/featuregate"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/elasticsearchexporter/internal/elasticsearch"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/elasticsearchexporter/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/elasticsearchexporter/internal/metadatatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/plogtest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/pmetrictest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/ptracetest"
)

// syncOpts makes the exporter return the bulk result to the caller, without batching delay.
func syncOpts(fns ...func(*Config)) []func(*Config) {
	return append([]func(*Config){func(cfg *Config) {
		cfg.QueueBatchConfig.Get().WaitForResult = true
		cfg.QueueBatchConfig.Get().Batch.Get().MinSize = 0
		cfg.Retry.InitialInterval = time.Millisecond
		cfg.Retry.MaxInterval = time.Millisecond
	}}, fns...)
}

func retryOnce(cfg *Config) { cfg.Retry.MaxRetries = 1 }

func splitEveryTwoItems(cfg *Config) {
	batch := cfg.QueueBatchConfig.Get().Batch.Get()
	batch.Sizer = exporterhelper.RequestSizerTypeItems
	batch.MaxSize = 2
}

// newBulkServer starts a fake Elasticsearch that answers every _bulk request
// with the status and body returned by reply for a request with n documents.
func newBulkServer(t *testing.T, reply func(n int) (int, string)) *httptest.Server {
	return newESTestServerBulkHandlerFunc(t, currentESVersion, func(w http.ResponseWriter, r *http.Request) {
		status, body := reply(countBulkRequestDocs(t, r))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	})
}

// bulkItem returns a bulk response item. An empty errType means no error.
func bulkItem(index string, status int, errType string) string {
	if errType == "" {
		return fmt.Sprintf(`{"create":{"_index":%q,"status":%d}}`, index, status)
	}
	return fmt.Sprintf(`{"create":{"_index":%q,"status":%d,"error":{"type":%q}}}`, index, status, errType)
}

func bulkResponse(items ...string) string {
	return fmt.Sprintf(`{"errors":true,"items":[%s]}`, strings.Join(items, ","))
}

// statusFunc answers with the status returned by statusOf for each document, or 201 if it returns 0.
func statusFunc(statusOf func(doc itemRequest) int) bulkHandler {
	return func(docs []itemRequest) ([]itemResponse, error) {
		resp := make([]itemResponse, len(docs))
		for i, doc := range docs {
			if resp[i].Status = statusOf(doc); resp[i].Status == 0 {
				resp[i].Status = http.StatusCreated
			}
		}
		return resp, nil
	}
}

// statusBy answers with the status mapped to the prefix of any of the given string fields.
func statusBy(statusByPrefix map[string]int, fields ...string) bulkHandler {
	return statusFunc(func(doc itemRequest) int {
		for _, v := range gjson.GetManyBytes(doc.Document, fields...) {
			for prefix, status := range statusByPrefix {
				if v.Str != "" && strings.HasPrefix(v.Str, prefix) {
					return status
				}
			}
		}
		return 0
	})
}

// failIfExists answers 400 for documents that contain any of the given paths.
func failIfExists(paths ...string) bulkHandler {
	return statusFunc(func(doc itemRequest) int {
		if slices.ContainsFunc(gjson.GetManyBytes(doc.Document, paths...), gjson.Result.Exists) {
			return http.StatusBadRequest
		}
		return 0
	})
}

// logStatus covers the log body in the otel, ecs and bodymap mapping modes.
func logStatus(statusByPrefix map[string]int) bulkHandler {
	return statusBy(statusByPrefix, "body.text", "message", "msg")
}

func newLogs(bodies ...string) plog.Logs {
	logs := plog.NewLogs()
	records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for _, b := range bodies {
		records.AppendEmpty().Body().SetStr(b)
	}
	return logs
}

func newTraces(spanNames ...string) ptrace.Traces {
	traces := ptrace.NewTraces()
	spans := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
	for _, n := range spanNames {
		spans.AppendEmpty().SetName(n)
	}
	return traces
}

func newMetrics(names ...string) pmetric.Metrics {
	metrics := pmetric.NewMetrics()
	sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	for _, n := range names {
		sm.Metrics().AppendEmpty().SetName(n)
	}
	return metrics
}

func addGauge(sm pmetric.ScopeMetrics, name string, unixSec int64, v float64) pmetric.NumberDataPoint {
	m := sm.Metrics().AppendEmpty()
	m.SetName(name)
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(unixSec, 0)))
	dp.SetDoubleValue(v)
	return dp
}

func setNoIndexHint(attrs pcommon.Map) {
	attrs.PutEmptySlice(elasticsearch.MappingHintsAttrKey).AppendEmpty().SetStr(string(elasticsearch.HintNoIndex))
}

// requirePartialErr asserts that err is a partial error of type E with the
// given permanence, and returns it.
func requirePartialErr[E error](t *testing.T, err error, wantPermanent bool) E {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, wantPermanent, consumererror.IsPermanent(err))
	var partial E
	require.ErrorAs(t, err, &partial)
	return partial
}

func logBodies(ld plog.Logs) (bodies []string) {
	for _, rl := range ld.ResourceLogs().All() {
		for _, sl := range rl.ScopeLogs().All() {
			for _, lr := range sl.LogRecords().All() {
				bodies = append(bodies, lr.Body().AsString())
			}
		}
	}
	return bodies
}

func spanNames(td ptrace.Traces) (names []string) {
	for _, rs := range td.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, sp := range ss.Spans().All() {
				names = append(names, sp.Name())
			}
		}
	}
	return names
}

func metricNames(md pmetric.Metrics) (names []string) {
	for _, rm := range md.ResourceMetrics().All() {
		for _, sm := range rm.ScopeMetrics().All() {
			for _, m := range sm.Metrics().All() {
				names = append(names, m.Name())
			}
		}
	}
	return names
}

func newTestBulkIndexer(t *testing.T, esClient elastictransport.Interface, cfg *Config) bulkIndexer {
	tb, err := metadata.NewTelemetryBuilder(componenttest.NewTelemetry().NewTelemetrySettings())
	require.NoError(t, err)
	bi := newSyncBulkIndexer(esClient, cfg, false, tb, zap.NewNop(), nil)
	t.Cleanup(func() { require.NoError(t, bi.Close(context.WithoutCancel(t.Context()))) })
	return bi
}

// newBackoffBulkIndexer returns an indexer that talks to a server that always answers 429,
// and waits one second between retries.
func newBackoffBulkIndexer(t *testing.T, batchFns ...func(*Config)) bulkIndexer {
	server := newESTestServer(t, func(docs []itemRequest) ([]itemResponse, error) {
		return itemsReportStatus(docs, http.StatusTooManyRequests)
	})
	cfg := withDefaultConfig(append([]func(*Config){func(c *Config) {
		c.Endpoints = []string{server.URL}
		c.Retry.MaxRetries = 2
		c.Retry.InitialInterval = time.Second
		c.Retry.MaxInterval = time.Second
	}}, batchFns...)...)
	esClient, err := newElasticsearchClient(t.Context(), cfg, componenttest.NewNopHost(), componenttest.NewTelemetry().NewTelemetrySettings(), "")
	require.NoError(t, err)
	return newTestBulkIndexer(t, esClient, cfg)
}

func requireFullFallbackOnDeadline(t *testing.T, failures bulkFailures) {
	t.Helper()
	assert.True(t, failures.fallbackFull)
	err := failures.buildError(nil, func(err error, _ []int) error {
		t.Fatal("partial wrapper must not be called on fallbackFull")
		return err
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestPartialErrors_Logs(t *testing.T) {
	t.Parallel()

	// Scope 1: otel with a _noindex record before valid records.
	// Scope 2: bodymap with a non-map body (ErrInvalidTypeForBodyMapMode) before the map records.
	// The skipped records must not shift the tags of the failing record.
	skippedLogs := plog.NewLogs()
	sl1 := skippedLogs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	setNoIndexHint(sl1.LogRecords().AppendEmpty().Attributes())
	sl1.LogRecords().At(0).Body().SetStr("skipped-noindex")
	sl1.LogRecords().AppendEmpty().Body().SetStr("ok-otel")
	sl2 := skippedLogs.ResourceLogs().At(0).ScopeLogs().AppendEmpty()
	sl2.Scope().Attributes().PutStr(elasticsearch.MappingModeAttributeName, "bodymap")
	sl2.LogRecords().AppendEmpty().Body().SetStr("skipped-non-map")
	sl2.LogRecords().AppendEmpty().Body().SetEmptyMap().PutStr("msg", "ok-bodymap")
	sl2.LogRecords().AppendEmpty().Body().SetEmptyMap().PutStr("msg", "fail")

	// Two scopes with different mapping modes are flushed as separate sessions.
	multiModeLogs := newLogs("otel-ok", "otel-fail")
	ecs := multiModeLogs.ResourceLogs().At(0).ScopeLogs().AppendEmpty()
	ecs.Scope().Attributes().PutStr(elasticsearch.MappingModeAttributeName, "ecs")
	ecs.LogRecords().AppendEmpty().Body().SetStr("ecs-ok")
	ecs.LogRecords().AppendEmpty().Body().SetStr("ecs-fail")

	for _, tc := range []struct {
		name          string
		logs          plog.Logs
		opts          []func(*Config)
		statusByBody  map[string]int // by body prefix
		wantPermanent bool
		wantBodies    []string
		unordered     bool
	}{
		{
			name: "permanent-only partial error",
			logs: newLogs("ok-1", "bad", "ok-2"), statusByBody: map[string]int{"bad": http.StatusBadRequest},
			wantPermanent: true, wantBodies: []string{"bad"},
		},
		{
			name: "retryable-only partial error",
			logs: newLogs("ok", "retry-1", "retry-2"), statusByBody: map[string]int{"retry": http.StatusTooManyRequests},
			opts: []func(*Config){retryOnce}, wantBodies: []string{"retry-1", "retry-2"},
		},
		{
			name: "mixed permanent and retryable returns retryable subset only",
			logs: newLogs("ok", "perm", "retry"), statusByBody: map[string]int{"perm": http.StatusBadRequest, "retry": http.StatusTooManyRequests},
			opts: []func(*Config){retryOnce}, wantBodies: []string{"retry"},
		},
		{
			name: "empty retry_on_document_status treats 429 as permanent partial error",
			logs: newLogs("ok", "throttled"), statusByBody: map[string]int{"throttled": http.StatusTooManyRequests},
			opts:          []func(*Config){func(cfg *Config) { cfg.Retry.RetryOnDocumentStatus = []int{} }},
			wantPermanent: true, wantBodies: []string{"throttled"},
		},
		{
			name: "multi-session concurrent flush merges failures in session order",
			logs: multiModeLogs, statusByBody: map[string]int{"otel-fail": http.StatusBadRequest, "ecs-fail": http.StatusBadRequest},
			wantPermanent: true, wantBodies: []string{"otel-fail", "ecs-fail"},
		},
		{
			name: "2 retryable partial splits merge into one consumererror.Logs",
			logs: newLogs("ok-1", "fail-1", "ok-2", "fail-2"), statusByBody: map[string]int{"fail-": http.StatusTooManyRequests},
			opts: []func(*Config){retryOnce, splitEveryTwoItems}, wantBodies: []string{"fail-1", "fail-2"}, unordered: true,
		},
		{
			name: "2 permanent partial splits merge into one permanent consumererror.Logs",
			logs: newLogs("ok-1", "bad-1", "ok-2", "bad-2"), statusByBody: map[string]int{"bad-": http.StatusBadRequest},
			opts: []func(*Config){splitEveryTwoItems}, wantPermanent: true, wantBodies: []string{"bad-1", "bad-2"}, unordered: true,
		},
		{
			name: "1 retryable split and 1 permanent split return only retryable consumererror.Logs",
			logs: newLogs("ok-1", "bad-1", "ok-2", "retry-2"), statusByBody: map[string]int{"bad-1": http.StatusBadRequest, "retry-2": http.StatusTooManyRequests},
			opts: []func(*Config){retryOnce, splitEveryTwoItems}, wantBodies: []string{"retry-2"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := newESTestServer(t, logStatus(tc.statusByBody))
			exp := newTestLogsExporter(t, server.URL, syncOpts(tc.opts...)...)

			partial := requirePartialErr[consumererror.Logs](t, exp.ConsumeLogs(t.Context(), tc.logs), tc.wantPermanent)
			if tc.unordered {
				assert.ElementsMatch(t, tc.wantBodies, logBodies(partial.Data()))
			} else {
				assert.Equal(t, tc.wantBodies, logBodies(partial.Data()))
			}
		})
	}

	t.Run("skipped records preserve tag alignment", func(t *testing.T) {
		t.Parallel()
		server := newESTestServer(t, logStatus(map[string]int{"fail": http.StatusBadRequest}))
		exp := newTestLogsExporter(t, server.URL, syncOpts()...)

		partial := requirePartialErr[consumererror.Logs](t, exp.ConsumeLogs(t.Context(), skippedLogs), true)
		require.Equal(t, 1, partial.Data().LogRecordCount())
		gotLR := partial.Data().ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
		assert.Equal(t, "fail", gotLR.Body().Map().AsRaw()["msg"])
	})

	t.Run("multi-resource scope and schemaURL preservation", func(t *testing.T) {
		t.Parallel()
		server := newESTestServer(t, logStatus(map[string]int{"fail-": http.StatusBadRequest}))
		exp := newTestLogsExporter(t, server.URL, syncOpts()...)

		// Resource 1: scope 1b has the failing record, scope 1a and the ok record are only in the input.
		addResource1 := func(logs plog.Logs, withOK bool) {
			rl := logs.ResourceLogs().AppendEmpty()
			rl.SetSchemaUrl("https://schema/r1")
			rl.Resource().Attributes().PutStr("res", "1")
			if withOK {
				sl1a := rl.ScopeLogs().AppendEmpty()
				sl1a.Scope().SetName("scope1a")
				sl1a.LogRecords().AppendEmpty().Body().SetStr("ok-1a")
			}
			sl := rl.ScopeLogs().AppendEmpty()
			sl.SetSchemaUrl("https://schema/s1b")
			sl.Scope().SetName("scope1b")
			sl.Scope().Attributes().PutStr("scope.attr", "keep")
			if withOK {
				sl.LogRecords().AppendEmpty().Body().SetStr("ok-1b")
			}
			sl.LogRecords().AppendEmpty().Body().SetStr("fail-1b")
		}
		// Resource 0 succeeds completely, so it is omitted from the partial subset.
		logs := newLogs("ok-0")
		logs.ResourceLogs().At(0).SetSchemaUrl("https://schema/r0")
		logs.ResourceLogs().At(0).Resource().Attributes().PutStr("res", "0")
		logs.ResourceLogs().At(0).ScopeLogs().At(0).SetSchemaUrl("https://schema/s0")
		logs.ResourceLogs().At(0).ScopeLogs().At(0).Scope().SetName("scope0")
		addResource1(logs, true)
		want := plog.NewLogs()
		addResource1(want, false)

		partial := requirePartialErr[consumererror.Logs](t, exp.ConsumeLogs(t.Context(), logs), true)
		require.NoError(t, plogtest.CompareLogs(want, partial.Data()))
	})

	t.Run("1 partial split and 1 non-partial error strip partial wrapper", func(t *testing.T) {
		t.Parallel()
		server := newESTestServer(t, logStatus(map[string]int{"bad-1": http.StatusBadRequest}))
		exp := newTestLogsExporter(t, server.URL, syncOpts(splitEveryTwoItems, func(cfg *Config) { cfg.Retry.Enabled = false })...)

		logs := plog.NewLogs()
		sl := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
		sl.Scope().Attributes().PutStr(elasticsearch.MappingModeAttributeName, "bodymap")
		for _, msg := range []string{"ok-1", "bad-1", "ok-2", "route-err"} {
			lr := sl.LogRecords().AppendEmpty()
			lr.Body().SetEmptyMap().PutStr("msg", msg)
			if msg == "route-err" {
				lr.Attributes().PutStr(elasticsearch.DataStreamType, "invalid_type")
			}
		}

		err := exp.ConsumeLogs(t.Context(), logs)
		require.Error(t, err)
		var logsErr consumererror.Logs
		assert.NotErrorAs(t, err, &logsErr)
	})

	t.Run("failed bulk between successful bulks via maxFlushBytes", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		var bulks [][]string
		server := newESTestServer(t, func(docs []itemRequest) ([]itemResponse, error) {
			var bodies []string
			for _, doc := range docs {
				bodies = append(bodies, gjson.GetBytes(doc.Document, "body.text").Str)
			}
			mu.Lock()
			bulks = append(bulks, bodies)
			mu.Unlock()
			if len(docs) == 1 && strings.HasPrefix(bodies[0], "doc-1") {
				return nil, &httpTestError{status: http.StatusRequestEntityTooLarge}
			}
			return itemsAllOK(docs)
		})
		exp := newTestLogsExporter(t, server.URL, syncOpts(func(cfg *Config) {
			cfg.QueueBatchConfig.Get().Batch.Get().Sizer = exporterhelper.RequestSizerTypeBytes
			cfg.QueueBatchConfig.Get().Batch.Get().MaxSize = 1200
		})...)

		pad := strings.Repeat("x", 1100)
		partial := requirePartialErr[consumererror.Logs](t, exp.ConsumeLogs(t.Context(), newLogs("doc-0-"+pad, "doc-1-"+pad, "doc-2-"+pad)), true)
		assert.Equal(t, []string{"doc-1-" + pad}, logBodies(partial.Data()))

		mu.Lock()
		defer mu.Unlock()
		assert.Len(t, bulks, 3)
	})
}

func TestPartialErrors_RequestAndSessionEdgeCases(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		httpStatus    int // 0 means the request succeeds and every document gets docStatus
		docStatus     int
		wantPermanent bool
	}{
		{name: "request 400 not in retry_on_status is permanent", httpStatus: http.StatusBadRequest, wantPermanent: true},
		{name: "request 429 in retry_on_status is retryable", httpStatus: http.StatusTooManyRequests},
		{name: "doc 429 not in retry_on_document_status is permanent", docStatus: http.StatusTooManyRequests, wantPermanent: true},
		{name: "doc 503 in retry_on_document_status is retryable", docStatus: http.StatusServiceUnavailable},
	} {
		t.Run("request vs document status classification/"+tc.name, func(t *testing.T) {
			t.Parallel()
			server := newBulkServer(t, func(n int) (int, string) {
				if tc.httpStatus != 0 {
					return tc.httpStatus, `{"error":{"type":"bulk_error"}}`
				}
				return http.StatusOK, bulkResponse(slices.Repeat([]string{bulkItem("logs", tc.docStatus, "doc_error")}, n)...)
			})
			exp := newTestLogsExporter(t, server.URL, syncOpts(retryOnce, func(cfg *Config) {
				cfg.Retry.RetryOnStatus = []int{http.StatusTooManyRequests}
				cfg.Retry.RetryOnDocumentStatus = []int{http.StatusServiceUnavailable}
			})...)

			partial := requirePartialErr[consumererror.Logs](t, exp.ConsumeLogs(t.Context(), newLogs("doc")), tc.wantPermanent)
			assert.Equal(t, []string{"doc"}, logBodies(partial.Data()))
		})
	}

	t.Run("whole-bulk 413 with no double-counting", func(t *testing.T) {
		t.Parallel()
		server := newBulkServer(t, func(int) (int, string) {
			return http.StatusRequestEntityTooLarge, `{"error":{"type":"too_large"}}`
		})
		ct := componenttest.NewTelemetry()
		cfg := withDefaultConfig(func(cfg *Config) {
			cfg.Endpoints = []string{server.URL}
			cfg.QueueBatchConfig.Get().WaitForResult = true
			cfg.QueueBatchConfig.Get().Batch.Get().MinSize = 0
			cfg.Retry.Enabled = false
		})
		exp, err := NewFactory().CreateLogs(t.Context(), metadatatest.NewSettings(ct), cfg)
		require.NoError(t, err)
		require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))
		t.Cleanup(func() { require.NoError(t, exp.Shutdown(context.WithoutCancel(t.Context()))) })

		partial := requirePartialErr[consumererror.Logs](t, exp.ConsumeLogs(t.Context(), newLogs("a", "b")), true)
		assert.Equal(t, []string{"a", "b"}, logBodies(partial.Data()))

		metadatatest.AssertEqualElasticsearchDocsProcessed(t, ct, []metricdata.DataPoint[int64]{{
			Value: 2,
			Attributes: attribute.NewSet(
				attribute.String("outcome", "failed_client"),
				attribute.Int("http.response.status_code", http.StatusRequestEntityTooLarge),
			),
		}}, metricdatatest.IgnoreTimestamp(), metricdatatest.IgnoreExemplars())
	})

	t.Run("transport error with pending retries only returns retried items", func(t *testing.T) {
		t.Parallel()
		var attempts atomic.Int32
		esResponse := func(body string) (*http.Response, error) {
			return &http.Response{
				Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
				Body:       io.NopCloser(strings.NewReader(body)),
				StatusCode: http.StatusOK,
			}, nil
		}
		esClient, err := elastictransport.New(elastictransport.Config{
			URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
			Transport: &mockTransport{RoundTripFunc: func(r *http.Request) (*http.Response, error) {
				switch {
				case r.URL.Path != "/_bulk":
					return esResponse(`{"version":{"number":"7.17.7"}}`)
				case attempts.Add(1) == 1:
					// First attempt: doc 0 is indexed, doc 1 is rejected and retried.
					return esResponse(bulkResponse(bulkItem("logs", 201, ""), bulkItem("logs", 429, "es_rejected_execution_exception")))
				}
				return nil, errors.New("connection reset")
			}},
		})
		require.NoError(t, err)
		cfg := withDefaultConfig(func(c *Config) {
			c.Endpoints = []string{"http://localhost:9200"}
			c.Retry.MaxRetries = 1
			c.Retry.InitialInterval = time.Millisecond
			c.Retry.MaxInterval = time.Millisecond
		})
		bi := newTestBulkIndexer(t, esClient, cfg)
		session := bi.StartSession(t.Context())
		for i := range 2 {
			require.NoError(t, session.Add(t.Context(), "logs", "", "", strings.NewReader(fmt.Sprintf(`{"id":%d}`, i)), nil, docappender.ActionCreate, i))
		}
		failures := session.Flush(t.Context())
		session.End()

		assert.False(t, failures.fallbackFull)
		assert.Equal(t, []int{1}, uniqueTags(failures.retryableTags))
		assert.Empty(t, failures.permanentTags)
	})

	t.Run("context cancel during retry backoff sets fallbackFull", func(t *testing.T) {
		t.Parallel()
		bi := newBackoffBulkIndexer(t)
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		session := bi.StartSession(ctx)
		require.NoError(t, session.Add(ctx, "logs", "", "", strings.NewReader(`{"id":0}`), nil, docappender.ActionCreate, 0))
		failures := session.Flush(ctx)
		session.End()

		requireFullFallbackOnDeadline(t, failures)
	})

	t.Run("context cancel in Add auto flush sets fallbackFull", func(t *testing.T) {
		t.Parallel()
		bi := newBackoffBulkIndexer(t, func(c *Config) {
			batch := c.QueueBatchConfig.Get().Batch.Get()
			batch.Sizer = exporterhelper.RequestSizerTypeBytes
			batch.MaxSize = 10
		})
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		session := bi.StartSession(ctx)
		addErr := session.Add(ctx, "logs", "", "", strings.NewReader(`{"msg":"large enough to trigger auto flush"}`), nil, docappender.ActionCreate, 0)
		require.ErrorIs(t, addErr, context.DeadlineExceeded)
		failures := session.Flush(ctx)
		session.End()

		requireFullFallbackOnDeadline(t, failures)
	})
}

func TestPartialErrors_Traces(t *testing.T) {
	t.Parallel()

	// parent-span has two events, one of which fails. ok-span has an unrelated event.
	retryEventTraces := newTraces("ok-span", "parent-span")
	spans := retryEventTraces.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	spans.At(0).Events().AppendEmpty().SetName("ok-evt")
	spans.At(1).Events().AppendEmpty().SetName("good-sibling-evt")
	spans.At(1).Events().AppendEmpty().SetName("bad-evt")

	duplicateEventTraces := newTraces("parent-span")
	duplicateEventTraces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Events().AppendEmpty().SetName("bad-evt-1")
	duplicateEventTraces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Events().AppendEmpty().SetName("bad-evt-2")

	for _, tc := range []struct {
		name          string
		traces        ptrace.Traces
		opts          []func(*Config)
		status        bulkHandler
		wantPermanent bool
		wantSpans     []string
		wantEvents    int // events kept on the single returned span, if not zero
	}{
		{
			name:   "span failure returns failed span only",
			traces: newTraces("ok-span", "bad-span"), status: statusBy(map[string]int{"bad-span": http.StatusBadRequest}, "name"),
			wantPermanent: true, wantSpans: []string{"bad-span"},
		},
		{
			name:   "single span event failure retries parent span",
			traces: retryEventTraces, status: statusBy(map[string]int{"bad-evt": http.StatusTooManyRequests}, "event_name"),
			opts: []func(*Config){retryOnce}, wantSpans: []string{"parent-span"}, wantEvents: 2,
		},
		{
			name:   "duplicate tags from multiple span events deduplicate parent span",
			traces: duplicateEventTraces, status: statusBy(map[string]int{"bad-": http.StatusBadRequest}, "event_name"),
			wantPermanent: true, wantSpans: []string{"parent-span"}, wantEvents: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := newESTestServer(t, tc.status)
			exp := newTestTracesExporter(t, server.URL, syncOpts(tc.opts...)...)

			partial := requirePartialErr[consumererror.Traces](t, exp.ConsumeTraces(t.Context(), tc.traces), tc.wantPermanent)
			assert.Equal(t, tc.wantSpans, spanNames(partial.Data()))
			assert.Equal(t, len(tc.wantSpans), partial.Data().SpanCount())
			if tc.wantEvents > 0 {
				assert.Equal(t, tc.wantEvents, partial.Data().ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Events().Len())
			}
		})
	}

	t.Run("noindex and resource scope preservation", func(t *testing.T) {
		t.Parallel()
		server := newESTestServer(t, statusBy(map[string]int{"fail-span": http.StatusBadRequest}, "name"))
		exp := newTestTracesExporter(t, server.URL, syncOpts()...)

		// Resource 0 has only a _noindex span. Resource 1 has an ok span with a _noindex event, and the failing span.
		addResource1 := func(traces ptrace.Traces, withOK bool) {
			rs := traces.ResourceSpans().AppendEmpty()
			rs.SetSchemaUrl("https://schema/tr1")
			rs.Resource().Attributes().PutStr("service", "s1")
			ss := rs.ScopeSpans().AppendEmpty()
			ss.SetSchemaUrl("https://schema/ts1")
			ss.Scope().SetName("trace-scope")
			if withOK {
				okSpan := ss.Spans().AppendEmpty()
				okSpan.SetName("ok-span")
				noindexEvt := okSpan.Events().AppendEmpty()
				noindexEvt.SetName("skipped-evt")
				setNoIndexHint(noindexEvt.Attributes())
			}
			ss.Spans().AppendEmpty().SetName("fail-span")
		}
		traces := newTraces("skipped-span")
		traces.ResourceSpans().At(0).SetSchemaUrl("https://schema/tr0")
		traces.ResourceSpans().At(0).Resource().Attributes().PutStr("service", "s0")
		setNoIndexHint(traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes())
		addResource1(traces, true)
		want := ptrace.NewTraces()
		addResource1(want, false)

		partial := requirePartialErr[consumererror.Traces](t, exp.ConsumeTraces(t.Context(), traces), true)
		require.NoError(t, ptracetest.CompareTraces(want, partial.Data()))
	})
}

func TestPartialErrors_Metrics(t *testing.T) {
	// Not parallel: the exemplar subtest toggles a global feature gate.

	t.Run("subset extraction preserves metadata temporality monotonicity and schemaURLs", func(t *testing.T) {
		t.Parallel()
		server := newESTestServer(t, failIfExists("metrics.m_fail"))
		exp := newTestMetricsExporter(t, server.URL, syncOpts()...)

		newInput := func(withOK bool) pmetric.Metrics {
			metrics := pmetric.NewMetrics()
			rm := metrics.ResourceMetrics().AppendEmpty()
			rm.SetSchemaUrl("https://schema/mr")
			rm.Resource().Attributes().PutStr("res", "val")
			sm := rm.ScopeMetrics().AppendEmpty()
			sm.SetSchemaUrl("https://schema/ms")
			sm.Scope().SetName("mscope")
			if withOK {
				addGauge(sm, "m_ok", 1, 1)
			}
			failM := sm.Metrics().AppendEmpty()
			failM.SetName("m_fail")
			failM.SetDescription("fail desc")
			failM.SetUnit("ms")
			failM.Metadata().PutStr("meta", "k")
			sum := failM.SetEmptySum()
			sum.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
			sum.SetIsMonotonic(true)
			dp := sum.DataPoints().AppendEmpty()
			dp.SetIntValue(42)
			dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(10, 0)))
			return metrics
		}

		partial := requirePartialErr[consumererror.Metrics](t, exp.ConsumeMetrics(t.Context(), newInput(true)), true)
		require.NoError(t, pmetrictest.CompareMetrics(newInput(false), partial.Data()))
	})

	t.Run("grouped multiple metrics fail together", func(t *testing.T) {
		t.Parallel()
		server := newESTestServer(t, failIfExists("metrics.g1"))
		exp := newTestMetricsExporter(t, server.URL, syncOpts()...)

		metrics := pmetric.NewMetrics()
		sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
		addGauge(sm, "g1", 100, 1)
		addGauge(sm, "g2", 100, 2)
		addGauge(sm, "separate_ok", 200, 3)

		partial := requirePartialErr[consumererror.Metrics](t, exp.ConsumeMetrics(t.Context(), metrics), true)
		assert.Equal(t, []string{"g1", "g2"}, metricNames(partial.Data()))
	})

	t.Run("all metric types and skipped ordinals preserve alignment", func(t *testing.T) {
		server := newESTestServerWithVersion(t, "9.3.0", statusFunc(func(doc itemRequest) int {
			if gjson.GetBytes(doc.Document, "metrics.summary_fail.sum").Float() == 99 {
				return http.StatusBadRequest
			}
			return 0
		}))
		exp := newTestMetricsExporter(t, server.URL, syncOpts()...)

		metrics := pmetric.NewMetrics()
		sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
		add := func(name string) pmetric.Metric {
			m := sm.Metrics().AppendEmpty()
			m.SetName(name)
			return m
		}

		cumulative, delta := pmetric.AggregationTemporalityCumulative, pmetric.AggregationTemporalityDelta
		expHistogram := func(name string, temporality pmetric.AggregationTemporality, zeroCounts ...uint64) {
			eh := add(name).SetEmptyExponentialHistogram()
			eh.SetAggregationTemporality(temporality)
			for _, z := range zeroCounts {
				eh.DataPoints().AppendEmpty().SetZeroCount(z)
			}
		}
		histogram := func(name string, temporality pmetric.AggregationTemporality) pmetric.HistogramDataPointSlice {
			h := add(name).SetEmptyHistogram()
			h.SetAggregationTemporality(temporality)
			return h.DataPoints()
		}

		add("empty") // 0 dps
		// Sum with NaN (skipped by validateNumberDP), a _noindex dp and a valid dp.
		sumDps := add("sum_ok").SetEmptySum().DataPoints()
		sumDps.AppendEmpty().SetDoubleValue(math.NaN())
		noindexDP := sumDps.AppendEmpty()
		noindexDP.SetDoubleValue(1)
		setNoIndexHint(noindexDP.Attributes())
		sumDps.AppendEmpty().SetDoubleValue(2)
		// Gauge with a valueless dp (skipped) and a valid dp.
		gaugeDps := add("gauge_ok").SetEmptyGauge().DataPoints()
		gaugeDps.AppendEmpty()
		gaugeDps.AppendEmpty().SetDoubleValue(3)
		// Cumulative exponential histograms and histograms are skipped when ES < 9.5.0.
		expHistogram("cum_eh_skipped", cumulative, 1, 2)
		expHistogram("delta_eh_ok", delta, 1)
		histogram("cum_h_skipped", cumulative).AppendEmpty().BucketCounts().FromRaw([]uint64{1})
		// Delta Histogram with invalid bounds (skipped) and a valid dp.
		deltaDps := histogram("delta_h_ok", delta)
		badH := deltaDps.AppendEmpty()
		badH.ExplicitBounds().FromRaw([]float64{3, 1})
		badH.BucketCounts().FromRaw([]uint64{1, 1, 1})
		goodH := deltaDps.AppendEmpty()
		goodH.ExplicitBounds().FromRaw([]float64{1, 2})
		goodH.BucketCounts().FromRaw([]uint64{1, 2, 3})
		// Summary: dp 0 succeeds and dp 1 fails (different timestamps, so separate groups).
		summaryDps := add("summary_fail").SetEmptySummary().DataPoints()
		for i, sum := range []float64{1, 99} {
			dp := summaryDps.AppendEmpty()
			dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(int64(10*(i+1)), 0)))
			dp.SetSum(sum)
			dp.SetCount(uint64(i + 1))
		}

		partial := requirePartialErr[consumererror.Metrics](t, exp.ConsumeMetrics(t.Context(), metrics), true)
		assert.Equal(t, []string{"summary_fail"}, metricNames(partial.Data()))
		gotDPs := partial.Data().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Summary().DataPoints()
		require.Equal(t, 1, gotDPs.Len())
		assert.InDelta(t, 99.0, gotDPs.At(0).Sum(), 1e-9)
	})

	t.Run("exemplar failure retries data point group", func(t *testing.T) {
		require.NoError(t, featuregate.GlobalRegistry().Set("exporter.elasticsearch.Exemplars", true))
		t.Cleanup(func() { _ = featuregate.GlobalRegistry().Set("exporter.elasticsearch.Exemplars", false) })

		server := newESTestServerWithVersion(t, "9.6.0", statusFunc(func(doc itemRequest) int {
			if strings.HasPrefix(actionJSONToIndex(t, doc.Action), "exemplars-") {
				return http.StatusTooManyRequests
			}
			return 0
		}))
		exp := newTestMetricsExporter(t, server.URL, syncOpts(retryOnce)...)

		metrics := pmetric.NewMetrics()
		sm := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
		addGauge(sm, "m_no_exemplar", 10, 1)
		ex := addGauge(sm, "m_with_exemplar", 20, 2).Exemplars().AppendEmpty()
		ex.SetDoubleValue(2)
		ex.SetTraceID(pcommon.TraceID{1})
		ex.SetSpanID(pcommon.SpanID{1})

		partial := requirePartialErr[consumererror.Metrics](t, exp.ConsumeMetrics(t.Context(), metrics), false)
		assert.Equal(t, []string{"m_with_exemplar"}, metricNames(partial.Data()))
	})

	t.Run("multiple mapping modes and resources", func(t *testing.T) {
		t.Parallel()
		server := newESTestServer(t, failIfExists("metrics.otel_fail", "ecs.fail"))
		exp := newTestMetricsExporter(t, server.URL, syncOpts()...)

		addResource := func(metrics pmetric.Metrics, n string) pmetric.ResourceMetrics {
			rm := metrics.ResourceMetrics().AppendEmpty()
			rm.SetSchemaUrl("https://schema/r" + n)
			rm.Resource().Attributes().PutStr("service.name", "svc-"+n)
			return rm
		}
		addECSScope := func(rm pmetric.ResourceMetrics, name string) pmetric.ScopeMetrics {
			sm := rm.ScopeMetrics().AppendEmpty()
			sm.Scope().SetName(name)
			sm.Scope().Attributes().PutStr(elasticsearch.MappingModeAttributeName, "ecs")
			return sm
		}
		addECSFail := func(sm pmetric.ScopeMetrics) {
			m := sm.Metrics().AppendEmpty()
			m.SetName("ecs.fail")
			dp := m.SetEmptySum().DataPoints().AppendEmpty()
			dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(40, 0)))
			dp.SetIntValue(4)
		}

		// Resource 0: otel scope (one ok, one fail) and ecs scope (ok).
		metrics := pmetric.NewMetrics()
		rm0 := addResource(metrics, "0")
		sm0Otel := rm0.ScopeMetrics().AppendEmpty()
		sm0Otel.Scope().SetName("otel-scope")
		addGauge(sm0Otel, "otel_ok", 10, 1)
		addGauge(sm0Otel, "otel_fail", 20, 2)
		addGauge(addECSScope(rm0, "ecs-scope-0"), "ecs.ok", 30, 3)
		// Resource 1: ecs scope (fail) and otel scope (ok).
		rm1 := addResource(metrics, "1")
		addECSFail(addECSScope(rm1, "ecs-scope-1"))
		sm1Otel := rm1.ScopeMetrics().AppendEmpty()
		sm1Otel.Scope().SetName("otel-scope-1")
		addGauge(sm1Otel, "otel_ok_1", 50, 5)

		want := pmetric.NewMetrics()
		wantSM0 := addResource(want, "0").ScopeMetrics().AppendEmpty()
		wantSM0.Scope().SetName("otel-scope")
		addGauge(wantSM0, "otel_fail", 20, 2)
		addECSFail(addECSScope(addResource(want, "1"), "ecs-scope-1"))

		partial := requirePartialErr[consumererror.Metrics](t, exp.ConsumeMetrics(t.Context(), metrics), true)
		require.NoError(t, pmetrictest.CompareMetrics(want, partial.Data()))
	})
}

func TestPartialErrors_ConflictSuppression(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name                   string
		index                  string
		suppressConflictErrors bool
		wantErr                bool
	}{
		{name: "suppressed by config", index: "logs-generic-default", suppressConflictErrors: true},
		{name: "suppressed profiling stackframes", index: ".profiling-stackframes-000001"},
		{name: "suppressed profiling stacktraces", index: ".profiling-stacktraces-000001"},
		{name: "suppressed profiling datastream", index: ".ds-profiling-events-000001"},
		{name: "unsuppressed returns permanent partial error", index: "logs-generic-default", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := newBulkServer(t, func(int) (int, string) {
				return http.StatusOK, bulkResponse(bulkItem(tc.index, http.StatusConflict, "version_conflict_engine_exception"))
			})
			exp := newTestLogsExporter(t, server.URL, syncOpts(func(cfg *Config) {
				cfg.SuppressConflictErrors = tc.suppressConflictErrors
			})...)

			err := exp.ConsumeLogs(t.Context(), newLogs("conflict-doc"))
			if !tc.wantErr {
				require.NoError(t, err)
				return
			}
			partial := requirePartialErr[consumererror.Logs](t, err, true)
			assert.Equal(t, []string{"conflict-doc"}, logBodies(partial.Data()))
		})
	}
}

func TestPartialErrors_ProfilesReturnFullBatchError(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		status        int
		wantPermanent bool
	}{
		{name: "permanent profile document error", status: http.StatusBadRequest, wantPermanent: true},
		{name: "retryable profile request error", status: http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := newBulkServer(t, func(n int) (int, string) {
				if tc.status == http.StatusServiceUnavailable {
					return tc.status, `{"error":"unavailable"}`
				}
				return http.StatusOK, bulkResponse(slices.Repeat([]string{bulkItem("profiling-events", tc.status, "bad")}, n)...)
			})
			exp := newTestProfilesExporter(t, server.URL, func(cfg *Config) {
				cfg.QueueBatchConfig.Get().WaitForResult = true
				cfg.QueueBatchConfig.Get().Batch.Get().MinSize = 0
				cfg.Retry.Enabled = false
			})

			err := exp.ConsumeProfiles(t.Context(), basicProfiles())
			require.Error(t, err)
			assert.Equal(t, tc.wantPermanent, consumererror.IsPermanent(err))
			var logsErr consumererror.Logs
			var tracesErr consumererror.Traces
			var metricsErr consumererror.Metrics
			assert.NotErrorAs(t, err, &logsErr)
			assert.NotErrorAs(t, err, &tracesErr)
			assert.NotErrorAs(t, err, &metricsErr)
		})
	}
}

func TestBulkFailuresBuildError(t *testing.T) {
	t.Parallel()

	retryErr := errors.New("retryable")
	permErr := errors.New("permanent")
	extraRetryErr := errors.New("extra retryable")
	extraPermErr := consumererror.NewPermanent(errors.New("extra permanent"))

	for _, tc := range []struct {
		name          string
		failures      func(f *bulkFailures)
		otherErrs     []error
		noWrap        bool
		wantNil       bool
		wantErrIs     []error
		wantNotErrIs  []error
		wantPermanent bool
		wantTags      []int // tags passed to the partial wrapper, nil if it must not be called
	}{
		{
			name:    "empty returns nil",
			wantNil: true,
		},
		{
			name: "fallbackFull retryable overrides permanent",
			failures: func(f *bulkFailures) {
				f.recordPermanent(permErr, 0)
				f.recordRetryable(retryErr, 1)
				f.recordFallback(nil)
			},
			wantErrIs: []error{retryErr}, wantNotErrIs: []error{permErr},
		},
		{
			name: "fallbackFull permanent only",
			failures: func(f *bulkFailures) {
				f.recordPermanent(permErr, 0)
				f.recordFallback(nil)
			},
			wantErrIs: []error{permErr}, wantPermanent: true,
		},
		{
			name:      "otherErrs mixed joined normalized to retryable",
			failures:  func(f *bulkFailures) { f.recordPermanent(permErr, 0) },
			otherErrs: []error{nil, errors.Join(extraPermErr, extraRetryErr)},
			wantErrIs: []error{extraRetryErr}, wantNotErrIs: []error{extraPermErr},
		},
		{
			name:      "otherErrs permanent combined with bulk permanent",
			failures:  func(f *bulkFailures) { f.recordPermanent(permErr, 0) },
			otherErrs: []error{extraPermErr},
			wantErrIs: []error{permErr, extraPermErr}, wantPermanent: true,
		},
		{
			name:     "wrap nil falls back to full error",
			failures: func(f *bulkFailures) { f.recordRetryable(retryErr, 0) },
			noWrap:   true, wantErrIs: []error{retryErr},
		},
		{
			name: "partial retryable deduplicates and sorts tags and drops permanent",
			failures: func(f *bulkFailures) {
				f.recordPermanent(permErr, 5, 6)
				f.recordRetryable(retryErr, 3, 1, 3, 2)
			},
			wantErrIs: []error{retryErr}, wantNotErrIs: []error{permErr}, wantTags: []int{1, 2, 3},
		},
		{
			name:      "partial permanent wraps with permanent",
			failures:  func(f *bulkFailures) { f.recordPermanent(permErr, 4, 2, 4) },
			wantErrIs: []error{permErr}, wantPermanent: true, wantTags: []int{2, 4},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var f bulkFailures
			if tc.failures != nil {
				tc.failures(&f)
			}
			var gotTags []int
			wrap := func(err error, tags []int) error {
				gotTags = slices.Clone(tags)
				return consumererror.NewLogs(fmt.Errorf("%w tags=%v", err, tags), plog.NewLogs())
			}
			if tc.noWrap {
				wrap = nil
			}

			err := f.buildError(tc.otherErrs, wrap)
			if tc.wantNil {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, want := range tc.wantErrIs {
				require.ErrorIs(t, err, want)
			}
			for _, notWant := range tc.wantNotErrIs {
				assert.NotErrorIs(t, err, notWant)
			}
			assert.Equal(t, tc.wantPermanent, consumererror.IsPermanent(err))
			assert.Equal(t, tc.wantTags, gotTags)
			var logsErr consumererror.Logs
			if tc.wantTags != nil {
				assert.ErrorAs(t, err, &logsErr)
			} else {
				assert.NotErrorAs(t, err, &logsErr)
			}
		})
	}
}

func TestPartialErrors_NormalizeSplitResults(t *testing.T) {
	t.Parallel()

	t.Run("traces merges and strips splits", func(t *testing.T) {
		t.Parallel()
		e1 := consumererror.NewPermanent(consumererror.NewTraces(errors.New("err1"), newTraces("s1")))
		e2 := consumererror.NewPermanent(consumererror.NewTraces(errors.New("err2"), newTraces("s2")))

		merged := requirePartialErr[consumererror.Traces](t, normalizeTracesExportResult(errors.Join(e1, e2)), true)
		assert.Equal(t, []string{"s1", "s2"}, spanNames(merged.Data()))

		stripped := normalizeTracesExportResult(errors.Join(e1, consumererror.NewPermanent(errors.New("non-partial"))))
		require.Error(t, stripped)
		assert.True(t, consumererror.IsPermanent(stripped))
		var tracesErr consumererror.Traces
		assert.NotErrorAs(t, stripped, &tracesErr)
	})

	t.Run("metrics merges and strips splits", func(t *testing.T) {
		t.Parallel()
		e1 := consumererror.NewMetrics(errors.New("err1"), newMetrics("m1"))
		e2 := consumererror.NewMetrics(errors.New("err2"), newMetrics("m2"))

		merged := requirePartialErr[consumererror.Metrics](t, normalizeMetricsExportResult(errors.Join(e1, e2)), false)
		assert.Equal(t, 2, merged.Data().ResourceMetrics().Len())

		stripped := normalizeMetricsExportResult(errors.Join(e1, errors.New("non-partial")))
		require.Error(t, stripped)
		assert.False(t, consumererror.IsPermanent(stripped))
		var metricsErr consumererror.Metrics
		assert.NotErrorAs(t, stripped, &metricsErr)
	})
}
