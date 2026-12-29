// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package kafkareceiver

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.opentelemetry.io/otel/attribute"

	"github.com/open-telemetry/opentelemetry-collector-contrib/internal/kafka/kafkatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver/internal/metadata"
)

const observerTopic = "otlp_spans"

// observedEvent is one call to a recordingObserver. kind is "committed" or
// "released". committed events carry one partition and its next offset.
type observedEvent struct {
	kind       string
	topic      string
	partitions []int32
	next       int64
	lost       bool
}

func committed(partition int32, next int64) observedEvent {
	return committedOn(observerTopic, partition, next)
}

func committedOn(topic string, partition int32, next int64) observedEvent {
	return observedEvent{kind: "committed", topic: topic, partitions: []int32{partition}, next: next}
}

func released(lost bool, partitions ...int32) observedEvent {
	return releasedOn(observerTopic, lost, partitions...)
}

func releasedOn(topic string, lost bool, partitions ...int32) observedEvent {
	return observedEvent{kind: "released", topic: topic, partitions: partitions, lost: lost}
}

// recordingObserver is an OffsetObserver extension that records its calls.
type recordingObserver struct {
	component.StartFunc
	component.ShutdownFunc

	mu     sync.Mutex
	events []observedEvent
}

func (o *recordingObserver) OnCommitted(topic string, partition int32, nextOffset int64) {
	o.add(observedEvent{kind: "committed", topic: topic, partitions: []int32{partition}, next: nextOffset})
}

func (o *recordingObserver) OnPartitionsReleased(topic string, partitions []int32, lost bool) {
	o.add(releasedOn(topic, lost, partitions...))
}

func (o *recordingObserver) add(e observedEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, e)
}

func (o *recordingObserver) snapshot() []observedEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]observedEvent(nil), o.events...)
}

func (o *recordingObserver) waitFor(t *testing.T, msg string, ok func([]observedEvent) bool) {
	t.Helper()
	require.Eventually(t, func() bool { return ok(o.snapshot()) }, 10*time.Second, 5*time.Millisecond, msg)
}

func (o *recordingObserver) waitForEvent(t *testing.T, want observedEvent) {
	t.Helper()
	o.waitFor(t, "event not observed", func(events []observedEvent) bool {
		for _, e := range events {
			if assert.ObjectsAreEqual(want, e) {
				return true
			}
		}
		return false
	})
}

// observerMode is a way of committing offsets.
type observerMode struct {
	name        string
	independent bool
	autocommit  bool
	crossFetch  bool
}

var observerModes = []observerMode{
	{name: "legacy autocommit", autocommit: true},
	{name: "legacy autocommit disabled"},
	{name: "independent autocommit", independent: true, autocommit: true},
	{name: "independent autocommit cross_fetch", independent: true, autocommit: true, crossFetch: true},
}

type observerEnv struct {
	cluster  *kfake.Cluster
	cfg      *Config
	producer *kgo.Client
}

// newObserverEnv returns a fake cluster with one topic and a receiver config
// that only commits when the test (or a revoke) makes it. Autocommit runs every
// hour unless the mode disables it.
func newObserverEnv(t *testing.T, partitions int32, mode observerMode, extraTopics ...string) *observerEnv {
	t.Helper()
	topics := append([]string{observerTopic}, extraTopics...)
	cluster, clientConfig := kafkatest.NewCluster(t, kfake.SeedTopics(partitions, topics...))
	producer, err := kgo.NewClient(
		kgo.SeedBrokers(clientConfig.Brokers...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	t.Cleanup(func() { deleteConsumerGroups(t, producer) })

	cfg := createDefaultConfig().(*Config)
	cfg.ClientConfig = clientConfig
	cfg.ConsumerConfig.InitialOffset = "earliest"
	cfg.ConsumerConfig.MaxFetchWait = 10 * time.Millisecond
	cfg.ConsumerConfig.GroupID = t.Name()
	cfg.ConsumerConfig.AutoCommit.Enable = mode.autocommit
	cfg.ConsumerConfig.AutoCommit.Interval = time.Hour
	cfg.MessageMarking.After = true
	cfg.PartitionProcessing.Independent = mode.independent
	if mode.crossFetch {
		cfg.PartitionProcessing.MaxInFlight = MaxInFlightConfig{
			Records: 4,
			Bytes:   1 << 20,
			Window:  InFlightWindowCrossFetch,
		}
	}
	require.NoError(t, cfg.Validate())
	return &observerEnv{cluster: cluster, cfg: cfg, producer: producer}
}

func (e *observerEnv) produce(t *testing.T, partition int32, count int) {
	t.Helper()
	e.produceTo(t, observerTopic, partition, count)
}

func (e *observerEnv) produceTo(t *testing.T, topic string, partition int32, count int) {
	t.Helper()
	for range count {
		require.NoError(t, e.producer.ProduceSync(t.Context(), &kgo.Record{
			Topic:     topic,
			Partition: partition,
			Value:     []byte("v"),
		}).FirstErr())
	}
}

// groupOffset returns the offset the broker holds for the partition.
func (e *observerEnv) groupOffset(t *testing.T, partition int32) int64 {
	t.Helper()
	return e.groupOffsetOf(t, e.cfg.ConsumerConfig.GroupID, observerTopic, partition)
}

func (e *observerEnv) groupOffsetOf(t *testing.T, group, topic string, partition int32) int64 {
	t.Helper()
	offsets, err := kadm.NewClient(e.producer).FetchOffsets(t.Context(), group)
	require.NoError(t, err)
	o, ok := offsets.Lookup(topic, partition)
	require.True(t, ok)
	return o.At
}

// start starts a consumer that consumes successfully and counts records. The
// observer is nil to run without offset_observer.
func (e *observerEnv) start(t *testing.T, observer component.Component) (*franzConsumer, *atomic.Int64) {
	t.Helper()
	return e.startOn(t, observer, e.cfg.ConsumerConfig.GroupID, observerTopic)
}

// startOn is start for a consumer group that reads the given topics.
func (e *observerEnv) startOn(t *testing.T, observer component.Component, group string, topics ...string) (*franzConsumer, *atomic.Int64) {
	t.Helper()
	cfg := *e.cfg
	cfg.ConsumerConfig.GroupID = group
	host := componenttest.NewNopHost()
	if observer != nil {
		id := component.MustNewID("offset_observer")
		cfg.OffsetObserver = &id
		host = extensionsHost{id: observer}
	}
	var consumed atomic.Int64
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessageFunc, error) {
		return func(context.Context, *kgo.Record, attribute.Set, *partitionTelemetry) error {
			consumed.Add(1)
			return nil
		}, nil
	}
	settings, _, _ := mustNewSettings(t)
	c, err := newFranzKafkaConsumer(&cfg, settings, topics, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, c.Start(t.Context(), host))
	t.Cleanup(func() { require.NoError(t, c.Shutdown(context.Background())) }) //nolint:usetesting // t.Context is canceled during cleanup
	return c, &consumed
}

// waitMarked waits until the partition has marked next, which stays
// uncommitted as long as nothing commits.
func waitMarked(t *testing.T, c *franzConsumer, partition int32, next int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		return c.client.MarkedOffsets()[observerTopic][partition].Offset == next
	}, 10*time.Second, 5*time.Millisecond, "partition %d did not mark offset %d", partition, next)
}

func TestOffsetObserverCommitted(t *testing.T) {
	for _, mode := range observerModes {
		t.Run(mode.name, func(t *testing.T) {
			env := newObserverEnv(t, 1, mode)
			env.cfg.ConsumerConfig.AutoCommit.Interval = 100 * time.Millisecond
			env.produce(t, 0, 3)
			observer := &recordingObserver{}
			env.start(t, observer)

			observer.waitForEvent(t, committed(0, 3))
			// Only commits were reported, and they never go back.
			previous := int64(0)
			for _, e := range observer.snapshot() {
				require.Equal(t, "committed", e.kind)
				require.GreaterOrEqual(t, e.next, previous)
				previous = e.next
			}
			assert.Equal(t, int64(3), env.groupOffset(t, 0))
		})
	}
}

func TestOffsetObserverShutdownReportsFinalCommitThenReleased(t *testing.T) {
	for _, mode := range observerModes {
		t.Run(mode.name, func(t *testing.T) {
			env := newObserverEnv(t, 1, mode)
			env.produce(t, 0, 3)
			observer := &recordingObserver{}
			c, _ := env.start(t, observer)
			if mode.autocommit {
				waitMarked(t, c, 0, 3)
				require.Empty(t, observer.snapshot(), "the hourly autocommit must not have run")
			} else {
				observer.waitForEvent(t, committed(0, 3))
			}

			require.NoError(t, c.Shutdown(t.Context()))

			events := observer.snapshot()
			require.GreaterOrEqual(t, len(events), 2)
			assert.Equal(t, released(false, 0), events[len(events)-1])
			for _, e := range events[:len(events)-1] {
				assert.Equal(t, committed(0, 3), e)
			}
			assert.Equal(t, int64(3), env.groupOffset(t, 0))
		})
	}
}

func TestOffsetObserverRebalanceReportsFinalCommitThenReleased(t *testing.T) {
	for _, mode := range observerModes {
		t.Run(mode.name, func(t *testing.T) {
			env := newObserverEnv(t, 2, mode)
			env.produce(t, 0, 2)
			env.produce(t, 1, 2)
			first := &recordingObserver{}
			c, _ := env.start(t, first)
			if mode.autocommit {
				waitMarked(t, c, 0, 2)
				waitMarked(t, c, 1, 2)
			} else {
				first.waitForEvent(t, committed(0, 2))
				first.waitForEvent(t, committed(1, 2))
			}

			// A second member of the group takes over at least one partition.
			env.start(t, &recordingObserver{})
			first.waitFor(t, "no partition released", func(events []observedEvent) bool {
				for _, e := range events {
					if e.kind == "released" {
						return true
					}
				}
				return false
			})

			// A partition is released only after its final commit was reported,
			// and nothing is reported for it afterwards.
			committedNext := map[int32]int64{}
			releasedSeen := map[int32]bool{}
			for _, e := range first.snapshot() {
				switch e.kind {
				case "committed":
					require.False(t, releasedSeen[e.partitions[0]], "commit reported after release: %+v", e)
					committedNext[e.partitions[0]] = e.next
				case "released":
					require.False(t, e.lost)
					for _, p := range e.partitions {
						require.Equal(t, int64(2), committedNext[p], "partition %d released before its final commit", p)
						releasedSeen[p] = true
					}
				}
			}
		})
	}
}

func TestOffsetObserverLostReportsReleasedWithoutCommit(t *testing.T) {
	for _, mode := range observerModes {
		t.Run(mode.name, func(t *testing.T) {
			env := newObserverEnv(t, 1, mode)
			env.produce(t, 0, 3)
			observer := &recordingObserver{}
			c, consumed := env.start(t, observer)
			if mode.autocommit {
				waitMarked(t, c, 0, 3)
			} else {
				observer.waitForEvent(t, committed(0, 3))
			}
			require.Equal(t, int64(3), consumed.Load())
			beforeLoss := len(observer.snapshot())

			c.lost(t.Context(), nil, map[string][]int32{observerTopic: {0}}, true)
			// A repeated loss has nothing left to release.
			c.lost(t.Context(), nil, map[string][]int32{observerTopic: {0}}, true)

			assert.Equal(t, []observedEvent{released(true, 0)}, observer.snapshot()[beforeLoss:])
		})
	}
}

func TestOffsetObserverShutdownWaitsForInFlightAutoCommit(t *testing.T) {
	for _, mode := range observerModes {
		if !mode.autocommit {
			continue
		}
		t.Run(mode.name, func(t *testing.T) {
			env := newObserverEnv(t, 1, mode)
			env.cfg.ConsumerConfig.AutoCommit.Interval = 100 * time.Millisecond

			inFlight := make(chan struct{})
			releaseCommit := make(chan struct{})
			var intercepted atomic.Bool
			env.cluster.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
				if intercepted.CompareAndSwap(false, true) {
					close(inFlight)
					select {
					case <-releaseCommit:
					case <-t.Context().Done():
					}
				}
				return nil, nil, false
			})

			env.produce(t, 0, 3)
			observer := &recordingObserver{}
			c, _ := env.start(t, observer)

			select {
			case <-inFlight:
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for in-flight autocommit")
			}

			shutdownDone := make(chan error, 1)
			go func() {
				shutdownDone <- c.Shutdown(t.Context())
			}()

			// While the autocommit response is held at the broker, Shutdown must
			// not return and OnPartitionsReleased must not run yet.
			require.Never(t, func() bool {
				select {
				case err := <-shutdownDone:
					t.Errorf("Shutdown returned before in-flight autocommit finished: %v", err)
					return true
				default:
				}
				for _, e := range observer.snapshot() {
					if e.kind == "released" {
						return true
					}
				}
				return false
			}, 50*time.Millisecond, 5*time.Millisecond)

			close(releaseCommit)
			select {
			case err := <-shutdownDone:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for Shutdown")
			}

			events := observer.snapshot()
			require.GreaterOrEqual(t, len(events), 2)
			assert.Equal(t, released(false, 0), events[len(events)-1])
			for _, e := range events[:len(events)-1] {
				assert.Equal(t, committed(0, 3), e)
			}
			assert.Equal(t, int64(3), env.groupOffset(t, 0))
		})
	}
}

func TestOffsetObserverPartialCooperativeRebalance(t *testing.T) {
	for _, mode := range observerModes {
		t.Run(mode.name, func(t *testing.T) {
			env := newObserverEnv(t, 2, mode)
			if mode.autocommit {
				env.cfg.ConsumerConfig.AutoCommit.Interval = 100 * time.Millisecond
			}
			env.produce(t, 0, 2)
			env.produce(t, 1, 2)
			first := &recordingObserver{}
			env.start(t, first)
			first.waitForEvent(t, committed(0, 2))
			first.waitForEvent(t, committed(1, 2))

			// A second member joins and takes one partition via cooperative rebalance.
			env.start(t, &recordingObserver{})
			var revokedP int32 = -1
			first.waitFor(t, "partition not released", func(events []observedEvent) bool {
				for _, e := range events {
					if e.kind == "released" {
						require.False(t, e.lost)
						require.Len(t, e.partitions, 1)
						revokedP = e.partitions[0]
						return true
					}
				}
				return false
			})
			keptP := 1 - revokedP

			// Produce more records on the kept partition after rebalance.
			env.produce(t, keptP, 3)
			first.waitForEvent(t, committed(keptP, 5))

			var sawRevokedRelease bool
			var prevKeptNext int64
			for _, e := range first.snapshot() {
				switch e.kind {
				case "released":
					assert.Equal(t, []int32{revokedP}, e.partitions)
					assert.False(t, e.lost)
					sawRevokedRelease = true
				case "committed":
					p := e.partitions[0]
					if p == revokedP {
						require.False(t, sawRevokedRelease, "commit reported for revoked partition after release: %+v", e)
					}
					if p == keptP {
						require.GreaterOrEqual(t, e.next, prevKeptNext)
						prevKeptNext = e.next
					}
				}
			}
			assert.Equal(t, int64(5), env.groupOffset(t, keptP))
		})
	}
}

func TestOffsetObserverMarkBeforeConsume(t *testing.T) {
	for _, mode := range []observerMode{observerModes[0], observerModes[1]} {
		t.Run(mode.name, func(t *testing.T) {
			env := newObserverEnv(t, 1, mode)
			env.cfg.MessageMarking.After = false
			if mode.autocommit {
				env.cfg.ConsumerConfig.AutoCommit.Interval = 100 * time.Millisecond
			}
			env.produce(t, 0, 3)
			observer := &recordingObserver{}
			env.start(t, observer)

			observer.waitForEvent(t, committed(0, 3))
			assert.Equal(t, int64(3), env.groupOffset(t, 0))
		})
	}
}

func TestOffsetObserverPartialPartitionCommitError(t *testing.T) {
	env := newObserverEnv(t, 2, observerModes[0])
	env.cfg.ConsumerConfig.AutoCommit.Interval = 100 * time.Millisecond

	var failingP1 atomic.Bool
	failingP1.Store(true)
	var partialRejected atomic.Int64
	env.cluster.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		env.cluster.KeepControl()
		if !failingP1.Load() {
			return nil, nil, false
		}
		req := r.(*kmsg.OffsetCommitRequest)
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		for _, t := range req.Topics {
			rt := kmsg.NewOffsetCommitResponseTopic()
			rt.Topic = t.Topic
			rt.TopicID = t.TopicID
			for _, p := range t.Partitions {
				rp := kmsg.NewOffsetCommitResponseTopicPartition()
				rp.Partition = p.Partition
				if len(t.Partitions) < 2 || p.Partition == 1 {
					rp.ErrorCode = kerr.OffsetMetadataTooLarge.Code
				}
				rt.Partitions = append(rt.Partitions, rp)
			}
			if len(t.Partitions) == 2 {
				partialRejected.Add(1)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	})

	env.produce(t, 0, 2)
	env.produce(t, 1, 2)
	observer := &recordingObserver{}
	env.start(t, observer)

	require.Eventually(t, func() bool { return partialRejected.Load() >= 1 }, 10*time.Second, 5*time.Millisecond)
	observer.waitForEvent(t, committed(0, 2))
	for _, e := range observer.snapshot() {
		require.NotEqual(t, int32(1), e.partitions[0], "rejected partition must not be reported")
	}

	failingP1.Store(false)
	observer.waitForEvent(t, committed(1, 2))
	assert.Equal(t, int64(2), env.groupOffset(t, 1))
}

func TestOffsetObserverFailedCommitIsNotReported(t *testing.T) {
	env := newObserverEnv(t, 1, observerModes[0])
	env.cfg.ConsumerConfig.AutoCommit.Interval = 100 * time.Millisecond
	var failing atomic.Bool
	failing.Store(true)
	var rejected atomic.Int64
	env.cluster.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		env.cluster.KeepControl()
		if !failing.Load() {
			return nil, nil, false
		}
		req := r.(*kmsg.OffsetCommitRequest)
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		for _, t := range req.Topics {
			rt := kmsg.NewOffsetCommitResponseTopic()
			rt.Topic = t.Topic
			rt.TopicID = t.TopicID
			for _, p := range t.Partitions {
				rp := kmsg.NewOffsetCommitResponseTopicPartition()
				rp.Partition = p.Partition
				rp.ErrorCode = kerr.OffsetMetadataTooLarge.Code
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		rejected.Add(1)
		return resp, nil, true
	})

	env.produce(t, 0, 3)
	observer := &recordingObserver{}
	env.start(t, observer)

	require.Eventually(t, func() bool { return rejected.Load() >= 2 }, 10*time.Second, 5*time.Millisecond)
	require.Empty(t, observer.snapshot(), "a rejected commit must not be reported")

	// franz-go keeps the offset uncommitted, so the next autocommit retries it.
	failing.Store(false)
	observer.waitForEvent(t, committed(0, 3))
}

// rejectCommits makes the fake broker reject the commit of every partition for
// which reject returns true and counts the requests it rejected something in.
func rejectCommits(cluster *kfake.Cluster, reject func(partition int32) bool, rejected *atomic.Int64) {
	cluster.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		req := r.(*kmsg.OffsetCommitRequest)
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		var rejectedAny bool
		for _, t := range req.Topics {
			rt := kmsg.NewOffsetCommitResponseTopic()
			rt.Topic = t.Topic
			rt.TopicID = t.TopicID
			for _, p := range t.Partitions {
				rp := kmsg.NewOffsetCommitResponseTopicPartition()
				rp.Partition = p.Partition
				if reject(p.Partition) {
					rp.ErrorCode = kerr.OffsetMetadataTooLarge.Code
					rejectedAny = true
				}
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		if !rejectedAny {
			return nil, nil, false
		}
		rejected.Add(1)
		return resp, nil, true
	})
}

func TestOffsetObserverFailedRevokeCommit(t *testing.T) {
	cases := []struct {
		name          string
		reject        func(partition int32) bool
		wantCommitted bool // partition 0 is still reported
	}{
		{name: "every partition rejected", reject: func(int32) bool { return true }},
		{name: "one partition rejected", reject: func(p int32) bool { return p == 1 }, wantCommitted: true},
	}
	for _, mode := range observerModes {
		for _, tc := range cases {
			t.Run(mode.name+"/"+tc.name, func(t *testing.T) {
				env := newObserverEnv(t, 2, mode)
				var rejected atomic.Int64
				rejectCommits(env.cluster, tc.reject, &rejected)
				env.produce(t, 0, 3)
				env.produce(t, 1, 3)
				observer := &recordingObserver{}
				c, _ := env.start(t, observer)
				for p := range int32(2) {
					if !mode.autocommit && !tc.reject(p) {
						// The commit after the batch clears the mark.
						observer.waitForEvent(t, committed(p, 3))
					} else {
						waitMarked(t, c, p, 3)
					}
				}
				if mode.autocommit {
					require.Zero(t, rejected.Load(), "the hourly autocommit must not have run")
				}

				// Shutdown revokes both partitions and makes the final commit.
				require.NoError(t, c.Shutdown(t.Context()))

				require.Positive(t, rejected.Load(), "the broker never rejected a commit")
				events := observer.snapshot()
				require.NotEmpty(t, events)
				assert.Equal(t, released(false, 0, 1), events[len(events)-1],
					"a rejected final commit must not stop the release")
				for _, e := range events[:len(events)-1] {
					assert.Equal(t, committed(0, 3), e, "only the accepted partition may be reported")
				}
				if tc.wantCommitted {
					assert.Contains(t, events, committed(0, 3))
				} else {
					assert.Len(t, events, 1)
				}
			})
		}
	}
}

// TestOffsetObserverRevokeRepeatsCommittedOffset checks a revoke after the
// partition was committed and nothing new was marked: the final commit repeats
// the offset instead of moving it, and the partition is released once.
func TestOffsetObserverRevokeRepeatsCommittedOffset(t *testing.T) {
	for _, mode := range observerModes {
		t.Run(mode.name, func(t *testing.T) {
			env := newObserverEnv(t, 1, mode)
			env.produce(t, 0, 3)
			observer := &recordingObserver{}
			c, _ := env.start(t, observer)
			if mode.autocommit {
				waitMarked(t, c, 0, 3)
				// Commit on the receiver's behalf: the hourly autocommit has not
				// run and the observer is not told. The commit clears the mark.
				var commitErr error
				c.client.CommitOffsetsSync(t.Context(), c.client.MarkedOffsets(), func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
					commitErr = err
					for _, rt := range resp.Topics {
						for _, rp := range rt.Partitions {
							commitErr = errors.Join(commitErr, kerr.ErrorForCode(rp.ErrorCode))
						}
					}
				})
				require.NoError(t, commitErr)
				require.Empty(t, c.client.MarkedOffsets())
			} else {
				observer.waitForEvent(t, committed(0, 3))
			}
			require.Equal(t, int64(3), env.groupOffset(t, 0))
			before := len(observer.snapshot())

			c.lost(t.Context(), nil, map[string][]int32{observerTopic: {0}}, false)

			assert.Equal(t, []observedEvent{committed(0, 3), released(false, 0)}, observer.snapshot()[before:])
			assert.Equal(t, int64(3), env.groupOffset(t, 0))
		})
	}
}

// TestOffsetObserverSharedByTwoConsumers has a logs and a metrics consumer, each
// with its own group and topic, report to one extension instance.
func TestOffsetObserverSharedByTwoConsumers(t *testing.T) {
	const (
		logsTopic    = observerTopic
		metricsTopic = "otlp_metrics"
		partitions   = 2
		batch        = 10
	)
	for _, mode := range observerModes {
		t.Run(mode.name, func(t *testing.T) {
			env := newObserverEnv(t, partitions, mode, metricsTopic)
			if mode.autocommit {
				env.cfg.ConsumerConfig.AutoCommit.Interval = 100 * time.Millisecond
			}
			shared := &recordingObserver{}
			logsGroup, metricsGroup := t.Name()+"-logs", t.Name()+"-metrics"
			logs, _ := env.startOn(t, shared, logsGroup, logsTopic)
			metrics, _ := env.startOn(t, shared, metricsGroup, metricsTopic)

			// Interleave the records so both consumers commit at the same time.
			for range batch {
				for p := range int32(partitions) {
					env.produceTo(t, logsTopic, p, 1)
					env.produceTo(t, metricsTopic, p, 1)
				}
			}
			for p := range int32(partitions) {
				shared.waitForEvent(t, committedOn(logsTopic, p, batch))
				shared.waitForEvent(t, committedOn(metricsTopic, p, batch))
			}

			// The metrics consumer stops alone: only its partitions are released.
			require.NoError(t, metrics.Shutdown(t.Context()))
			metricsAtStop := topicEvents(shared.snapshot(), metricsTopic)
			assertTopicLifecycle(t, metricsAtStop, metricsTopic, batch)
			assert.Equal(t, int64(batch), env.groupOffsetOf(t, metricsGroup, metricsTopic, 0))
			assert.Equal(t, int64(batch), env.groupOffsetOf(t, metricsGroup, metricsTopic, 1))
			require.Empty(t, releasedPartitions(topicEvents(shared.snapshot(), logsTopic)),
				"the logs consumer must keep its partitions")

			// The logs consumer keeps committing, and nothing more is reported
			// for the stopped metrics consumer.
			for p := range int32(partitions) {
				env.produceTo(t, logsTopic, p, batch)
			}
			for p := range int32(partitions) {
				shared.waitForEvent(t, committedOn(logsTopic, p, 2*batch))
			}
			assert.Equal(t, metricsAtStop, topicEvents(shared.snapshot(), metricsTopic))

			require.NoError(t, logs.Shutdown(t.Context()))
			assertTopicLifecycle(t, topicEvents(shared.snapshot(), logsTopic), logsTopic, 2*batch)
			assert.Equal(t, int64(2*batch), env.groupOffsetOf(t, logsGroup, logsTopic, 0))
			assert.Equal(t, int64(2*batch), env.groupOffsetOf(t, logsGroup, logsTopic, 1))
			assert.Equal(t, metricsAtStop, topicEvents(shared.snapshot(), metricsTopic))
		})
	}
}

func TestOffsetObserverSharedByTwoConsumersConcurrentShutdown(t *testing.T) {
	const (
		metricsTopic = "otlp_metrics"
		partitions   = 2
		batch        = 10
	)
	for _, mode := range observerModes {
		t.Run(mode.name, func(t *testing.T) {
			env := newObserverEnv(t, partitions, mode, metricsTopic)
			if mode.autocommit {
				env.cfg.ConsumerConfig.AutoCommit.Interval = 100 * time.Millisecond
			}
			for p := range int32(partitions) {
				env.produceTo(t, observerTopic, p, batch)
				env.produceTo(t, metricsTopic, p, batch)
			}
			shared := &recordingObserver{}
			logs, _ := env.startOn(t, shared, t.Name()+"-logs", observerTopic)
			metrics, _ := env.startOn(t, shared, t.Name()+"-metrics", metricsTopic)
			for p := range int32(partitions) {
				shared.waitForEvent(t, committedOn(observerTopic, p, batch))
				shared.waitForEvent(t, committedOn(metricsTopic, p, batch))
			}

			var wg sync.WaitGroup
			errs := make(chan error, 2)
			for _, c := range []*franzConsumer{logs, metrics} {
				wg.Go(func() { errs <- c.Shutdown(context.Background()) }) //nolint:usetesting // match the cleanup shutdown
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}

			events := shared.snapshot()
			assertTopicLifecycle(t, topicEvents(events, observerTopic), observerTopic, batch)
			assertTopicLifecycle(t, topicEvents(events, metricsTopic), metricsTopic, batch)
		})
	}
}

func topicEvents(events []observedEvent, topic string) []observedEvent {
	var out []observedEvent
	for _, e := range events {
		if e.topic == topic {
			out = append(out, e)
		}
	}
	return out
}

// releasedPartitions returns every partition the events released, sorted.
func releasedPartitions(events []observedEvent) []int32 {
	var out []int32
	for _, e := range events {
		if e.kind == "released" {
			out = append(out, e.partitions...)
		}
	}
	slices.Sort(out)
	return out
}

// assertTopicLifecycle checks the events of one consumer that ran to its
// shutdown (with partitions 0 and 1): the commits only go forward, none of them is past final, nothing
// follows the release, and every partition is released once after reaching final.
func assertTopicLifecycle(t *testing.T, events []observedEvent, topic string, final int64) {
	t.Helper()
	require.NotEmpty(t, events)
	next := map[int32]int64{}
	releasedAt := -1
	for i, e := range events {
		require.Equal(t, topic, e.topic)
		switch e.kind {
		case "committed":
			require.Equal(t, -1, releasedAt, "commit reported after release: %+v", e)
			p := e.partitions[0]
			require.GreaterOrEqual(t, e.next, next[p], "partition %d went back", p)
			require.LessOrEqual(t, e.next, final)
			next[p] = e.next
		case "released":
			require.False(t, e.lost)
			require.Equal(t, -1, releasedAt, "released more than once")
			releasedAt = i
			for _, p := range e.partitions {
				require.Equal(t, final, next[p], "partition %d released before its final commit", p)
			}
		}
	}
	require.Equal(t, len(events)-1, releasedAt, "release must be the last event")
	assert.Equal(t, []int32{0, 1}, releasedPartitions(events))
}

func TestOffsetObserverDisabledCommitsAsBefore(t *testing.T) {
	env := newObserverEnv(t, 1, observerModes[0])
	env.produce(t, 0, 3)
	c, _ := env.start(t, nil)
	waitMarked(t, c, 0, 3)

	require.NoError(t, c.Shutdown(t.Context()))

	assert.Equal(t, int64(3), env.groupOffset(t, 0))
}

func TestOffsetObserverStartErrors(t *testing.T) {
	id := component.MustNewID("offset_observer")
	for name, host := range map[string]component.Host{
		"missing":                    componenttest.NewNopHost(),
		"does not implement it":      extensionsHost{id: &noObserver{}},
		"implements only one method": extensionsHost{id: &commitOnlyObserver{}},
	} {
		t.Run(name, func(t *testing.T) {
			env := newObserverEnv(t, 1, observerModes[0])
			env.cfg.OffsetObserver = &id
			settings, _, _ := mustNewSettings(t)
			c, err := newFranzKafkaConsumer(env.cfg, settings, []string{observerTopic}, nil, nil)
			require.NoError(t, err)
			require.ErrorContains(t, c.Start(t.Context(), host), `offset_observer extension "offset_observer"`)
			require.NoError(t, c.Shutdown(t.Context()))
		})
	}

	t.Run("newConsumeFn failure does not open client or release partitions", func(t *testing.T) {
		env := newObserverEnv(t, 1, observerModes[0])
		env.cfg.OffsetObserver = &id
		observer := &recordingObserver{}
		host := extensionsHost{id: observer}
		consumeErr := errors.New("decoder init failed")
		consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessageFunc, error) {
			return nil, consumeErr
		}
		settings, _, _ := mustNewSettings(t)
		c, err := newFranzKafkaConsumer(env.cfg, settings, []string{observerTopic}, nil, consumeFn)
		require.NoError(t, err)
		require.ErrorIs(t, c.Start(t.Context(), host), consumeErr)
		assert.Nil(t, c.client)
		require.NoError(t, c.Shutdown(t.Context()))
		assert.Empty(t, observer.snapshot())
	})
}

type noObserver struct {
	component.StartFunc
	component.ShutdownFunc
}

type commitOnlyObserver struct {
	component.StartFunc
	component.ShutdownFunc
}

func (*commitOnlyObserver) OnCommitted(string, int32, int64) {}

func TestHandleCommit(t *testing.T) {
	topicID := [16]byte{1}
	request := func(id [16]byte) *kmsg.OffsetCommitRequest {
		req := kmsg.NewPtrOffsetCommitRequest()
		rt := kmsg.NewOffsetCommitRequestTopic()
		rt.Topic = observerTopic
		rt.TopicID = id
		for p, offset := range []int64{10, 20, 30} {
			rp := kmsg.NewOffsetCommitRequestTopicPartition()
			rp.Partition = int32(p)
			rp.Offset = offset
			rt.Partitions = append(rt.Partitions, rp)
		}
		req.Topics = append(req.Topics, rt)
		return req
	}
	response := func(name string, id [16]byte, codes ...int16) *kmsg.OffsetCommitResponse {
		resp := kmsg.NewPtrOffsetCommitResponse()
		rt := kmsg.NewOffsetCommitResponseTopic()
		rt.Topic = name
		rt.TopicID = id
		for p, code := range codes {
			rp := kmsg.NewOffsetCommitResponseTopicPartition()
			rp.Partition = int32(p)
			rp.ErrorCode = code
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
		return resp
	}

	cases := []struct {
		name     string
		req      *kmsg.OffsetCommitRequest
		resp     *kmsg.OffsetCommitResponse
		err      error
		want     []observedEvent
		wantErrs []error
	}{
		{
			name: "every partition accepted",
			req:  request(topicID),
			resp: response(observerTopic, topicID, 0, 0, 0),
			want: []observedEvent{committed(0, 10), committed(1, 20), committed(2, 30)},
		},
		{
			name: "OffsetCommit v10 responses name the topic by ID only",
			req:  request(topicID),
			resp: response("", topicID, 0, 0, 0),
			want: []observedEvent{committed(0, 10), committed(1, 20), committed(2, 30)},
		},
		{
			name: "zero topic ID in pre-v10 request does not resolve empty response topic",
			req:  request([16]byte{}),
			resp: response("", [16]byte{}, 0, 0, 0),
		},
		{
			name:     "rejected partitions are skipped and all errors are preserved",
			req:      request(topicID),
			resp:     response(observerTopic, topicID, 0, kerr.RebalanceInProgress.Code, kerr.OffsetMetadataTooLarge.Code),
			want:     []observedEvent{committed(0, 10)},
			wantErrs: []error{kerr.RebalanceInProgress, kerr.OffsetMetadataTooLarge},
		},
		{
			name:     "request error reports nothing",
			req:      request(topicID),
			err:      context.Canceled,
			wantErrs: []error{context.Canceled},
		},
		{
			name: "empty commit reports nothing",
			req:  kmsg.NewPtrOffsetCommitRequest(),
			resp: kmsg.NewPtrOffsetCommitResponse(),
		},
		{
			name: "nil request reports nothing",
			resp: response(observerTopic, topicID, 0),
		},
		{
			name: "nil response reports nothing",
			req:  request(topicID),
		},
		{
			name: "nil request and response report nothing",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			observer := &recordingObserver{}
			c := &franzConsumer{offsetObserver: observer}

			err := c.handleCommit(tc.req, tc.resp, tc.err)

			if len(tc.wantErrs) == 0 {
				require.NoError(t, err)
			} else {
				for _, wantErr := range tc.wantErrs {
					require.ErrorIs(t, err, wantErr)
				}
			}
			assert.Equal(t, tc.want, observer.snapshot())
		})
	}
}

func TestReleasePartitions(t *testing.T) {
	t.Run("sorts topics and partitions deterministically", func(t *testing.T) {
		observer := &recordingObserver{}
		c := &franzConsumer{offsetObserver: observer}
		stopping := map[topicPartition]*pc{
			{topic: "topic-b", partition: 3}: {},
			{topic: "topic-a", partition: 2}: {},
			{topic: "topic-b", partition: 1}: {},
			{topic: "topic-a", partition: 0}: {},
			{topic: "topic-a", partition: 5}: {},
		}

		c.releasePartitions(stopping, true)

		assert.Equal(t, []observedEvent{
			releasedOn("topic-a", true, 0, 2, 5),
			releasedOn("topic-b", true, 1, 3),
		}, observer.snapshot())
	})

	t.Run("empty stopping is a no-op", func(t *testing.T) {
		observer := &recordingObserver{}
		c := &franzConsumer{offsetObserver: observer}

		c.releasePartitions(map[topicPartition]*pc{}, false)
		c.releasePartitions(nil, true)

		assert.Empty(t, observer.snapshot())
	})
}
