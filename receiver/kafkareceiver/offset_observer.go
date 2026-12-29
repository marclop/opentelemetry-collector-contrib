// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package kafkareceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver"

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/collector/component"
	"go.uber.org/zap"
)

// OffsetObserver is implemented by an extension named by offset_observer. The
// receiver loads it with a type assertion, so the extension does not need to
// import this package: it only has to have these methods.
//
// Both methods are called from franz-go callbacks (the autocommit loop, consume
// loop, or a rebalance callback) and may be invoked concurrently from different
// goroutines. Implementations must be concurrency-safe, return quickly, and
// must not call back into the Kafka client.
//
// Callbacks identify only (topic, partition) without a consumer group or
// receiver ID, so receivers consuming the same topic in different consumer
// groups should use separate observer extension instances.
//
// OnCommitted may repeat an offset (for example on revoke or for an initial
// committed offset) and must be handled idempotently.
//
// For one partition the receiver guarantees that OnPartitionsReleased is
// called after the last OnCommitted of the assignment that is being released,
// with one exception: the receiver does not hold back a commit that franz-go
// has already issued, so on a fatal loss, or on a revoke that races a commit
// that has been applied but not yet reported, an OnCommitted may follow
// OnPartitionsReleased. An observer that drops state on release must treat an
// OnCommitted for a partition it holds no state for as stale.
type OffsetObserver interface {
	// OnCommitted is called once per partition after the broker accepted a
	// commit for it. nextOffset is the committed value: the offset of the next
	// record to read, so every record at or below nextOffset-1 is committed.
	// It is not called for a commit that failed. It may repeat an offset and
	// must be handled idempotently.
	OnCommitted(topic string, partition int32, nextOffset int64)

	// OnPartitionsReleased is called when this consumer stops owning the
	// partitions of a topic. After a revoke, including the one on shutdown, it
	// runs after the final commit attempt for them and lost is false. It runs
	// even if that commit failed, in which case the failed partitions were not
	// reported to OnCommitted. After a loss lost is true, nothing was committed.
	//
	// In legacy mode, fatal loss returns without waiting for in-flight batches
	// (and legacy markCommitRecords does not check ownership). With
	// partition_processing.independent, fatal loss waits for partition workers
	// to stop or session_timeout to pass, and autocommits may still succeed
	// while waiting for workers to exit.
	OnPartitionsReleased(topic string, partitions []int32, lost bool)
}

// loadOffsetObserver returns the offset_observer extension, or nil when none
// is configured.
func loadOffsetObserver(host component.Host, id *component.ID) (OffsetObserver, error) {
	if id == nil {
		return nil, nil
	}
	ext, ok := host.GetExtensions()[*id]
	if !ok {
		return nil, fmt.Errorf("offset_observer extension %q not found", id)
	}
	observer, ok := ext.(OffsetObserver)
	if !ok {
		return nil, fmt.Errorf("offset_observer extension %q does not implement OnCommitted and OnPartitionsReleased", id)
	}
	return observer, nil
}

// handleCommit reports to the observer every partition of a finished commit
// that the broker accepted, and returns all failures joined, if any. It runs
// for the autocommit loop and for the synchronous commits made by this
// receiver.
func (c *franzConsumer) handleCommit(req *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) error {
	if err != nil {
		return err
	}
	if req == nil || resp == nil {
		return nil
	}
	// The request holds the committed offsets and, for OffsetCommit v10+, the
	// only mapping from a topic ID to its name: those responses carry the ID
	// and leave the name empty. Ignore zero IDs from pre-v10 requests so they
	// do not collide in topicNames.
	var zeroID [16]byte
	topicNames := make(map[[16]byte]string, len(req.Topics))
	offsets := make(map[topicPartition]int64)
	for _, t := range req.Topics {
		if t.TopicID != zeroID {
			topicNames[t.TopicID] = t.Topic
		}
		for _, p := range t.Partitions {
			offsets[topicPartition{topic: t.Topic, partition: p.Partition}] = p.Offset
		}
	}
	var errs []error
	for _, t := range resp.Topics {
		topic := t.Topic
		if topic == "" && t.TopicID != zeroID {
			topic = topicNames[t.TopicID]
		}
		for _, p := range t.Partitions {
			if pErr := kerr.ErrorForCode(p.ErrorCode); pErr != nil {
				errs = append(errs, pErr)
				continue
			}
			if offset, ok := offsets[topicPartition{topic: topic, partition: p.Partition}]; ok && c.offsetObserver != nil {
				c.offsetObserver.OnCommitted(topic, p.Partition, offset)
			}
		}
	}
	return errors.Join(errs...)
}

// autoCommitCallback replaces franz-go's default autocommit callback, which
// logs failures, so the observer is told about the successes.
func (c *franzConsumer) autoCommitCallback(_ *kgo.Client, req *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
	if err = c.handleCommit(req, resp, err); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, kgo.ErrClientClosed) {
		c.settings.Logger.Error("failed to autocommit offsets", zap.Error(err))
	}
}

// commitMarked synchronously commits marked offsets. When only is non-nil (for
// example during revocation), only partitions in only are committed, falling
// back to CommittedOffsets for any partition in only whose marks were already
// cleared by an in-flight autocommit so CommitOffsetsSync waits for that
// autocommit callback before returning.
func (c *franzConsumer) commitMarked(ctx context.Context, only map[topicPartition]*pc) error {
	if c.offsetObserver == nil {
		return c.client.CommitMarkedOffsets(ctx)
	}
	var toCommit map[string]map[int32]kgo.EpochOffset
	if only == nil {
		toCommit = c.client.MarkedOffsets()
	} else {
		marked := c.client.MarkedOffsets()
		committed := c.client.CommittedOffsets()
		toCommit = make(map[string]map[int32]kgo.EpochOffset)
		for tp := range only {
			if eo, ok := marked[tp.topic][tp.partition]; ok {
				if toCommit[tp.topic] == nil {
					toCommit[tp.topic] = make(map[int32]kgo.EpochOffset)
				}
				toCommit[tp.topic][tp.partition] = eo
				continue
			}
			if eo, ok := committed[tp.topic][tp.partition]; ok {
				if toCommit[tp.topic] == nil {
					toCommit[tp.topic] = make(map[int32]kgo.EpochOffset)
				}
				toCommit[tp.topic][tp.partition] = eo
			}
		}
	}
	if len(toCommit) == 0 {
		return nil
	}
	var errs []error
	c.client.CommitOffsetsSync(ctx, toCommit, func(_ *kgo.Client, req *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		if handleErr := c.handleCommit(req, resp, err); handleErr != nil {
			errs = append(errs, handleErr)
		}
	})
	return errors.Join(errs...)
}

// releasePartitions tells the observer that the receiver no longer owns the
// given partitions.
func (c *franzConsumer) releasePartitions(stopping map[topicPartition]*pc, lost bool) {
	if c.offsetObserver == nil || len(stopping) == 0 {
		return
	}
	byTopic := make(map[string][]int32)
	for tp := range stopping {
		byTopic[tp.topic] = append(byTopic[tp.topic], tp.partition)
	}
	for _, topic := range slices.Sorted(maps.Keys(byTopic)) {
		partitions := byTopic[topic]
		slices.Sort(partitions)
		c.offsetObserver.OnPartitionsReleased(topic, partitions, lost)
	}
}
