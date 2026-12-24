// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"context"
	"errors"
	"fmt"

	"github.com/absmach/fluxmq/queue/types"
)

// ErrQueueIsStream rejects an operation that only a classic queue supports.
var ErrQueueIsStream = errors.New("operation is not supported on a stream")

// QueueUsage reports the messages ready in a queue and its consumers.
func (m *Manager) QueueUsage(ctx context.Context, queueName string) (types.QueueUsage, error) {
	if _, err := m.queueStore.GetQueue(ctx, queueName); err != nil {
		return types.QueueUsage{}, err
	}
	groups, err := m.groupStore.ListConsumerGroups(ctx, queueName)
	if err != nil {
		return types.QueueUsage{}, err
	}
	ready, _, err := m.readyMessages(ctx, queueName, groups)
	if err != nil {
		return types.QueueUsage{}, err
	}
	usage := types.QueueUsage{Ready: ready}
	for _, group := range groups {
		group.ForEachConsumer(func(_ string, consumer *types.ConsumerInfo) bool {
			if !consumer.Polls() {
				usage.Consumers++
			}
			return true
		})
	}
	if m.cluster != nil {
		// The directory also lists the consumers of this node, unless it is
		// behind.
		consumers, err := m.cluster.ListQueueConsumers(ctx, queueName)
		if err != nil {
			return types.QueueUsage{}, err
		}
		usage.Consumers = max(usage.Consumers, len(consumers))
	}
	return usage, nil
}

// PurgeQueue removes the messages of a classic queue that are waiting for a
// consumer and returns how many there were. Messages that a consumer has
// received and not yet settled stay, so it can still settle or return them.
func (m *Manager) PurgeQueue(ctx context.Context, queueName string) (uint64, error) {
	config, err := m.queueStore.GetQueue(ctx, queueName)
	if err != nil {
		return 0, err
	}
	// This also covers protected queues, which are always streams.
	if config.Type == types.QueueTypeStream {
		return 0, fmt.Errorf("%w: queue %q cannot be purged", ErrQueueIsStream, queueName)
	}
	if err := m.truncationReadiness(config); err != nil {
		return 0, err
	}

	groups, err := m.groupStore.ListConsumerGroups(ctx, queueName)
	if err != nil {
		return 0, err
	}
	ready, tail, err := m.readyMessages(ctx, queueName, groups)
	if err != nil {
		return 0, err
	}
	// Moving the groups is what purges the queue: the log is removed in whole
	// segments, and only as far as no group needs it.
	unused := tail
	for _, group := range groups {
		committed, err := m.consumerManager.SkipTo(ctx, queueName, group.ID, tail)
		if err != nil {
			return 0, err
		}
		unused = min(unused, committed)
	}
	return ready, m.truncateQueue(ctx, config, unused)
}

// readyMessages returns the number of messages from the position of the group
// that is furthest behind to the tail, and the tail.
func (m *Manager) readyMessages(ctx context.Context, queueName string, groups []*types.ConsumerGroup) (ready, tail uint64, err error) {
	tail, err = m.queueStore.Tail(ctx, queueName)
	if err != nil {
		return 0, 0, err
	}
	head, err := m.queueStore.Head(ctx, queueName)
	if err != nil {
		return 0, 0, err
	}
	next := head
	if len(groups) > 0 {
		next = tail
		for _, group := range groups {
			next = min(next, group.CursorView().Cursor)
		}
	}
	return tail - min(max(next, head), tail), tail, nil
}

// truncationReadiness reports why this node cannot truncate a queue, if so.
func (m *Manager) truncationReadiness(config *types.QueueConfig) error {
	if !config.Replication.Enabled {
		return nil
	}
	if err := m.replicationWriteReadiness(config.Name); err != nil {
		return err
	}
	if !m.coordinator().IsLeaderForQueue(config.Name) {
		return fmt.Errorf("%w: queue %q truncation must run on its raft leader", ErrReplicationUnavailable, config.Name)
	}
	return nil
}

func (m *Manager) truncateQueue(ctx context.Context, config *types.QueueConfig, offset uint64) error {
	if err := m.truncationReadiness(config); err != nil {
		return err
	}
	if config.Replication.Enabled {
		return m.coordinator().ApplyTruncate(ctx, config.Name, offset)
	}
	return m.queueStore.Truncate(ctx, config.Name, offset)
}
