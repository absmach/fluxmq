// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"testing"

	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/queue/storage"
	memlog "github.com/absmach/fluxmq/queue/storage/memory/log"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const purgeQueueName = "purged"

func newPurgeManager(t *testing.T, cfg types.QueueConfig) (*Manager, *memlog.Store) {
	t.Helper()
	store := memlog.New()
	m := NewManager(store, newMockGroupStore(), nil, DefaultConfig(), nil, nil)
	require.NoError(t, store.CreateQueue(t.Context(), cfg))
	for range 3 {
		envelope := message.New("$queue/purged/x", []byte("x"))
		_, err := store.Append(t.Context(), purgeQueueName, envelope)
		require.NoError(t, err)
	}
	return m, store
}

// The group furthest behind decides what is still ready, and messages in the
// hands of a consumer stay in the log.
func TestPurgeQueueWithSeveralGroups(t *testing.T) {
	ctx := t.Context()
	m, store := newPurgeManager(t, types.DefaultQueueConfig(purgeQueueName, "$queue/purged/#"))
	for _, group := range []string{"idle", "busy"} {
		require.NoError(t, m.Subscribe(ctx, purgeQueueName, "", group+"-1", group, ""))
	}
	claimed, err := m.consumerManager.ClaimBatch(ctx, purgeQueueName, "busy", "busy-1", nil, 2)
	require.NoError(t, err)
	require.Len(t, claimed, 2)
	require.NoError(t, m.Ack(ctx, purgeQueueName, "busy", 0))

	purged, err := m.PurgeQueue(ctx, purgeQueueName)

	require.NoError(t, err)
	assert.EqualValues(t, 3, purged)
	head, err := store.Head(ctx, purgeQueueName)
	require.NoError(t, err)
	assert.EqualValues(t, 1, head, "the message that busy holds is kept")
	usage, err := m.QueueUsage(ctx, purgeQueueName)
	require.NoError(t, err)
	assert.Equal(t, types.QueueUsage{Consumers: 2}, usage)
}

// A node that cannot truncate a replicated queue must not move its groups
// either.
func TestPurgeQueueOnFollowerChangesNothing(t *testing.T) {
	ctx := t.Context()
	cfg := types.DefaultQueueConfig(purgeQueueName, "$queue/purged/#")
	cfg.Replication.Enabled = true
	m, _ := newPurgeManager(t, cfg)
	m.SetRaftCoordinator(&mockQueueCoordinator{enabled: true, replicatedByQueue: map[string]bool{purgeQueueName: true}})

	_, err := m.PurgeQueue(ctx, purgeQueueName)

	require.ErrorIs(t, err, ErrReplicationUnavailable)
	usage, err := m.QueueUsage(ctx, purgeQueueName)
	require.NoError(t, err)
	assert.EqualValues(t, 3, usage.Ready)
}

func TestPurgeMissingQueue(t *testing.T) {
	m := NewManager(memlog.New(), newMockGroupStore(), nil, DefaultConfig(), nil, nil)
	_, err := m.PurgeQueue(t.Context(), purgeQueueName)
	require.ErrorIs(t, err, storage.ErrQueueNotFound)
}

func TestPurgeProtectedQueue(t *testing.T) {
	cfg := protectedAuditQueueConfig()
	store := memlog.New()
	require.NoError(t, store.CreateQueue(t.Context(), cfg))
	m := NewManager(store, newMockGroupStore(), nil, managerConfigWithProtectedQueue(cfg), nil, nil)

	_, err := m.PurgeQueue(t.Context(), cfg.Name)

	require.ErrorIs(t, err, ErrQueueIsStream)
}
