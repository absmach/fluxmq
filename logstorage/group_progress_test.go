// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package logstorage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	progressQueue    = "orders"
	progressGroup    = "workers"
	progressConsumer = "consumer-1"
)

// newProgressAdapter returns a store with one group that has read offsets 0 to
// 2, moved offset 1 to another consumer and settled offset 0.
func newProgressAdapter(t *testing.T, mode types.ConsumerGroupMode) (*Adapter, string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	a, err := NewAdapter(dir, DefaultAdapterConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close() })
	require.NoError(t, a.CreateQueue(ctx, types.DefaultQueueConfig(progressQueue, "$queue/orders/#")))
	group := types.NewConsumerGroupState(progressQueue, progressGroup, "")
	group.Mode = mode
	require.NoError(t, a.CreateConsumerGroup(ctx, group))

	require.NoError(t, a.UpdateCursor(ctx, progressQueue, progressGroup, 3))
	if mode != types.GroupModeStream {
		for offset := range uint64(3) {
			require.NoError(t, a.AddPendingEntry(ctx, progressQueue, progressGroup, &types.PendingEntry{
				Offset: offset, ConsumerID: progressConsumer, ClaimedAt: time.Now(), DeliveryCount: 1,
			}))
		}
		require.NoError(t, a.TransferPendingEntry(ctx, progressQueue, progressGroup, 1, progressConsumer, "consumer-2"))
		require.NoError(t, a.RemovePendingEntry(ctx, progressQueue, progressGroup, progressConsumer, 0))
	}
	require.NoError(t, a.UpdateCommitted(ctx, progressQueue, progressGroup, 1))
	return a, dir
}

func TestGroupProgressSurvivesCrash(t *testing.T) {
	cases := []struct {
		name          string
		mode          types.ConsumerGroupMode
		wantCommitted []uint64
		wantPending   map[uint64]string
	}{
		{name: "queue", mode: types.GroupModeQueue, wantCommitted: []uint64{0, 1}, wantPending: map[uint64]string{1: "consumer-2", 2: progressConsumer}},
		{name: "stream", mode: types.GroupModeStream, wantCommitted: []uint64{1}, wantPending: map[uint64]string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, dir := newProgressAdapter(t, tc.mode)
			// The files as a killed broker leaves them: nothing was closed.
			crashed := filepath.Join(t.TempDir(), "copy")
			require.NoError(t, os.CopyFS(crashed, os.DirFS(dir)))

			restarted, err := NewAdapter(crashed, DefaultAdapterConfig())
			require.NoError(t, err)
			t.Cleanup(func() { _ = restarted.Close() })

			groups, err := restarted.ListConsumerGroups(context.Background(), progressQueue)
			require.NoError(t, err)
			require.Len(t, groups, 1)
			state := groups[0].Snapshot()
			assert.Equal(t, uint64(3), state.Cursor.Cursor)
			assert.Contains(t, tc.wantCommitted, state.Cursor.Committed, "may be behind for a queue group, never ahead")
			pending := map[uint64]string{}
			for consumer, entries := range state.PEL {
				for _, entry := range entries {
					pending[entry.Offset] = consumer
				}
			}
			assert.Equal(t, tc.wantPending, pending)
		})
	}
}

func TestGroupProgressReachesGroupFile(t *testing.T) {
	a, dir := newProgressAdapter(t, types.GroupModeQueue)
	path := a.groupStore.groupPath(progressQueue, progressGroup)
	require.Contains(t, path, dir)

	require.Eventually(t, func() bool {
		data, err := os.ReadFile(path)
		if err != nil {
			return false
		}
		state, _, err := decodeConsumerGroupState(data)
		return err == nil && state.Cursor.Committed == 1
	}, 10*groupFlushInterval, 10*time.Millisecond)
}

func TestDirtyGroupIsNotWrittenAfterDelete(t *testing.T) {
	a, _ := newProgressAdapter(t, types.GroupModeQueue)
	group, err := a.groupStore.Get(progressQueue, progressGroup)
	require.NoError(t, err)
	require.NoError(t, a.DeleteConsumerGroup(context.Background(), progressQueue, progressGroup))

	// A flush that picked the group up before it was deleted.
	require.NoError(t, a.groupStore.flush(groupRef{queueName: progressQueue, groupID: progressGroup}, group))

	assert.NoFileExists(t, a.groupStore.groupPath(progressQueue, progressGroup))
}
