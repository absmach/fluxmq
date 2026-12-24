// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package logstorage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/require"
)

// Anyone may read a group while its consumers claim messages. A read used to
// copy the state it had fetched over the group even when a claim had changed it
// meanwhile, so the claim was forgotten and the message delivered again.
func TestReadingGroupDoesNotUndoClaims(t *testing.T) {
	const queueName, groupID, from, to = "jobs", "g", "from", "to"
	a, err := NewAdapter(t.TempDir(), DefaultAdapterConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close()) })
	ctx := t.Context()
	require.NoError(t, a.CreateQueue(ctx, types.DefaultQueueConfig(queueName, "$queue/jobs/#")))
	require.NoError(t, a.CreateConsumerGroup(ctx, types.NewConsumerGroupState(queueName, groupID, "")))
	group, err := a.GetConsumerGroup(ctx, queueName, groupID)
	require.NoError(t, err)

	reading, stop := context.WithCancel(ctx)
	var readers sync.WaitGroup
	t.Cleanup(readers.Wait)
	t.Cleanup(stop)
	for range 4 {
		readers.Go(func() {
			for reading.Err() == nil {
				_, _ = a.GetConsumerGroup(ctx, queueName, groupID)
			}
		})
	}

	for offset := range uint64(3000) {
		require.NoError(t, a.UpdateCursor(ctx, queueName, groupID, offset+1))
		require.Equal(t, offset+1, group.CursorView().Cursor, "the cursor went back")

		require.NoError(t, a.AddPendingEntry(ctx, queueName, groupID, &types.PendingEntry{
			Offset: offset, ConsumerID: from, ClaimedAt: time.Now(), DeliveryCount: 1,
		}))
		require.Equal(t, 1, group.PendingCount())

		require.NoError(t, a.TransferPendingEntry(ctx, queueName, groupID, offset, from, to))
		entry, owner := group.FindPending(offset)
		require.Equal(t, to, owner, "the transfer was undone")
		require.Equal(t, 2, entry.DeliveryCount)

		require.NoError(t, a.RemovePendingEntry(ctx, queueName, groupID, to, offset))
		require.Zero(t, group.PendingCount(), "the settled message came back")
	}
}
