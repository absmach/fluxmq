// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/absmach/fluxmq/logstorage"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A new queue under the name of a deleted one delivers from its first message,
// to consumers that stayed subscribed and to those that come back.
func TestRecreatedQueueDeliversFromItsStart(t *testing.T) {
	const queueName, clientID, groupID = "jobs", "c1", "g1"
	for _, mode := range []types.ConsumerGroupMode{types.GroupModeQueue, types.GroupModeStream} {
		for _, returning := range []bool{false, true} {
			name := string(mode) + "/stays subscribed"
			if returning {
				name = string(mode) + "/returns"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				var delivered []string
				store, err := logstorage.NewAdapter(t.TempDir(), logstorage.DefaultAdapterConfig())
				require.NoError(t, err)
				t.Cleanup(func() { _ = store.Close() })
				m := NewManager(store, store, DeliveryTargetFunc(func(_ context.Context, _ string, msg *message.Envelope) error {
					delivered = append(delivered, string(msg.PayloadBytes()))
					message.Release(msg)
					return nil
				}), DefaultConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
				cfg := types.DefaultQueueConfig(queueName, "$queue/jobs/#")
				if mode == types.GroupModeStream {
					cfg.Type = types.QueueTypeStream
				}
				subscribe := func() {
					require.NoError(t, m.SubscribeWithCursor(ctx, queueName, "", clientID, groupID, "", &types.CursorOption{Mode: mode}))
				}
				publishBoth := func() {
					delivered = nil
					for _, payload := range []string{"a", "b"} {
						require.NoError(t, m.Publish(ctx, newQueueEnvelope(payload, "$queue/jobs/a", []byte(payload))))
						m.delivery.DeliverQueue(ctx, queueName)
					}
				}

				require.NoError(t, m.CreateQueue(ctx, cfg))
				subscribe()
				publishBoth()
				require.Equal(t, []string{"a", "b"}, delivered)

				if returning {
					require.NoError(t, m.Unsubscribe(ctx, queueName, "", clientID, groupID))
				}
				require.NoError(t, m.DeleteQueue(ctx, queueName))
				groups, err := store.ListConsumerGroups(ctx, queueName)
				require.NoError(t, err)
				if returning {
					assert.Empty(t, groups, "a group without consumers goes with its queue")
				}

				require.NoError(t, m.CreateQueue(ctx, cfg))
				if returning {
					subscribe()
				}
				publishBoth()
				assert.Equal(t, []string{"a", "b"}, delivered)
			})
		}
	}
}
