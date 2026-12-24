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

func TestQueueMessageSizeLimit(t *testing.T) {
	const queueName, topic = "small", "$queue/small/a"
	publish := func(ctx context.Context, m *Manager, msgs ...*message.Envelope) error {
		return m.Publish(ctx, msgs[0])
	}
	appendTo := func(ctx context.Context, m *Manager, msgs ...*message.Envelope) error {
		_, err := m.stateMachine.Append(ctx, AppendCommand{QueueName: queueName, Envelopes: msgs, AtomicBatch: len(msgs) > 1})
		return err
	}
	cases := []struct {
		name   string
		write  func(context.Context, *Manager, ...*message.Envelope) error
		sizes  []int
		stored uint64
	}{
		{name: "publish at the limit", write: publish, sizes: []int{10}, stored: 1},
		{name: "publish above the limit", write: publish, sizes: []int{11}},
		{name: "append above the limit", write: appendTo, sizes: []int{11}},
		{name: "batch with one above the limit", write: appendTo, sizes: []int{1, 11}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store, err := logstorage.NewAdapter(t.TempDir(), logstorage.DefaultAdapterConfig())
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			m := NewManager(store, store, nil, DefaultConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
			cfg := types.DefaultQueueConfig(queueName, "$queue/small/#")
			cfg.MaxMessageSize = 10
			require.NoError(t, m.CreateQueue(ctx, cfg))
			msgs := make([]*message.Envelope, len(tc.sizes))
			for i, size := range tc.sizes {
				msgs[i] = newQueueEnvelope("1", topic, make([]byte, size))
			}

			err = tc.write(ctx, m, msgs...)

			if tc.stored == 0 {
				require.ErrorIs(t, err, ErrQueueMessageTooLarge)
			} else {
				require.NoError(t, err)
			}
			stored, err := store.Count(ctx, queueName)
			require.NoError(t, err)
			assert.Equal(t, tc.stored, stored)
		})
	}
}
