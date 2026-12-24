// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/absmach/fluxmq/logstorage"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newDeliveringManager returns a manager over the log store with its delivery
// loop running, and one queue with one consumer for each name.
func newDeliveringManager(tb testing.TB, deliver DeliveryTargetFunc, names ...string) *Manager {
	tb.Helper()
	store, err := logstorage.NewAdapter(tb.TempDir(), logstorage.DefaultAdapterConfig())
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = store.Close() })
	m := NewManager(store, store, deliver, DefaultConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	ctx := context.Background()
	for _, name := range names {
		require.NoError(tb, m.CreateQueue(ctx, types.DefaultQueueConfig(name, "$queue/"+name+"/#")))
		require.NoError(tb, m.Subscribe(ctx, name, "", name, "group", ""))
	}
	m.delivery.Start(ctx)
	tb.Cleanup(m.delivery.Stop)
	return m
}

func TestBlockedConsumerHoldsUpOnlyItsQueue(t *testing.T) {
	const slow, fast = "slow", "fast"
	blocked, release := make(chan struct{}), make(chan struct{})
	delivered := make(chan string, 1)
	m := newDeliveringManager(t, func(_ context.Context, clientID string, msg *message.Envelope) error {
		defer message.Release(msg)
		if clientID == slow {
			close(blocked)
			<-release
			return nil
		}
		delivered <- string(msg.PayloadBytes())
		return nil
	}, slow, fast)
	t.Cleanup(sync.OnceFunc(func() { close(release) }))

	require.NoError(t, m.Publish(context.Background(), newQueueEnvelope("1", "$queue/slow/a", []byte("held"))))
	<-blocked
	require.NoError(t, m.Publish(context.Background(), newQueueEnvelope("2", "$queue/fast/a", []byte("through"))))

	select {
	case payload := <-delivered:
		assert.Equal(t, "through", payload)
	case <-time.After(5 * time.Second):
		t.Fatal("a queue waited for the consumer of another one")
	}
}

func TestQueueIsDeliveredInOrder(t *testing.T) {
	const total = 500
	var inside atomic.Int32
	delivered := make(chan string, total)
	m := newDeliveringManager(t, func(_ context.Context, _ string, msg *message.Envelope) error {
		defer message.Release(msg)
		assert.EqualValues(t, 1, inside.Add(1), "one queue delivered from two goroutines")
		defer inside.Add(-1)
		delivered <- string(msg.PayloadBytes())
		return nil
	}, "jobs")

	for i := range total {
		require.NoError(t, m.Publish(context.Background(), newQueueEnvelope(fmt.Sprint(i), "$queue/jobs/a", fmt.Append(nil, i))))
	}
	for i := range total {
		select {
		case payload := <-delivered:
			require.Equal(t, fmt.Sprint(i), payload)
		case <-time.After(5 * time.Second):
			t.Fatalf("message %d was not delivered", i)
		}
	}
}

// BenchmarkDeliveryLoop measures publish to delivery through the running loop.
func BenchmarkDeliveryLoop(b *testing.B) {
	for _, queues := range []int{1, 8} {
		b.Run(fmt.Sprintf("queues=%d", queues), func(b *testing.B) {
			const perQueue = 100
			names := make([]string, queues)
			for i := range names {
				names[i] = fmt.Sprintf("q%d", i)
			}
			var pending sync.WaitGroup
			var m *Manager
			m = newDeliveringManager(b, func(_ context.Context, _ string, msg *message.Envelope) error {
				defer pending.Done()
				defer message.Release(msg)
				queue := msg.BrokerMeta.Queue
				return m.Ack(context.Background(), queue.Name, queue.GroupID, queue.Offset) //nolint:contextcheck // the delivery context belongs to the engine
			}, names...)
			payload := make([]byte, 128)
			b.ReportAllocs()
			for b.Loop() {
				pending.Add(queues * perQueue)
				for i := range perQueue {
					for _, name := range names {
						if err := m.Publish(context.Background(), newQueueEnvelope(fmt.Sprint(i), "$queue/"+name+"/a", payload)); err != nil {
							b.Fatal(err)
						}
					}
				}
				pending.Wait()
			}
			b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*queues*perQueue), "us/msg")
		})
	}
}
