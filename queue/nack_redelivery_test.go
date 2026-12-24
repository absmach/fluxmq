// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"context"
	"testing"
	"time"

	"github.com/absmach/fluxmq/logstorage"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	nackQueue  = "nacked"
	nackGroup  = "g"
	nackClient = "only"
)

// nackFixture is a queue with one consumer on a store that can be reopened.
type nackFixture struct {
	*Manager
	delivered []string
}

func openNackFixture(t *testing.T, dir string, cfg Config) (*nackFixture, *logstorage.Adapter) {
	t.Helper()
	store, err := logstorage.NewAdapter(dir, logstorage.DefaultAdapterConfig())
	require.NoError(t, err)
	f := &nackFixture{}
	f.Manager = NewManager(store, store, DeliveryTargetFunc(func(_ context.Context, _ string, msg *message.Envelope) error {
		f.delivered = append(f.delivered, string(msg.PayloadBytes()))
		message.Release(msg)
		return nil
	}), cfg, nil, nil)
	return f, store
}

func (f *nackFixture) deliver(t *testing.T) []string {
	t.Helper()
	f.delivered = nil
	f.delivery.DeliverQueue(t.Context(), nackQueue)
	return f.delivered
}

func (f *nackFixture) fill(t *testing.T) {
	t.Helper()
	require.NoError(t, f.CreateQueue(t.Context(), types.DefaultQueueConfig(nackQueue, "$queue/nacked/#")))
	require.NoError(t, f.Subscribe(t.Context(), nackQueue, "", nackClient, nackGroup, ""))
	require.NoError(t, f.Publish(t.Context(), newQueueEnvelope("m", "$queue/nacked/m", []byte("m"))))
	require.Equal(t, []string{"m"}, f.deliver(t))
}

// The only consumer of a group gets a message back that it returned. It used to
// wait for another consumer, for ever if there was none.
func TestNackRedeliversToTheOnlyConsumer(t *testing.T) {
	f, store := openNackFixture(t, t.TempDir(), DefaultConfig())
	t.Cleanup(func() { _ = store.Close() })
	f.fill(t)
	require.Empty(t, f.deliver(t), "an unsettled message is not delivered again")

	for range 2 {
		require.NoError(t, f.Nack(t.Context(), nackQueue, nackGroup, 0))
		assert.Equal(t, []string{"m"}, f.deliver(t))
		assert.Empty(t, f.deliver(t), "one nack, one redelivery")
	}

	require.NoError(t, f.Ack(t.Context(), nackQueue, nackGroup, 0))
	assert.Empty(t, f.deliver(t))
}

func TestNackSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	f, store := openNackFixture(t, dir, DefaultConfig())
	f.fill(t)
	require.NoError(t, f.Nack(t.Context(), nackQueue, nackGroup, 0))
	require.NoError(t, store.Close())

	f, store = openNackFixture(t, dir, DefaultConfig())
	t.Cleanup(func() { _ = store.Close() })

	assert.Equal(t, []string{"m"}, f.deliver(t))
}

// A consumer that is slower than the visibility timeout may still be working on
// a message, so that message goes to others but not to the consumer again.
func TestSlowConsumerDoesNotGetItsOwnMessageAgain(t *testing.T) {
	cfg := DefaultConfig()
	cfg.VisibilityTimeout = 100 * time.Millisecond
	f, store := openNackFixture(t, t.TempDir(), cfg)
	t.Cleanup(func() { _ = store.Close() })
	f.fill(t)

	for start := time.Now(); time.Since(start) < 2*cfg.VisibilityTimeout; {
		require.Empty(t, f.deliver(t))
	}

	require.NoError(t, f.Subscribe(t.Context(), nackQueue, "", "other", nackGroup, ""))
	assert.Equal(t, []string{"m"}, f.deliver(t))
}

// Returning a message over and over ends at the delivery limit.
func TestNackCountsTowardsTheDeliveryLimit(t *testing.T) {
	f, store := openNackFixture(t, t.TempDir(), DefaultConfig())
	t.Cleanup(func() { _ = store.Close() })
	f.fill(t)

	for range 3 {
		require.NoError(t, f.Nack(t.Context(), nackQueue, nackGroup, 0))
		require.Equal(t, []string{"m"}, f.deliver(t))
	}

	group, err := store.GetConsumerGroup(t.Context(), nackQueue, nackGroup)
	require.NoError(t, err)
	entry, owner := group.FindPending(0)
	require.Equal(t, nackClient, owner)
	assert.Equal(t, 4, entry.DeliveryCount)
	assert.False(t, entry.Returned())
}
