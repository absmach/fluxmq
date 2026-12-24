// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"testing"

	"github.com/absmach/fluxmq/mqtt/session"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSubscriptionCountFollowsSubscriptions(t *testing.T) {
	store := memory.New()
	b := newPersistenceBroker(t, store)
	open := func(b *Broker) *session.Session {
		s, _, err := b.CreateSession(movingClient, 5, session.Options{ExpiryInterval: 3600})
		require.NoError(t, err)
		return s
	}
	s := open(b)

	for _, step := range []struct {
		name string
		do   func() error
		want uint64
	}{
		{"subscribe", func() error { return b.subscribe(s, "a", 1, storage.SubscribeOptions{}) }, 1},
		{"subscribe again", func() error { return b.subscribe(s, "a", 0, storage.SubscribeOptions{}) }, 1},
		{"subscribe to a share group", func() error { return b.subscribe(s, "$share/g/a", 1, storage.SubscribeOptions{}) }, 2},
		{"unsubscribe", func() error { return b.unsubscribeInternal(s, "a") }, 1},
		{"unsubscribe again", func() error { return b.unsubscribeInternal(s, "a") }, 1},
	} {
		require.NoError(t, step.do(), step.name)
		assert.Equal(t, step.want, b.telemetry.stats.GetSubscriptions(), step.name)
	}

	require.NoError(t, b.Close())
	b = newPersistenceBroker(t, store)
	open(b)
	assert.Equal(t, uint64(1), b.telemetry.stats.GetSubscriptions(), "restored")
	require.NoError(t, b.DestroySession(movingClient))
	assert.Zero(t, b.telemetry.stats.GetSubscriptions(), "session ended")
}
