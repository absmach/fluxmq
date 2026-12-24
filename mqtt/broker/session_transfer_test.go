// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"

	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/mqtt/session"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const movingClient = "moving"

// transferSession moves the client's session from one broker to another the way
// a CONNECT on the new node does.
func transferSession(t *testing.T, from *Broker) (*Broker, *session.Session) {
	t.Helper()
	state, err := from.GetSessionStateAndClose(context.Background(), movingClient, nil)
	require.NoError(t, err)

	to := NewBroker(memory.New(), &takeoverCluster{Cluster: cluster.NewNoopCluster("node-local"), state: state})
	t.Cleanup(func() { _ = to.Close() })
	s, _, err := to.CreateSession(movingClient, 5, session.Options{ExpiryInterval: 3600})
	require.NoError(t, err)
	return to, s
}

func TestTransferredSubscriptionKeepsItsOptions(t *testing.T) {
	from := newPersistenceBroker(t, memory.New())
	s, _, err := from.CreateSession(movingClient, 5, session.Options{ExpiryInterval: 3600})
	require.NoError(t, err)
	opts := storage.SubscribeOptions{NoLocal: true, RetainAsPublished: true, RetainHandling: 2}
	require.NoError(t, from.subscribe(s, "a/#", 1, opts))

	to, moved := transferSession(t, from)

	assert.Equal(t, opts, moved.GetSubscriptions()["a/#"])
	routed, err := to.router.Match("a/b")
	require.NoError(t, err)
	require.Len(t, routed, 1)
	assert.Equal(t, opts, routed[0].Options)
	stored, err := to.stores.subscriptions.GetForClient(movingClient)
	require.NoError(t, err)
	require.Len(t, stored, 1)
	assert.Equal(t, opts, stored[0].Options)
}

func TestRestoredShareGroupMemberReceivesMessages(t *testing.T) {
	const filter = "$share/group/jobs/#"
	subscribed := func(t *testing.T, store storage.Store) *Broker {
		b := newPersistenceBroker(t, store)
		s, _, err := b.CreateSession(movingClient, 5, session.Options{ExpiryInterval: 3600})
		require.NoError(t, err)
		require.NoError(t, b.subscribe(s, filter, 1, storage.SubscribeOptions{}))
		return b
	}

	for name, restore := range map[string]func(*testing.T) (*Broker, *session.Session){
		"from storage": func(t *testing.T) (*Broker, *session.Session) {
			store := memory.New()
			require.NoError(t, subscribed(t, store).Close())
			b := newPersistenceBroker(t, store)
			s, _, err := b.CreateSession(movingClient, 5, session.Options{ExpiryInterval: 3600})
			require.NoError(t, err)
			return b, s
		},
		"from another node": func(t *testing.T) (*Broker, *session.Session) {
			return transferSession(t, subscribed(t, memory.New()))
		},
	} {
		t.Run(name, func(t *testing.T) {
			b, s := restore(t)
			conn := &captureConnection{}
			_, err := s.Connect(conn)
			require.NoError(t, err)

			publish := func() {
				msg := message.NewDelivery("jobs/1", []byte("x"), 1, false)
				defer message.Release(msg)
				require.NoError(t, b.distribute(context.Background(), msg))
			}
			publish()
			assert.Len(t, conn.packets, 1)

			require.NoError(t, b.unsubscribeInternal(s, filter))
			publish()
			assert.Len(t, conn.packets, 1, "the member left the group")
		})
	}
}
