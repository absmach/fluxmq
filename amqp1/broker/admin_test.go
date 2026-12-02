// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/absmach/fluxmq/amqp1/performatives"
	"github.com/stretchr/testify/require"
)

func TestConnectionSnapshotsTrackReceiverLifecycle(t *testing.T) {
	b := New(nil, nil, nil)
	c := &Connection{broker: b, containerID: "client", ctx: context.Background(), sessions: map[uint16]*Session{}}
	s := newSession(c, 0, 0, 16)
	c.sessions[0] = s
	b.registerConnection(c.containerID, c)
	defer b.unregisterConnection(c.containerID)
	require.Len(t, b.ConnectionSnapshots(), 1)
	snap, ok := b.ConnectionSnapshot("client")
	require.True(t, ok)
	require.Equal(t, PrefixedClientID("client"), snap.ClientID)
	require.False(t, snap.ConnectedAt.IsZero())
	require.Empty(t, snap.Subscriptions)
	l := newLink(s, &performatives.Attach{Name: "receiver", Role: true, Source: &performatives.Source{Address: "orders.*"}})
	s.links[0] = l
	// An attached link is only a subscription after registration succeeds.
	snap, _ = b.ConnectionSnapshot("client")
	require.Empty(t, snap.Subscriptions)
	l.subscribe()
	snap, _ = b.ConnectionSnapshot("client")
	require.Equal(t, []SubscriptionSnapshot{{Filter: "orders/+"}}, snap.Subscriptions)
	// Returned snapshots are detached copies.
	snap.Subscriptions[0].Filter = "changed"
	snap, _ = b.ConnectionSnapshot("client")
	require.Equal(t, "orders/+", snap.Subscriptions[0].Filter)
	l.detach()
	snap, _ = b.ConnectionSnapshot("client")
	require.Empty(t, snap.Subscriptions)
	c.closed.Store(true)
	require.Empty(t, b.ConnectionSnapshots())
	_, ok = b.ConnectionSnapshot("client")
	require.False(t, ok)
}

func TestFailedHandshakeDoesNotChangeConnectionCounts(t *testing.T) {
	b := New(nil, nil, nil)
	client, server := net.Pipe()
	require.NoError(t, client.Close())
	b.HandleConnection(context.Background(), server)
	require.Zero(t, b.GetStats().GetCurrentConnections())
	require.Zero(t, b.GetStats().GetDisconnections())
}

const stalledAddress = "stalled/topic"

func TestDeliveryToStalledPeerDoesNotBlockInventory(t *testing.T) {
	b := New(nil, nil, nil)
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close() })
	c := newConnection(context.Background(), b, server)
	c.containerID = "stalled"
	s := newSession(c, 0, 0, 16)
	s.remoteIncomingWindow = 10
	c.sessions[0] = s
	b.registerConnection(c.containerID, c)
	l := newLink(s, &performatives.Attach{Name: "receiver", Role: true, Source: &performatives.Source{Address: stalledAddress}})
	l.credit = 1
	s.links[0] = l

	go c.deliverMessage(stalledAddress, []byte("payload"), nil, 0)
	// The pipe has no buffer, so reading one byte proves the write has started
	// and leaves it blocked on the rest of the frame.
	_, err := client.Read(make([]byte, 1))
	require.NoError(t, err)

	require.True(t, c.sessionsMu.TryLock(), "session table locked during delivery")
	c.sessionsMu.Unlock()
	require.True(t, s.linksMu.TryLock(), "link table locked during delivery")
	s.linksMu.Unlock()
}

func TestConnectionSnapshotConcurrentLinkChanges(t *testing.T) {
	b := New(nil, nil, nil)
	c := &Connection{sessions: map[uint16]*Session{}}
	s := newSession(c, 0, 0, 16)
	c.sessions[0] = s
	b.registerConnection("race", c)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			l := &Link{}
			l.adminSubscription.Store(&SubscriptionSnapshot{Filter: "events/+"})
			s.linksMu.Lock()
			s.links[0] = l
			s.linksMu.Unlock()
			l.adminSubscription.Store(nil)
			s.linksMu.Lock()
			delete(s.links, 0)
			s.linksMu.Unlock()
		}
	}()
	for i := 0; i < 1000; i++ {
		b.ConnectionSnapshots()
	}
	wg.Wait()
}
