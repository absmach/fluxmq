// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package coap

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/absmach/fluxmq/broker/router"
	"github.com/absmach/fluxmq/storage"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testNodeID = "node-1"

var errClusterDown = errors.New("cluster down")

// fakeCluster records the cluster calls observations make.
type fakeCluster struct {
	mu         sync.Mutex
	acquireErr error
	addErr     error
	owners     map[string]string
	subs       map[string]string
	released   []string
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{owners: map[string]string{}, subs: map[string]string{}}
}

func (c *fakeCluster) NodeID() string { return testNodeID }

func (c *fakeCluster) AcquireSession(_ context.Context, clientID, nodeID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.acquireErr != nil {
		return c.acquireErr
	}
	c.owners[clientID] = nodeID
	return nil
}

func (c *fakeCluster) ReleaseSession(_ context.Context, clientID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.owners, clientID)
	c.released = append(c.released, clientID)
	return nil
}

func (c *fakeCluster) AddEphemeralSubscription(_ context.Context, clientID, filter string, _ byte, _ storage.SubscribeOptions) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.addErr != nil {
		return c.addErr
	}
	c.subs[clientID] = filter
	return nil
}

func (c *fakeCluster) RemoveSubscription(_ context.Context, clientID, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.subs, clientID)
	return nil
}

func (c *fakeCluster) state() (owners, subs map[string]string, released []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.owners), maps.Clone(c.subs), slices.Clone(c.released)
}

func newClusterObservations(t *testing.T, cl *fakeCluster) (*Observations, *router.TrieRouter) {
	t.Helper()
	r := router.NewRouter()
	obs := NewObservations(r, cl, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(obs.Close)
	return obs, r
}

func routerObservers(t *testing.T, r *router.TrieRouter) int {
	t.Helper()
	subs, err := r.Match(observeTopic)
	require.NoError(t, err)
	return len(subs)
}

// The cluster routes a publish to the node owning the subscriber, so an
// observation owns its ID on this node for as long as it lasts.
func TestObservationOwnsItsIDInCluster(t *testing.T) {
	cl := newFakeCluster()
	obs, _ := newClusterObservations(t, cl)
	conn := newStubConn()

	_, _, err := obs.register(conn, message.Token{1}, observeTopic)
	require.NoError(t, err)

	owners, subs, _ := cl.state()
	require.Len(t, owners, 1)
	for id, node := range owners {
		assert.Equal(t, testNodeID, node)
		assert.Equal(t, observeTopic, subs[id])
	}

	obs.deregister(conn, message.Token{1})
	owners, subs, released := cl.state()
	assert.Empty(t, owners)
	assert.Empty(t, subs)
	assert.Len(t, released, 1)
}

// An observation the cluster cannot route to would get only this node's
// messages, so the registration fails and leaves nothing behind.
func TestObservationFailsWhenClusterRefuses(t *testing.T) {
	cases := []struct {
		name       string
		acquireErr error
		addErr     error
	}{
		{name: "acquire_session", acquireErr: errClusterDown},
		{name: "add_subscription", addErr: errClusterDown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cl := newFakeCluster()
			cl.acquireErr, cl.addErr = tc.acquireErr, tc.addErr
			obs, r := newClusterObservations(t, cl)

			_, _, err := obs.register(newStubConn(), message.Token{1}, observeTopic)
			require.ErrorIs(t, err, errClusterDown)

			assert.Equal(t, 0, routerObservers(t, r))
			owners, subs, released := cl.state()
			assert.Empty(t, owners)
			assert.Empty(t, subs)
			assert.Len(t, released, 1)
		})
	}
}

// closedConn is a session that closed before its observation registered:
// go-coap runs no close hook added after that.
type closedConn struct {
	*stubConn
	ctx context.Context
}

func newClosedConn() *closedConn {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return &closedConn{stubConn: newStubConn(), ctx: ctx}
}

func (c *closedConn) Context() context.Context { return c.ctx }

func TestObservationOnClosedSessionIsUndone(t *testing.T) {
	cl := newFakeCluster()
	obs, r := newClusterObservations(t, cl)
	conn := newClosedConn()

	_, _, err := obs.register(conn, message.Token{1}, observeTopic)
	require.ErrorIs(t, err, errObservationEnded)

	assert.Equal(t, 0, routerObservers(t, r))
	assert.False(t, obs.observing(conn))
	owners, subs, _ := cl.state()
	assert.Empty(t, owners)
	assert.Empty(t, subs)
}

// An observation whose claim this node lost no longer gets the cluster's
// messages, so it ends and leaves nothing behind.
func TestObservationEndsWhenLeaseIsLost(t *testing.T) {
	cl := newFakeCluster()
	obs, r := newClusterObservations(t, cl)
	conn := newStubConn()

	_, _, err := obs.register(conn, message.Token{1}, observeTopic)
	require.NoError(t, err)
	owners, _, _ := cl.state()
	require.Len(t, owners, 1)
	ids := slices.Collect(maps.Keys(owners))

	obs.HandleSessionLeaseLost(context.Background(), append(ids, "coap:observe/unknown"))

	assert.False(t, obs.observing(conn))
	assert.Equal(t, 0, routerObservers(t, r))
	_, subs, released := cl.state()
	assert.Empty(t, subs)
	assert.Equal(t, ids, released)
}
