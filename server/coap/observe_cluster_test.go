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
	"testing/synctest"

	"github.com/absmach/fluxmq/broker/router"
	"github.com/absmach/fluxmq/storage"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testNodeID = "node-1"

var errClusterDown = errors.New("cluster down")

var errOwned = errors.New("session owned by another node")

// fakeStore is the cluster state the nodes of a fake cluster share.
type fakeStore struct {
	mu         sync.Mutex
	acquireErr error
	addErr     error
	owners     map[string]string
	subs       map[string]string
	released   []string
	removed    []string
}

// fakeCluster is one node's view of a fakeStore.
type fakeCluster struct {
	*fakeStore
	node string
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{
		fakeStore: &fakeStore{owners: map[string]string{}, subs: map[string]string{}},
		node:      testNodeID,
	}
}

// onNode returns another node of the same cluster.
func (c *fakeCluster) onNode(node string) *fakeCluster {
	return &fakeCluster{fakeStore: c.fakeStore, node: node}
}

func (c *fakeCluster) NodeID() string { return c.node }

func (c *fakeCluster) AcquireSession(_ context.Context, clientID, nodeID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.acquireErr != nil {
		return c.acquireErr
	}
	if owner, ok := c.owners[clientID]; ok && owner != nodeID {
		return errOwned
	}
	c.owners[clientID] = nodeID
	return nil
}

func (c *fakeCluster) ReleaseSession(ctx context.Context, clientID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.owners[clientID] == c.node {
		delete(c.owners, clientID)
	}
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
	c.removed = append(c.removed, clientID)
	return nil
}

func (c *fakeCluster) state() (owners, subs map[string]string, released []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.owners), maps.Clone(c.subs), slices.Clone(c.released)
}

func (c *fakeCluster) removedSubs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.removed)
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
		name         string
		acquireErr   error
		addErr       error
		wantReleased int
	}{
		{name: "acquire_session", acquireErr: errClusterDown, wantReleased: 0},
		{name: "add_subscription", addErr: errClusterDown, wantReleased: 1},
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
			assert.Len(t, released, tc.wantReleased, "only a claim this registration made is released")
			assert.Equal(t, released, cl.removedSubs(), "only clean up subscriptions for sessions we acquired")
		})
	}
}

// One endpoint can observe the same resource through two nodes, for example
// after a load balancer moves it. Each node's observation has its own ID, so
// neither claims, nor ends, the other's.
func TestObservationsOnTwoNodesStayApart(t *testing.T) {
	nodeA := newFakeCluster()
	nodeB := nodeA.onNode("node-2")
	obsA, _ := newClusterObservations(t, nodeA)
	obsB, _ := newClusterObservations(t, nodeB)
	conn := newStubConn()

	_, _, err := obsA.register(conn, message.Token{1}, observeTopic)
	require.NoError(t, err)
	_, _, err = obsB.register(conn, message.Token{1}, observeTopic)
	require.NoError(t, err)

	owners, subs, _ := nodeA.state()
	require.Len(t, owners, 2)
	require.Len(t, subs, 2)

	obsB.deregister(conn, message.Token{1})
	owners, subs, _ = nodeA.state()
	assert.Len(t, subs, 1)
	for id := range subs {
		assert.Equal(t, testNodeID, owners[id], "node-1's observation must survive node-2's cancel")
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

type slowSubscriptionCluster struct {
	*fakeCluster
	earlyDeadline bool
	slowRemoval   bool
}

// AddEphemeralSubscription stores the subscription and then loses the reply,
// as etcd does when the Put commits just before the client deadline.
func (c slowSubscriptionCluster) AddEphemeralSubscription(ctx context.Context, clientID, filter string, qos byte, opts storage.SubscribeOptions) error {
	if err := c.fakeCluster.AddEphemeralSubscription(ctx, clientID, filter, qos, opts); err != nil {
		return err
	}
	if !c.earlyDeadline {
		<-ctx.Done()
	}
	return context.DeadlineExceeded
}

func (c slowSubscriptionCluster) RemoveSubscription(ctx context.Context, id, filter string) error {
	if err := c.fakeCluster.RemoveSubscription(ctx, id, filter); err != nil {
		return err
	}
	if c.slowRemoval {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func TestObservationReleasesSessionAfterSubscriptionTimeout(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		earlyDeadline, slowRemoval bool
	}{
		{name: "caller_deadline"},
		{name: "rpc_deadline", earlyDeadline: true},
		{name: "removal_deadline", slowRemoval: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cl := newFakeCluster()
				obs, r := newClusterObservations(t, cl)
				obs.cluster = slowSubscriptionCluster{fakeCluster: cl, earlyDeadline: tc.earlyDeadline, slowRemoval: tc.slowRemoval}

				_, _, err := obs.register(newStubConn(), message.Token{1}, observeTopic)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				owners, subs, released := cl.state()
				assert.Empty(t, owners)
				assert.Empty(t, subs, "a subscription stored before the deadline is removed")
				assert.Len(t, released, 1)
				assert.Len(t, cl.removedSubs(), 1)
				assert.Zero(t, routerObservers(t, r))
			})
		})
	}
}
