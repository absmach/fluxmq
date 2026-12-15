// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/absmach/fluxmq/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// unsubscribingRecorder ends the subscription of every session whose lease
// is lost, as the CoAP observations do.
type unsubscribingRecorder struct {
	*leaseLossRecorder
	c      *EtcdCluster
	filter string
}

func (r *unsubscribingRecorder) HandleSessionLeaseLost(ctx context.Context, clientIDs []string) {
	for _, clientID := range clientIDs {
		_ = r.c.RemoveSubscription(ctx, clientID, r.filter)
	}
	r.leaseLossRecorder.HandleSessionLeaseLost(ctx, clientIDs)
}

func keyLease(t *testing.T, c *EtcdCluster, key string) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := c.client.Get(ctx, key)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1, "key %s missing", key)
	return resp.Kvs[0].Lease
}

// An ephemeral subscription lives under the node's session lease, so etcd
// drops it when the node dies, and removing it stops the node from
// restoring it.
func TestEphemeralSubscriptionUsesSessionLease(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const clientID, filter = "coap:observe/a/01/1", "sensors/#"
	key := subscriptionsPrefix + clientID
	require.NoError(t, c.AddEphemeralSubscription(ctx, clientID, filter, 0, storage.SubscribeOptions{}))

	assert.Equal(t, currentLease(c), keyLease(t, c, key))
	subs, err := c.GetSubscriptionsForClient(ctx, clientID)
	require.NoError(t, err)
	require.Len(t, subs, 1)
	assert.Equal(t, filter, subs[0].Filter)

	require.NoError(t, c.RemoveSubscription(ctx, clientID, filter))
	assert.False(t, etcdKeyExists(t, c, key))
	_, tracked := c.getLeasedKey(key)
	assert.False(t, tracked, "a removed subscription must not be restored")
}

// When the node loses its lease, a subscriber that loses its session claim
// and removes its subscription stays removed; one that keeps it is restored
// under the new lease.
func TestEphemeralSubscriptionAfterLeaseLoss(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	const filter = "sensors/#"
	c.SetMessageHandler(&unsubscribingRecorder{leaseLossRecorder: newLeaseLossRecorder(), c: c, filter: filter})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const owned, unowned = "coap:observe/a/01/1", "coap:observe/a/02/2"
	require.NoError(t, c.AcquireSession(ctx, owned, c.nodeID))
	require.NoError(t, c.AddEphemeralSubscription(ctx, owned, filter, 0, storage.SubscribeOptions{}))
	require.NoError(t, c.AddEphemeralSubscription(ctx, unowned, filter, 0, storage.SubscribeOptions{}))

	oldLease := currentLease(c)
	_, err := c.client.Revoke(ctx, clientv3.LeaseID(oldLease))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return currentLease(c) != oldLease && etcdKeyExists(t, c, subscriptionsPrefix+unowned)
	}, recoveryWait, pollInterval, "unowned subscription was not restored")
	assert.Equal(t, currentLease(c), keyLease(t, c, subscriptionsPrefix+unowned))
	// Recovery may restore it a moment before the subscriber removes it.
	assert.Eventually(t, func() bool {
		return !etcdKeyExists(t, c, subscriptionsPrefix+owned)
	}, recoveryWait, pollInterval, "a fenced subscriber's subscription came back")
	_, tracked := c.getLeasedKey(subscriptionsPrefix + owned)
	assert.False(t, tracked)
}
