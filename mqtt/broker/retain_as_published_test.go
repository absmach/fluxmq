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

// peerCluster hands every routed publish to one peer broker.
type peerCluster struct {
	*cluster.NoopCluster
	peer *Broker
}

func (c *peerCluster) RoutePublish(ctx context.Context, msg *message.Envelope) error {
	return c.peer.ForwardPublish(ctx, msg)
}

func TestRetainAsPublishedAcrossNodes(t *testing.T) {
	remote := NewBroker(memory.New(), nil)
	defer remote.Close()
	local := NewBroker(memory.New(), &peerCluster{NoopCluster: cluster.NewNoopCluster("local"), peer: remote})
	defer local.Close()

	// Offline persistent subscribers queue what they are sent, flag included.
	subscribers := make(map[string]*session.Session)
	for clientID, keep := range map[string]bool{"keeps": true, "clears": false} {
		for node, b := range map[string]*Broker{"local": local, "remote": remote} {
			s, _, err := b.CreateSession(clientID, 5, session.Options{ExpiryInterval: 300})
			require.NoError(t, err)
			require.NoError(t, b.subscribe(s, "t", 1, storage.SubscribeOptions{RetainAsPublished: keep}))
			subscribers[node+"/"+clientID] = s
		}
	}

	for _, retain := range []bool{true, false} {
		msg := message.NewDelivery("t", []byte("x"), 1, retain)
		require.NoError(t, local.distribute(context.Background(), msg))
		message.Release(msg)

		for name, s := range subscribers {
			got := s.OfflineQueue().Dequeue()
			require.NotNil(t, got, name)
			want := retain && (name == "local/keeps" || name == "remote/keeps")
			assert.Equal(t, want, got.BrokerMeta.Delivery.Retain, "%s, published with retain=%v", name, retain)
			message.Release(got)
		}
	}
}
