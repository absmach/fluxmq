// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/absmach/fluxmq/message"
	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/absmach/fluxmq/pkg/proto/cluster/v1/clusterv1connect"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	retainedTopic     = "plant/state"
	retainedThreshold = 16
)

// retainedNodes runs the retained stores of several nodes against one etcd,
// each able to fetch payloads from the local stores of the others.
type retainedNodes struct {
	t      *testing.T
	client *clientv3.Client
	locals map[string]storage.RetainedStore
	stores map[string]*RetainedStore
}

func newRetainedNodes(t *testing.T, client *clientv3.Client, ids ...string) *retainedNodes {
	t.Helper()
	n := &retainedNodes{
		t:      t,
		client: client,
		locals: make(map[string]storage.RetainedStore),
		stores: make(map[string]*RetainedStore),
	}
	for _, id := range ids {
		n.locals[id] = memory.New().Retained()
	}
	for _, id := range ids {
		n.start(id)
		t.Cleanup(func() { n.stop(id) })
	}
	return n
}

func (n *retainedNodes) start(id string) {
	transport := newTestTransport(id, nil)
	transport.peerClients = make(map[string]clusterv1connect.BrokerServiceClient)
	for peer, local := range n.locals {
		transport.peerClients[peer] = &mockBrokerClient{fetchRetainedFn: serveRetained(local)}
	}
	n.stores[id] = NewRetainedStore(id, n.locals[id], n.client, transport, retainedThreshold, testLogger(n.t))
}

func (n *retainedNodes) stop(id string) {
	if store := n.stores[id]; store != nil {
		assert.NoError(n.t, store.Close())
		n.stores[id] = nil
	}
}

func serveRetained(local storage.RetainedStore) func(context.Context, *connect.Request[clusterv1.FetchRetainedRequest]) (*connect.Response[clusterv1.FetchRetainedResponse], error) {
	return func(ctx context.Context, req *connect.Request[clusterv1.FetchRetainedRequest]) (*connect.Response[clusterv1.FetchRetainedResponse], error) {
		msg, err := local.Get(ctx, req.Msg.Topic)
		if errors.Is(err, storage.ErrNotFound) {
			return connect.NewResponse(&clusterv1.FetchRetainedResponse{}), nil
		}
		if err != nil {
			return nil, err
		}
		defer message.Release(msg)
		encoded, err := encodeEnvelope(msg)
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(&clusterv1.FetchRetainedResponse{
			Found:   true,
			Message: &clusterv1.RetainedMessage{Envelope: encoded},
		}), nil
	}
}

func (n *retainedNodes) retain(id, payload string) {
	n.t.Helper()
	msg := message.NewDelivery(retainedTopic, []byte(payload), 1, true)
	defer message.Release(msg)
	require.NoError(n.t, n.stores[id].Set(n.t.Context(), retainedTopic, msg))
}

// payload is what a new subscriber on the node would receive, or "" for nothing.
func (n *retainedNodes) payload(id string) string {
	matched, err := n.stores[id].Match(n.t.Context(), "plant/#")
	if err != nil {
		return err.Error()
	}
	var payloads []string
	for _, msg := range matched {
		payloads = append(payloads, string(msg.PayloadBytes()))
		message.Release(msg)
	}
	return strings.Join(payloads, ",")
}

func (n *retainedNodes) requireEverywhere(want string) {
	n.t.Helper()
	for id, store := range n.stores {
		if store == nil {
			continue
		}
		require.EventuallyWithT(n.t, func(c *assert.CollectT) {
			assert.Equal(c, want, n.payload(id))
		}, 5*time.Second, 5*time.Millisecond, "node %s", id)
	}
}

func TestRetainedStore_NodesServeLatestMessage(t *testing.T) {
	small := func(i int) string { return fmt.Sprintf("small %d", i) }
	client := newSingleNodeEtcdCluster(t).client
	large := func(i int) string { return fmt.Sprintf("large %d %s", i, strings.Repeat("x", retainedThreshold)) }

	for _, tc := range []struct {
		name   string
		writes []func(int) string
	}{
		{"small then small", []func(int) string{small, small}},
		{"small then large", []func(int) string{small, large}},
		{"large then small", []func(int) string{large, small}},
		{"large then large", []func(int) string{large, large}},
		{"back and forth", []func(int) string{small, large, small, large, large, small}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ids := []string{testNode1, testNode2, testNode3}
			nodes := newRetainedNodes(t, client, ids...)

			var last string
			for i, payload := range tc.writes {
				last = payload(i)
				nodes.retain(ids[i%len(ids)], last)
				nodes.requireEverywhere(last)
				nodes.requireEverywhere(last) // Now from the local copy.
			}

			// A node that restarts reads the current message, not a leftover.
			nodes.stop(testNode1)
			nodes.start(testNode1)
			nodes.requireEverywhere(last)

			require.NoError(t, nodes.stores[testNode2].Delete(t.Context(), retainedTopic))
			nodes.requireEverywhere("")
			nodes.stop(testNode3)
			nodes.start(testNode3)
			nodes.requireEverywhere("")
		})
	}
}

func TestRetainedStore_CatchesUpAfterDowntime(t *testing.T) {
	large := strings.Repeat("x", retainedThreshold)
	nodes := newRetainedNodes(t, newSingleNodeEtcdCluster(t).client, testNode1, testNode2)
	nodes.retain(testNode1, "old")
	nodes.requireEverywhere("old")

	nodes.stop(testNode2)
	nodes.retain(testNode1, large)
	nodes.start(testNode2)
	nodes.requireEverywhere(large)

	// The same after losing only the watch: a reload must notice the deletion.
	store := nodes.stores[testNode2]
	require.NoError(t, nodes.stores[testNode1].Delete(t.Context(), retainedTopic))
	require.NoError(t, store.loadMetadataCache())
	assert.Empty(t, nodes.payload(testNode2))
}

func TestRetainedStore_ConcurrentWritersConverge(t *testing.T) {
	nodes := newRetainedNodes(t, newSingleNodeEtcdCluster(t).client, testNode1, testNode2)

	var wg sync.WaitGroup
	for id, store := range nodes.stores {
		wg.Go(func() {
			for i := range 50 {
				payload := fmt.Sprintf("%s %d", id, i)
				if i%2 == 0 {
					payload += strings.Repeat("x", retainedThreshold)
				}
				msg := message.NewDelivery(retainedTopic, []byte(payload), 1, true)
				assert.NoError(t, store.Set(t.Context(), retainedTopic, msg))
				message.Release(msg)
				nodes.payload(id)
			}
		})
	}
	wg.Wait()

	// The last write in etcd's order wins on both nodes.
	resp, err := nodes.client.Get(t.Context(), "/mqtt/retained-", clientv3.WithPrefix())
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1, "a topic has one entry")
	require.Eventually(t, func() bool {
		first := nodes.payload(testNode1)
		return first != "" && first == nodes.payload(testNode2) &&
			nodes.stores[testNode1].metadata(retainedTopic).revision == resp.Kvs[0].ModRevision &&
			nodes.stores[testNode2].metadata(retainedTopic).revision == resp.Kvs[0].ModRevision
	}, 5*time.Second, 5*time.Millisecond)
}
