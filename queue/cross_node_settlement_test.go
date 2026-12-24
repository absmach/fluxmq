// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/logstorage"
	"github.com/absmach/fluxmq/message"
	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testNode3 = "node-3"

// queueTestCluster joins managers by a shared consumer directory and direct
// calls, without a network.
type queueTestCluster struct {
	mu        sync.Mutex
	consumers map[string]*cluster.QueueConsumerInfo
	nodes     map[string]*queueTestNode
}

type queueTestNode struct {
	*mockCluster
	peers       *queueTestCluster
	manager     *Manager
	unreachable bool

	mu       sync.Mutex
	received []receivedDelivery
}

// receivedDelivery is what a client keeps to settle a delivery.
type receivedDelivery struct {
	clientID string
	body     string
	groupID  string
	offset   uint64
}

func newQueueTestCluster(t *testing.T, visibilityTimeout time.Duration, nodeIDs ...string) *queueTestCluster {
	t.Helper()
	c := &queueTestCluster{
		consumers: make(map[string]*cluster.QueueConsumerInfo),
		nodes:     make(map[string]*queueTestNode),
	}
	for _, id := range nodeIDs {
		store, err := logstorage.NewAdapter(t.TempDir(), logstorage.DefaultAdapterConfig())
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close()) })

		node := &queueTestNode{mockCluster: newMockCluster(id), peers: c}
		config := DefaultConfig()
		config.VisibilityTimeout = visibilityTimeout
		node.manager = NewManager(store, store, DeliveryTargetFunc(node.receive), config,
			slog.New(slog.NewTextHandler(io.Discard, nil)), node)
		c.nodes[id] = node
	}
	return c
}

func (n *queueTestNode) receive(_ context.Context, clientID string, msg *message.Envelope) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.received = append(n.received, receivedDelivery{
		clientID: clientID,
		body:     string(msg.PayloadBytes()),
		groupID:  msg.BrokerMeta.Queue.GroupID,
		offset:   msg.BrokerMeta.Queue.Offset,
	})
	message.Release(msg)
	return nil
}

// take returns what the clients of the node received since the last call.
func (n *queueTestNode) take() []receivedDelivery {
	n.mu.Lock()
	defer n.mu.Unlock()
	received := n.received
	n.received = nil
	return received
}

func (n *queueTestNode) RegisterQueueConsumer(_ context.Context, info *cluster.QueueConsumerInfo) error {
	n.peers.mu.Lock()
	defer n.peers.mu.Unlock()
	n.peers.consumers[info.QueueName+"/"+info.GroupID+"/"+info.ConsumerID] = info
	return nil
}

func (n *queueTestNode) UnregisterQueueConsumer(_ context.Context, queueName, groupID, consumerID string) error {
	n.peers.mu.Lock()
	defer n.peers.mu.Unlock()
	delete(n.peers.consumers, queueName+"/"+groupID+"/"+consumerID)
	return nil
}

func (n *queueTestNode) ListQueueConsumers(_ context.Context, queueName string) ([]*cluster.QueueConsumerInfo, error) {
	n.peers.mu.Lock()
	defer n.peers.mu.Unlock()
	var consumers []*cluster.QueueConsumerInfo
	for _, info := range n.peers.consumers {
		if info.QueueName == queueName {
			consumers = append(consumers, info)
		}
	}
	return consumers, nil
}

func (n *queueTestNode) Nodes() []cluster.NodeInfo {
	nodes := make([]cluster.NodeInfo, 0, len(n.peers.nodes))
	for id := range n.peers.nodes {
		nodes = append(nodes, cluster.NodeInfo{ID: id})
	}
	return nodes
}

func (n *queueTestNode) RouteQueueMessage(ctx context.Context, nodeID, clientID string, msg *message.Envelope) error {
	return n.peers.nodes[nodeID].manager.DeliverQueueMessage(ctx, clientID, msg.Clone())
}

func (n *queueTestNode) SettleQueueMessage(ctx context.Context, nodeID string, settlement *clusterv1.SettleQueueMessageRequest) error {
	return n.peers.nodes[nodeID].manager.HandleQueueSettlement(ctx, settlement)
}

func (n *queueTestNode) ListAllQueueConsumers(context.Context) ([]*cluster.QueueConsumerInfo, error) {
	n.peers.mu.Lock()
	defer n.peers.mu.Unlock()
	return slices.Collect(maps.Values(n.peers.consumers)), nil
}

func (n *queueTestNode) ForwardQueuePublish(ctx context.Context, nodeID string, msg *message.Envelope, targetQueues []string, _ bool) error {
	peer := n.peers.nodes[nodeID]
	if peer.unreachable {
		return errors.New("peer is unreachable")
	}
	return peer.manager.HandleQueuePublish(ctx, msg, types.PublishForwarded, targetQueues)
}

// storeJobs creates the queue on a node and stores one job per body there.
func (n *queueTestNode) storeJobs(t *testing.T, bodies ...string) {
	t.Helper()
	config := types.DefaultQueueConfig(testQueueJobs, "$queue/jobs/#")
	config.DLQConfig.Enabled = true
	require.NoError(t, n.manager.CreateQueue(t.Context(), config))
	for _, body := range bodies {
		require.NoError(t, n.manager.Publish(t.Context(), publishEnvelope(t, "$queue/jobs", []byte(body))))
	}
}

func (n *queueTestNode) subscribe(t *testing.T, clientID string) {
	t.Helper()
	require.NoError(t, n.manager.Subscribe(t.Context(), testQueueJobs, "", clientID, testGroupWorkers, ""))
}

func (n *queueTestNode) group(t *testing.T) *types.ConsumerGroup {
	t.Helper()
	group, err := n.manager.groupStore.GetConsumerGroup(t.Context(), testQueueJobs, testGroupWorkers)
	require.NoError(t, err)
	return group
}

func (n *queueTestNode) deliver(rounds int) {
	for range rounds {
		n.manager.deliverMessages()
	}
}

func TestMessageHeldOnAnotherNodeIsNotDeliveredTwice(t *testing.T) {
	c := newQueueTestCluster(t, time.Hour, node1, testNode2, testNode3)
	storing, second, third := c.nodes[node1], c.nodes[testNode2], c.nodes[testNode3]
	storing.storeJobs(t, "a", "b", "c", "d")
	second.subscribe(t, testClientOneID)
	third.subscribe(t, testClientTwoID)

	storing.deliver(5)

	received := append(second.take(), third.take()...)
	bodies := make([]string, 0, len(received))
	for _, d := range received {
		bodies = append(bodies, d.body)
	}
	assert.ElementsMatch(t, []string{"a", "b", "c", "d"}, bodies)
}

func TestSettlementReachesTheNodeThatStoresTheMessage(t *testing.T) {
	tests := []struct {
		name        string
		settle      func(m *Manager, d receivedDelivery) error
		redelivered bool
		deadLetters int
	}{
		{
			name: "ack",
			settle: func(m *Manager, d receivedDelivery) error {
				return m.Ack(t.Context(), testQueueJobs, d.groupID, d.offset)
			},
		},
		{
			name: "nack",
			settle: func(m *Manager, d receivedDelivery) error {
				return m.Nack(t.Context(), testQueueJobs, d.groupID, d.offset)
			},
			redelivered: true,
		},
		{
			name: "reject",
			settle: func(m *Manager, d receivedDelivery) error {
				return m.Reject(t.Context(), testQueueJobs, d.groupID, d.offset, "invalid")
			},
			deadLetters: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newQueueTestCluster(t, time.Hour, node1, testNode2)
			storing, connected := c.nodes[node1], c.nodes[testNode2]
			storing.storeJobs(t, "job")
			// The other node has a message of its own at the same offset.
			connected.storeJobs(t, "own")
			connected.subscribe(t, testClientOneID)
			storing.deliver(1)
			received := connected.take()
			require.Len(t, received, 1)
			require.Equal(t, "job", received[0].body)
			connected.deliver(1)
			require.Len(t, connected.take(), 1)

			require.NoError(t, tt.settle(connected.manager, received[0]))

			assert.Equal(t, 1, connected.group(t).PendingCount(), "the message of the other node is still held")
			storing.subscribe(t, testClientTwoID)
			storing.deliver(1)
			redelivered := slices.ContainsFunc(append(storing.take(), connected.take()...), func(d receivedDelivery) bool {
				return d.body == "job"
			})
			assert.Equal(t, tt.redelivered, redelivered)
			if !tt.redelivered {
				assert.Zero(t, storing.group(t).PendingCount())
			}
			assert.EqualValues(t, tt.deadLetters, storing.manager.GetMetrics().DLQCount)
		})
	}
}

// The publisher's node has another queue that takes the message, and does not
// know the queue its consumers are on.
func TestPublishToAQueueOfOtherNodesIsStoredOnce(t *testing.T) {
	for _, unreachable := range []string{"", testNode2} {
		t.Run("unreachable="+unreachable, func(t *testing.T) {
			c := newQueueTestCluster(t, time.Hour, node1, testNode2, testNode3)
			publishing, second, third := c.nodes[node1], c.nodes[testNode2], c.nodes[testNode3]
			for _, node := range c.nodes {
				require.NoError(t, node.manager.CreateQueue(t.Context(), types.DefaultQueueConfig("audit", "$queue/#")))
				node.unreachable = node.nodeID == unreachable
			}
			second.subscribe(t, testClientOneID)
			third.subscribe(t, testClientTwoID)

			require.NoError(t, publishing.manager.Publish(t.Context(), publishEnvelope(t, "$queue/jobs", []byte("job"))))
			second.deliver(1)
			third.deliver(1)

			assert.Len(t, append(second.take(), third.take()...), 1)
			var audited uint64
			for _, node := range c.nodes {
				tail, err := node.manager.queueStore.Tail(t.Context(), "audit")
				require.NoError(t, err)
				audited += tail
			}
			assert.EqualValues(t, 1, audited, "the other queue takes the message once")
		})
	}
}

// A session that moves to the storing node settles what it received elsewhere.
func TestSettlementAfterTheClientMovedToTheStoringNode(t *testing.T) {
	c := newQueueTestCluster(t, time.Hour, node1, testNode2)
	storing, connected := c.nodes[node1], c.nodes[testNode2]
	storing.storeJobs(t, "job")
	connected.subscribe(t, testClientOneID)
	storing.deliver(1)
	received := connected.take()
	require.Len(t, received, 1)

	require.NoError(t, storing.manager.Ack(t.Context(), testQueueJobs, received[0].groupID, received[0].offset))

	assert.Zero(t, storing.group(t).PendingCount())
}

func TestMessagesOfADepartedRemoteConsumerGoToAnother(t *testing.T) {
	c := newQueueTestCluster(t, time.Hour, node1, testNode2, testNode3)
	storing, second, third := c.nodes[node1], c.nodes[testNode2], c.nodes[testNode3]
	storing.storeJobs(t, "job")
	second.subscribe(t, testClientOneID)
	storing.deliver(1)
	require.Len(t, second.take(), 1)

	require.NoError(t, second.manager.Unsubscribe(t.Context(), testQueueJobs, "", testClientOneID, testGroupWorkers))
	third.subscribe(t, testClientTwoID)
	storing.deliver(1)

	assert.Len(t, third.take(), 1)
	assert.Equal(t, []string{testClientTwoID}, storing.group(t).ConsumerIDs())
}

// Directory entries of this node never replace or remove a local consumer.
func TestRemoteConsumerSyncKeepsLocalConsumers(t *testing.T) {
	c := newQueueTestCluster(t, time.Hour, node1, testNode2)
	storing := c.nodes[node1]
	storing.storeJobs(t)
	storing.subscribe(t, testClientOneID)
	c.consumers = map[string]*cluster.QueueConsumerInfo{"stale": {
		QueueName: testQueueJobs, GroupID: testGroupWorkers, ConsumerID: testClientOneID, ClientID: testClientOneID, ProxyNodeID: testNode2,
	}}

	storing.deliver(1)
	known, ok := storing.group(t).GetConsumer(testClientOneID)
	require.True(t, ok)
	assert.Equal(t, node1, known.ProxyNodeID)

	c.consumers = nil
	storing.deliver(1)
	assert.Equal(t, 1, storing.group(t).ConsumerCount())
}

func TestSettlementWithoutAKnownOriginFails(t *testing.T) {
	t.Run("node left the cluster", func(t *testing.T) {
		c := newQueueTestCluster(t, time.Hour, node1)
		err := c.nodes[node1].manager.Ack(t.Context(), testQueueJobs, testGroupWorkers, originOffset("gone", 1))
		require.ErrorIs(t, err, errOriginNode)
	})
	t.Run("no cluster", func(t *testing.T) {
		m := &Manager{}
		require.ErrorIs(t, m.Ack(t.Context(), testQueueJobs, testGroupWorkers, originOffset("gone", 1)), errOriginNode)
	})
	t.Run("two nodes share the tag", func(t *testing.T) {
		// The two names have the same 16-bit tag.
		first, second := sameTagNodes(t)
		c := newQueueTestCluster(t, time.Hour, node1, first, second)
		err := c.nodes[node1].manager.Ack(t.Context(), testQueueJobs, testGroupWorkers, originOffset(first, 1))
		require.ErrorIs(t, err, errOriginNode)
	})
	t.Run("peer sends an unresolved offset", func(t *testing.T) {
		c := newQueueTestCluster(t, time.Hour, node1, testNode2)
		err := c.nodes[node1].manager.HandleQueueSettlement(t.Context(), &clusterv1.SettleQueueMessageRequest{
			QueueName: testQueueJobs, GroupId: testGroupWorkers, Offset: originOffset(testNode2, 1),
			Settlement: clusterv1.QueueSettlement_QUEUE_SETTLEMENT_ACK,
		})
		require.ErrorIs(t, err, ErrInvalidCommand)
	})
}

func sameTagNodes(t *testing.T) (string, string) {
	t.Helper()
	seen := make(map[uint16]string)
	for i := range 1 << 17 {
		name := "n" + string(rune('a'+i%26)) + string(rune('a'+i/26%26)) + string(rune('a'+i/676%26)) + string(rune('a'+i/17576))
		if other, ok := seen[nodeTag(name)]; ok {
			return other, name
		}
		seen[nodeTag(name)] = name
	}
	t.Fatal("no two names share a tag")
	return "", ""
}

// The nodes of a replicated queue share its groups and its offsets.
func TestReplicatedQueueKeepsSharedConsumersAndOffsets(t *testing.T) {
	remote := &mockRemoteRouter{}
	engine, store, groups := newTestEngine(t, nil, remote)
	config := types.DefaultQueueConfig(testQueueJobs, "$queue/jobs/#")
	config.Replication.Enabled = true
	require.NoError(t, store.CreateQueue(t.Context(), config))
	group := types.NewConsumerGroupState(testQueueJobs, testGroupWorkers, "")
	group.SetConsumer(testRemoteConsumerID, &types.ConsumerInfo{
		ID: testRemoteConsumerID, ClientID: testRemoteClientID, ProxyNodeID: testNode2,
	})
	require.NoError(t, groups.CreateConsumerGroup(t.Context(), group))
	_, err := store.Append(t.Context(), testQueueJobs, newQueueEnvelope("1", "$queue/jobs", []byte("job")))
	require.NoError(t, err)

	// The consumer is not in the directory yet.
	require.True(t, engine.DeliverQueue(t.Context(), testQueueJobs))

	require.Len(t, remote.routed, 1)
	assert.Zero(t, remote.routed[0].msg.BrokerMeta.Queue.Offset)
}
