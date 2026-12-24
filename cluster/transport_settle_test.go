// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"errors"
	"testing"

	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type settlingPeer struct {
	peerSink
	err      error
	received []*clusterv1.SettleQueueMessageRequest
}

func (p *settlingPeer) HandleQueueSettlement(_ context.Context, settlement *clusterv1.SettleQueueMessageRequest) error {
	p.received = append(p.received, settlement)
	return p.err
}

// transportTo returns a transport whose peer testNodeA is served by handler.
func transportTo(handler QueueHandler) *Transport {
	peer := &Transport{queueHandler: handler}
	return newTestTransport(testNodeA, &mockBrokerClient{settleQueueMessageFn: peer.SettleQueueMessage})
}

func TestSendSettleQueueMessage(t *testing.T) {
	peer := &settlingPeer{}
	settlement := &clusterv1.SettleQueueMessageRequest{
		QueueName: testOrders, GroupId: "g1", Offset: 7,
		Settlement: clusterv1.QueueSettlement_QUEUE_SETTLEMENT_REJECT, Reason: "invalid",
	}

	require.NoError(t, transportTo(peer).SendSettleQueueMessage(t.Context(), testNodeA, settlement))

	assert.Equal(t, []*clusterv1.SettleQueueMessageRequest{settlement}, peer.received)
}

// Clients cause refusals, for example by acking twice. They must not stop the
// traffic to a healthy node.
func TestRefusedSettlementIsNotRetriedAndKeepsTheCircuitClosed(t *testing.T) {
	peer := &settlingPeer{err: errors.New("message is not pending")}
	tr := transportTo(peer)

	for range failureThreshold * 2 {
		err := tr.SendSettleQueueMessage(t.Context(), testNodeA, &clusterv1.SettleQueueMessageRequest{QueueName: testOrders})
		require.ErrorContains(t, err, "message is not pending")
	}

	assert.Len(t, peer.received, failureThreshold*2, "one attempt each")
	assert.True(t, tr.breakers.get(testNodeA).allow())
}

func TestSettlementWithoutQueueHandlerFails(t *testing.T) {
	err := transportTo(nil).SendSettleQueueMessage(t.Context(), testNodeA, &clusterv1.SettleQueueMessageRequest{})
	require.ErrorContains(t, err, errNoQueueHandler)
}
