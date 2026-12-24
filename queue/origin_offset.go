// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
)

// Each node numbers the messages of an unreplicated queue in its own log, so an
// offset alone does not say which node a message is on. A message delivered to
// a consumer on another node therefore carries an origin offset:
//
//	bit 62      set, which no log offset reaches
//	bits 46-61  tag of the node that stores the message
//	bits 0-45   offset in the log of that node
//
// Clients return the offset they were given, so any node can send a settlement
// to the right place without having seen the delivery. The top bit stays clear
// because clients may read the offset as a signed integer.
//
// Nodes of different versions exchange these values: do not change the layout
// or the tag function.
const (
	originLocalBits = 46
	originFlag      = uint64(1) << 62

	// remoteSettlementTimeout bounds how long an unreachable node can hold up
	// the connection of the client that settles. The message is delivered again
	// if the settlement is lost.
	remoteSettlementTimeout = 2 * time.Second
)

var errOriginNode = errors.New("cannot tell which node stores the message")

func nodeTag(nodeID string) uint16 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(nodeID))
	sum := h.Sum32()
	return uint16(sum>>16) ^ uint16(sum)
}

// originOffset names a message in the log of nodeID. An offset too large to be
// tagged is returned as it is.
func originOffset(nodeID string, offset uint64) uint64 {
	if offset >= 1<<originLocalBits {
		return offset
	}
	return originFlag | uint64(nodeTag(nodeID))<<originLocalBits | offset
}

// splitOriginOffset is the inverse of originOffset. ok is false for a plain
// offset in the log of this node.
func splitOriginOffset(origin uint64) (tag uint16, offset uint64, ok bool) {
	if origin&originFlag == 0 {
		return 0, origin, false
	}
	return uint16(origin >> originLocalBits), origin & (1<<originLocalBits - 1), true
}

// settleAtOrigin sends a settlement to the node that stores the message. done is
// false if that is this node, which then settles the offset it returns.
func (m *Manager) settleAtOrigin(
	ctx context.Context, settlement clusterv1.QueueSettlement, queueName, groupID string, origin uint64, reason string,
) (offset uint64, done bool, err error) {
	tag, offset, ok := splitOriginOffset(origin)
	if !ok || (m.localNodeID != "" && tag == nodeTag(m.localNodeID)) {
		return offset, false, nil
	}
	nodeID, err := m.nodeWithTag(tag)
	if err != nil {
		return offset, true, err
	}

	ctx, cancel := context.WithTimeout(ctx, remoteSettlementTimeout)
	defer cancel()
	return offset, true, m.cluster.SettleQueueMessage(ctx, nodeID, &clusterv1.SettleQueueMessageRequest{
		QueueName:  queueName,
		GroupId:    groupID,
		Offset:     offset,
		Settlement: settlement,
		Reason:     reason,
	})
}

// nodeWithTag refuses to guess between nodes that share a tag: the same offset
// is a different message on each of them.
func (m *Manager) nodeWithTag(tag uint16) (string, error) {
	if m.cluster == nil {
		return "", errOriginNode
	}
	found := ""
	for _, node := range m.cluster.Nodes() {
		if nodeTag(node.ID) != tag {
			continue
		}
		if found != "" {
			return "", fmt.Errorf("%w: nodes %q and %q have the same tag, rename one", errOriginNode, found, node.ID)
		}
		found = node.ID
	}
	if found == "" {
		return "", fmt.Errorf("%w: it is not in the cluster", errOriginNode)
	}
	return found, nil
}

// HandleQueueSettlement implements cluster.QueueHandler.
func (m *Manager) HandleQueueSettlement(ctx context.Context, settlement *clusterv1.SettleQueueMessageRequest) error {
	if _, _, tagged := splitOriginOffset(settlement.Offset); tagged {
		return fmt.Errorf("%w: a forwarded settlement names a log offset", ErrInvalidCommand)
	}
	switch settlement.Settlement {
	case clusterv1.QueueSettlement_QUEUE_SETTLEMENT_ACK:
		return m.Ack(ctx, settlement.QueueName, settlement.GroupId, settlement.Offset)
	case clusterv1.QueueSettlement_QUEUE_SETTLEMENT_NACK:
		return m.Nack(ctx, settlement.QueueName, settlement.GroupId, settlement.Offset)
	case clusterv1.QueueSettlement_QUEUE_SETTLEMENT_REJECT:
		return m.Reject(ctx, settlement.QueueName, settlement.GroupId, settlement.Offset, settlement.Reason)
	default:
		return fmt.Errorf("%w: unknown settlement %d", ErrInvalidCommand, settlement.Settlement)
	}
}
