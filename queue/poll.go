// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"context"
	"fmt"

	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/queue/types"
)

// PolledMessage is one message that a consumer asked for.
type PolledMessage struct {
	Message     *message.Envelope // released by the caller
	Redelivered bool
	Remaining   uint64 // messages that the group has yet to receive
}

// Poll claims the next message of a classic queue for a consumer that asks for
// messages instead of having them delivered. The consumer joins the group, so
// that what it claims stays its own until it settles, and has to leave with
// StopPolling. It returns consumer.ErrNoMessages if there is none.
func (m *Manager) Poll(ctx context.Context, queueName, groupID, consumerID string) (PolledMessage, error) {
	config, err := m.queueStore.GetQueue(ctx, queueName)
	if err != nil {
		return PolledMessage{}, err
	}
	if config.Type == types.QueueTypeStream {
		return PolledMessage{}, fmt.Errorf("%w: queue %q cannot be polled", ErrQueueIsStream, queueName)
	}
	if err := m.joinAsPoller(ctx, queueName, groupID, consumerID); err != nil {
		return PolledMessage{}, err
	}

	outcome, err := m.stateMachine.Consume(ctx, ConsumeCommand{
		QueueName:  queueName,
		GroupID:    groupID,
		ConsumerID: consumerID,
		Limit:      1,
	})
	if err != nil {
		releaseEnvelopes(outcome.Messages)
		return PolledMessage{}, err
	}
	claimed := outcome.Messages[0]
	defer message.Release(claimed)

	polled := PolledMessage{Message: createDeliveryMessage(claimed, groupID, queueName)}
	if group, err := m.groupStore.GetConsumerGroup(ctx, queueName, groupID); err == nil {
		entry, _ := group.FindPending(claimed.BrokerMeta.Queue.Offset)
		polled.Redelivered = entry.DeliveryCount > 1
		if ready, _, err := m.readyMessages(ctx, queueName, []*types.ConsumerGroup{group}); err == nil {
			polled.Remaining = ready
		}
	}
	return polled, nil
}

func (m *Manager) joinAsPoller(ctx context.Context, queueName, groupID, consumerID string) error {
	group, err := m.consumerManager.GetOrCreateGroup(ctx, queueName, groupID, "", types.GroupModeQueue, true)
	if err != nil {
		return err
	}
	if _, joined := group.GetConsumer(consumerID); joined {
		return m.consumerManager.UpdateHeartbeat(ctx, queueName, groupID, consumerID)
	}
	// Without a client ID there is nothing to deliver to.
	if err := m.consumerManager.RegisterConsumer(ctx, queueName, groupID, consumerID, "", ""); err != nil {
		return err
	}
	m.clearEphemeralDisconnect(ctx, queueName)
	return nil
}

// StopPolling takes a polling consumer out of its group. Messages that it has
// not settled go to other consumers.
func (m *Manager) StopPolling(ctx context.Context, queueName, groupID, consumerID string) error {
	if err := m.consumerManager.UnregisterConsumer(ctx, queueName, groupID, consumerID); err != nil {
		return err
	}
	m.checkEphemeralDisconnect(ctx, queueName)
	m.delivery.Schedule(queueName)
	return nil
}
