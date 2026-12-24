// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"cmp"
	"maps"
	"slices"

	"github.com/absmach/fluxmq/amqp/codec"
	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/message"
)

func (ch *Channel) handleBasicRecover(m *codec.BasicRecover) error {
	if err := ch.recoverUnacked(m.Requeue, codec.MethodBasicRecover); err != nil || !m.Requeue {
		return err
	}
	return ch.conn.writeMethod(ch.id, &codec.BasicRecoverOk{})
}

// recoverUnacked returns every message that the client has not settled to its
// queue. Redelivery to the same consumer alone, without requeue, is not
// supported, as in RabbitMQ.
func (ch *Channel) recoverUnacked(requeue bool, methodID uint16) error {
	if !requeue {
		return ch.sendChannelClose(codec.NotImplemented,
			"basic.recover without requeue is not supported", codec.ClassBasic, methodID)
	}
	for _, delivery := range ch.takeUnacked() {
		ch.nackDelivery(delivery)
	}
	ch.drainPending()
	return nil
}

// takeUnacked removes and returns the unsettled deliveries, oldest first.
func (ch *Channel) takeUnacked() []*unackedDelivery {
	ch.unackedMu.Lock()
	defer ch.unackedMu.Unlock()
	taken := slices.SortedFunc(maps.Values(ch.unacked), func(a, b *unackedDelivery) int {
		return cmp.Compare(a.deliveryTag, b.deliveryTag)
	})
	clear(ch.unacked)
	return taken
}

// takeBuffered removes and returns the deliveries that wait for prefetch or
// flow control and that belong to a consumer, or to any if the tag is empty.
func (ch *Channel) takeBuffered(consumerTag string) []*unackedDelivery {
	ch.pendingMu.Lock()
	defer ch.pendingMu.Unlock()
	var taken []*unackedDelivery
	ch.pendingDeliveries = slices.DeleteFunc(ch.pendingDeliveries, func(pd pendingDelivery) bool {
		if consumerTag != "" && pd.consumerTag != consumerTag {
			return false
		}
		offset, queued := message.QueueOffsetFromProperties(pd.props)
		taken = append(taken, &unackedDelivery{
			queueName: pd.queueName,
			groupID:   pd.props[message.PropertyGroupID],
			offset:    offset,
			queued:    queued,
		})
		return true
	})
	return taken
}

// returnHeld gives messages back that the channel can no longer deliver or
// settle. The queue does this on its own once the connection has no consumer
// left in the group, so only the others are returned here.
func (ch *Channel) returnHeld(deliveries []*unackedDelivery) {
	if ch.conn.closed.Load() {
		return
	}
	for _, delivery := range deliveries {
		if ch.conn.consumesInGroup(delivery.queueName, delivery.groupID) {
			ch.nackDelivery(delivery)
		}
	}
}

// consumesInGroup reports whether a consumer of the connection is in a group.
func (c *Connection) consumesInGroup(queueName, groupID string) bool {
	c.queueRegistrationsMu.Lock()
	defer c.queueRegistrationsMu.Unlock()
	for registration := range c.queueRegistrations {
		if registration.queueName == queueName &&
			corebroker.EffectiveConsumerGroupID(registration.groupID, registration.pattern) == groupID {
			return true
		}
	}
	return false
}
