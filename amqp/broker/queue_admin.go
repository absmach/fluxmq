// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"errors"
	"math"
	"slices"

	"github.com/absmach/fluxmq/amqp/codec"
	corebroker "github.com/absmach/fluxmq/broker"
	qstorage "github.com/absmach/fluxmq/queue/storage"
)

// answerQueueDeclare confirms a declaration with the messages ready in the
// queue and its consumers.
func (ch *Channel) answerQueueDeclare(m *codec.QueueDeclare) error {
	if m.NoWait {
		return nil
	}
	ok := &codec.QueueDeclareOk{Queue: m.Queue}
	if qm, supported := ch.conn.broker.queueManager.(queueMaintainer); supported {
		usage, err := qm.QueueUsage(ch.conn.publishContext(), m.Queue)
		if err != nil {
			ch.conn.logger.Warn("failed to read queue usage", "queue", m.Queue, "error", err)
		}
		ok.MessageCount = messageCount(usage.Ready)
		ok.ConsumerCount = messageCount(uint64(usage.Consumers))
	}
	return ch.conn.writeMethod(ch.id, ok)
}

func (ch *Channel) handleQueuePurge(m *codec.QueuePurge) error {
	refuse := func(code uint16, text string) error {
		return ch.sendChannelClose(code, text, codec.ClassQueue, codec.MethodQueuePurge)
	}
	qm, supported := ch.conn.broker.queueManager.(queueMaintainer)
	if !supported {
		return refuse(codec.InternalError, "queue manager unavailable")
	}
	if !ch.mayReadQueue(m.Queue) {
		return refuse(codec.AccessRefused, "queue purge not authorized")
	}

	purged, err := qm.PurgeQueue(ch.conn.publishContext(), m.Queue)
	if err != nil {
		ch.conn.logger.Warn("queue purge failed", "queue", m.Queue, "error", err)
		return refuse(amqp091QueueError(err))
	}
	if m.NoWait {
		return nil
	}
	return ch.conn.writeMethod(ch.id, &codec.QueuePurgeOk{MessageCount: messageCount(purged)})
}

// handleQueueDelete deletes a queue with its messages, and ends its consumers.
// Deleting a queue that does not exist succeeds, as in RabbitMQ.
func (ch *Channel) handleQueueDelete(m *codec.QueueDelete) error {
	refuse := func(code uint16, text string) error {
		return ch.sendChannelClose(code, text, codec.ClassQueue, codec.MethodQueueDelete)
	}
	qm := ch.conn.broker.queueManager
	maintainer, supported := qm.(queueMaintainer)
	if !supported {
		return refuse(codec.InternalError, "queue manager unavailable")
	}
	if !ch.mayReadQueue(m.Queue) || !ch.mayWriteQueue(m.Queue) {
		return refuse(codec.AccessRefused, "queue deletion not authorized")
	}

	ctx := ch.conn.publishContext()
	usage, err := maintainer.QueueUsage(ctx, m.Queue)
	switch {
	case errors.Is(err, qstorage.ErrQueueNotFound):
	case err != nil:
		return refuse(amqp091QueueError(err))
	case m.IfUnused && usage.Consumers > 0:
		return refuse(codec.PreconditionFailed, "queue in use")
	case m.IfEmpty && usage.Ready > 0:
		return refuse(codec.PreconditionFailed, "queue not empty")
	}
	if err := qm.DeleteQueue(ctx, m.Queue); err != nil && !errors.Is(err, qstorage.ErrQueueNotFound) {
		ch.conn.logger.Warn("queue deletion failed", "queue", m.Queue, "error", err)
		return refuse(amqp091QueueError(err))
	}
	ch.forgetQueue(m.Queue)
	ch.conn.broker.cancelQueueConsumers(ctx, m.Queue)

	if m.NoWait {
		return nil
	}
	return ch.conn.writeMethod(ch.id, &codec.QueueDeleteOk{MessageCount: messageCount(usage.Ready)})
}

// forgetQueue removes what the channel knows of a deleted queue.
func (ch *Channel) forgetQueue(name string) {
	ch.exchangeMu.Lock()
	defer ch.exchangeMu.Unlock()
	delete(ch.queues, name)
	ch.bindings = slices.DeleteFunc(ch.bindings, func(b binding) bool { return b.queue == name })
}

// mayReadQueue reports whether the client may take messages from a queue.
//
// Local principals are authorized before a method is handled and never reach
// this check.
func (ch *Channel) mayReadQueue(name string) bool {
	clientID := PrefixedClientID(ch.conn.connID)
	address := ch.conn.broker.routeResolver.QueueTopic(name)
	req, ok := ch.conn.applyHook(ch.conn.publishContext(), corebroker.BlockingHookRequest{
		Hook:       corebroker.HookAuthOnSubscribe,
		ClientID:   clientID,
		ExternalID: ch.conn.externalID(),
		Topic:      address,
	})
	auth := ch.conn.connectionPolicy().externalAuth
	if ok && req.Topic == address &&
		(auth == nil || auth.CanSubscribeIdentity(ch.conn.publishContext(), ch.conn.authorizationIdentity(), address)) {
		return true
	}
	ch.conn.logger.Warn("queue read denied", "client_id", clientID, "queue", name)
	return false
}

// messageCount fits a count into the 32 bits that the protocol has for it.
func messageCount(n uint64) uint32 {
	return uint32(min(n, math.MaxUint32))
}
