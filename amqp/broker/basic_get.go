// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"strconv"

	"github.com/absmach/fluxmq/amqp/codec"
	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/message"
	queuepkg "github.com/absmach/fluxmq/queue"
	queueconsumer "github.com/absmach/fluxmq/queue/consumer"
	qstorage "github.com/absmach/fluxmq/queue/storage"
)

// queuePoller hands out the messages of a queue one at a time.
type queuePoller interface {
	Poll(ctx context.Context, queueName, groupID, consumerID string) (queuepkg.PolledMessage, error)
	StopPolling(ctx context.Context, queueName, groupID, consumerID string) error
}

// handleBasicGet sends the next message of a queue. It shares the messages of
// the queue with the consumers that name the queue and no group.
func (ch *Channel) handleBasicGet(m *codec.BasicGet) error {
	refuse := func(code uint16, text string) error {
		return ch.sendChannelClose(code, text, codec.ClassBasic, codec.MethodBasicGet)
	}
	poller, supported := ch.conn.broker.queueManager.(queuePoller)
	if !supported {
		return refuse(codec.InternalError, "queue manager unavailable")
	}
	name := m.Queue
	if route := ch.conn.broker.routeResolver.Resolve(name); route.Kind == corebroker.RouteQueue {
		if route.Pattern != "" {
			return refuse(codec.NotImplemented, "basic.get with a routing key filter is not supported")
		}
		name = route.QueueName
	}
	if !ch.mayReadQueue(name) {
		return refuse(codec.AccessRefused, "basic.get not authorized")
	}

	polled, err := poller.Poll(ch.conn.publishContext(), name, name, ch.pollerID())
	switch {
	case err == nil:
	case errors.Is(err, queueconsumer.ErrNoMessages), errors.Is(err, qstorage.ErrQueueNotFound) && ch.queueElsewhere(name):
		ch.polls(name)
		return ch.conn.writeMethod(ch.id, &codec.BasicGetEmpty{})
	case errors.Is(err, queuepkg.ErrQueueIsStream):
		return refuse(codec.NotImplemented, "basic.get is not supported on a stream")
	default:
		ch.conn.logger.Warn("basic.get failed", "queue", name, "error", err)
		return refuse(amqp091QueueError(err))
	}
	ch.polls(name)
	return ch.sendPolled(name, polled, m.NoAck)
}

func (ch *Channel) sendPolled(queueName string, polled queuepkg.PolledMessage, noAck bool) error {
	defer message.Release(polled.Message)
	projection := message.PublicProjection
	if ch.conn.connectionPolicy().carriesReservedProperties() {
		projection = message.TrustedServiceProjection
	}
	props := message.ProjectProperties(polled.Message, projection)

	delivery := ch.newDelivery(queueName, polled.Message.Topic, props)
	exchange, routingKey := deliveryAddress(queueName, polled.Message.Topic)
	err := ch.writeDelivery(delivery, &codec.BasicGetOk{
		DeliveryTag:  delivery.deliveryTag,
		Redelivered:  polled.Redelivered,
		Exchange:     exchange,
		RoutingKey:   routingKey,
		MessageCount: messageCount(polled.Remaining),
	}, polled.Message.PayloadBytes(), props, noAck)
	if err != nil {
		return err
	}
	if noAck {
		ch.ackDelivery(delivery)
	}
	return nil
}

// queueElsewhere reports whether only other nodes have a queue. Its messages
// are there, so there is nothing to get here.
func (ch *Channel) queueElsewhere(name string) bool {
	_, known := ch.queueNamed(name)
	return known
}

// pollerID names the channel as a consumer. It differs from the ID that the
// connection's consumers share, so that nothing is pushed to it.
func (ch *Channel) pollerID() string {
	return PrefixedClientID(ch.conn.connID) + "/get/" + strconv.Itoa(int(ch.id))
}

func (ch *Channel) polls(queueName string) {
	if ch.polled == nil {
		ch.polled = make(map[string]struct{})
	}
	ch.polled[queueName] = struct{}{}
}

// stopPolling gives back every polled message that the client has not settled.
func (ch *Channel) stopPolling(ctx context.Context) {
	poller, supported := ch.conn.broker.queueManager.(queuePoller)
	if !supported {
		return
	}
	for name := range ch.polled {
		if err := poller.StopPolling(ctx, name, name, ch.pollerID()); err != nil {
			ch.conn.logger.Warn("failed to stop polling a queue", "queue", name, "error", err)
		}
	}
	ch.polled = nil
}
