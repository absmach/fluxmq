// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"testing"
	"time"

	"github.com/absmach/fluxmq/amqp/codec"
	corebroker "github.com/absmach/fluxmq/broker"
	qtypes "github.com/absmach/fluxmq/queue/types"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// get polls the live queue and requires a message.
func get(t *testing.T, ch *amqp091.Channel, autoAck bool) amqp091.Delivery {
	t.Helper()
	delivery, ok, err := ch.Get(liveQueue, autoAck)
	require.NoError(t, err)
	require.True(t, ok, "the queue is empty")
	return delivery
}

func requireNothingToGet(t *testing.T, ch *amqp091.Channel, queue string) {
	t.Helper()
	_, ok, err := ch.Get(queue, false)
	require.NoError(t, err)
	require.False(t, ok, "got a message")
}

func TestBasicGet(t *testing.T) {
	b := newLiveBroker(t)
	ch := b.liveQueueWith(t)
	requireNothingToGet(t, ch, liveQueue)
	require.True(t, livePublish(t, ch, "", liveQueue, amqp091.Publishing{Body: []byte("a"), ContentType: "text/plain"}))
	require.True(t, livePublish(t, ch, "", liveQueue, amqp091.Publishing{}))

	first := get(t, ch, false)
	assert.Equal(t, "a", string(first.Body))
	assert.Equal(t, "text/plain", first.ContentType)
	assert.EqualValues(t, 1, first.MessageCount)
	assert.False(t, first.Redelivered)
	require.NoError(t, first.Ack(false))

	empty := get(t, ch, false)
	assert.Empty(t, empty.Body)
	assert.Zero(t, empty.MessageCount)
	requireNothingToGet(t, ch, liveQueue)

	require.NoError(t, empty.Nack(false, true))
	again := get(t, ch, false)
	assert.True(t, again.Redelivered)
	require.NoError(t, again.Ack(false))
	assert.Eventually(t, func() bool { return b.pending(t, liveQueue) == 0 }, liveTimeout, 5*time.Millisecond)
	requireNothingToGet(t, ch, liveQueueAddress)
}

func TestBasicGetAutoAck(t *testing.T) {
	b := newLiveBroker(t)
	ch := b.liveQueueWith(t, "a", "b")

	assert.Equal(t, "a", string(get(t, ch, true).Body))
	assert.Equal(t, "b", string(get(t, ch, true).Body))

	assert.Eventually(t, func() bool { return b.pending(t, liveQueue) == 0 }, liveTimeout, 5*time.Millisecond)
}

// A fetched message belongs to the channel that fetched it for as long as that
// channel is open, also when there are consumers that would take it.
func TestFetchedMessageStaysWithItsChannel(t *testing.T) {
	b := newLiveBroker(t)
	conn := b.connect(t, "poller")
	poller, err := conn.Channel()
	require.NoError(t, err)
	ch := b.liveQueueWith(t, "held", "other")
	require.Equal(t, "held", string(get(t, poller, false).Body))

	deliveries := liveConsume(t, ch, liveQueue, "", false)
	require.Equal(t, "other", receive(t, deliveries))
	require.True(t, livePublish(t, ch, "", liveQueue, amqp091.Publishing{Body: []byte("next")}))
	require.Equal(t, "next", receive(t, deliveries), "the held message is not handed out")

	require.NoError(t, poller.Close())
	assert.Equal(t, "held", receive(t, deliveries))
}

// Polling does not subscribe: messages stay in the queue until asked for, and
// the client does not count as a consumer.
func TestPollingClientIsNotAConsumer(t *testing.T) {
	b := newLiveBroker(t)
	ch := b.liveQueueWith(t)
	requireNothingToGet(t, ch, liveQueue)
	audit := liveConsume(t, b.channel(t, "audit"), liveQueueAddress, "audit", true)
	for _, body := range []string{"a", "b"} {
		require.True(t, livePublish(t, ch, "", liveQueue, amqp091.Publishing{Body: []byte(body)}))
		// The other group has it, so the queue has been through a delivery.
		require.Equal(t, body, receive(t, audit))
	}

	q, err := ch.QueueDeclarePassive(liveQueue, true, false, false, false, nil)

	require.NoError(t, err)
	assert.Equal(t, amqp091.Queue{Name: liveQueue, Messages: 2, Consumers: 1}, q)
	assert.Zero(t, b.pending(t, liveQueue))
}

func TestBasicGetRefusals(t *testing.T) {
	cases := []struct {
		name  string
		acl   *queueACL
		kind  qtypes.QueueType
		queue string
		code  int
	}{
		{name: "missing queue", queue: "no-such-queue", code: codec.NotFound},
		{name: "stream", kind: qtypes.QueueTypeStream, queue: liveQueue, code: codec.NotImplemented},
		{name: "routing key filter", queue: liveQueueAddress + "/eu", code: codec.NotImplemented},
		{name: "no permission to subscribe", acl: &queueACL{publish: true}, queue: liveQueue, code: codec.AccessRefused},
		{name: "no permission to subscribe to the address", acl: &queueACL{publish: true}, queue: liveQueueAddress, code: codec.AccessRefused},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLiveBroker(t)
			if tc.acl != nil {
				b.SetAuthEngine(corebroker.NewAuthEngine(tc.acl, tc.acl))
			}
			ch := b.channel(t, "user")
			declareLive(string(tc.kind))(t, b, ch)
			_, _, err := ch.Get(tc.queue, false)
			requireChannelError(t, tc.code, err)
		})
	}
}
