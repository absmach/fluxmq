// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"testing"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	liveQueue        = "jobs"
	liveQueueAddress = "$queue/" + liveQueue
	liveGroup        = "workers"

	consumerGroupArgument = "x-consumer-group"
)

// liveConsume starts a consumer in group, or in the default group if empty.
func liveConsume(t *testing.T, ch *amqp091.Channel, queue, group string, autoAck bool) <-chan amqp091.Delivery {
	t.Helper()
	var args amqp091.Table
	if group != "" {
		args = amqp091.Table{consumerGroupArgument: group}
	}
	deliveries, err := ch.Consume(queue, "", autoAck, false, false, false, args)
	require.NoError(t, err)
	return deliveries
}

// receive returns the body of the next delivery.
func receive(t *testing.T, deliveries <-chan amqp091.Delivery) string {
	t.Helper()
	select {
	case delivery, ok := <-deliveries:
		require.True(t, ok, "consumer closed")
		return string(delivery.Body)
	case <-time.After(liveTimeout):
		require.Fail(t, "no delivery")
		return ""
	}
}

// pending returns how many messages of the live queue a group has not settled.
func (l *liveBroker) pending(t *testing.T, group string) int {
	t.Helper()
	state, err := l.store.GetConsumerGroup(t.Context(), liveQueue, group)
	require.NoError(t, err)
	return state.PendingCount()
}

// settled returns the offset up to which a group has settled the live queue.
func (l *liveBroker) settled(t *testing.T, group string) uint64 {
	t.Helper()
	state, err := l.store.GetConsumerGroup(t.Context(), liveQueue, group)
	require.NoError(t, err)
	return state.CursorView().Committed
}

func TestAutoAckSettlesQueueDeliveries(t *testing.T) {
	cases := []struct {
		name    string
		autoAck bool
		pending int
	}{
		{name: "auto ack", autoAck: true, pending: 0},
		{name: "manual ack", autoAck: false, pending: 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLiveBroker(t)
			deliveries := liveConsume(t, b.channel(t, "consumer"), liveQueueAddress, liveGroup, tc.autoAck)
			publisher := b.channel(t, "publisher")
			require.NoError(t, publisher.Confirm(false))

			for _, body := range []string{"a", "b", "c"} {
				require.True(t, livePublish(t, publisher, "", liveQueueAddress, amqp091.Publishing{Body: []byte(body)}))
				assert.Equal(t, body, receive(t, deliveries))
			}

			// The settlement follows the write that the client has just read.
			assert.Eventually(t, func() bool { return b.pending(t, liveGroup) == tc.pending }, liveTimeout, 5*time.Millisecond)
		})
	}
}

// Consumers in one group share a queue's messages also when they are on the same
// connection, and a consumer gets the messages of its own group only.
func TestConsumersOnOneConnection(t *testing.T) {
	const messages = 10
	cases := []struct {
		name        string
		groups      []string
		newChannels bool
		want        int
	}{
		{name: "one group on one channel", groups: []string{liveGroup, liveGroup}, want: messages},
		{name: "one group on two channels", groups: []string{liveGroup, liveGroup}, newChannels: true, want: messages},
		{name: "two groups on one channel", groups: []string{liveGroup, "audit"}, want: 2 * messages},
		{name: "two groups on two channels", groups: []string{liveGroup, "audit"}, newChannels: true, want: 2 * messages},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLiveBroker(t)
			conn := b.connect(t, "consumer")
			ch, err := conn.Channel()
			require.NoError(t, err)

			received := make(chan string, 4*messages)
			for i, group := range tc.groups {
				if tc.newChannels && i > 0 {
					ch, err = conn.Channel()
					require.NoError(t, err)
				}
				deliveries := liveConsume(t, ch, liveQueueAddress, group, false)
				go func() {
					for delivery := range deliveries {
						received <- string(delivery.Body)
						_ = delivery.Ack(false)
					}
				}()
			}
			publisher := b.channel(t, "publisher")
			require.NoError(t, publisher.Confirm(false))
			for i := range messages {
				require.True(t, livePublish(t, publisher, "", liveQueueAddress, amqp091.Publishing{Body: []byte{byte(i)}}))
			}

			for _, group := range tc.groups {
				require.Eventually(t, func() bool { return b.settled(t, group) == messages }, liveTimeout, 5*time.Millisecond)
			}
			assert.Len(t, received, tc.want)
		})
	}
}

// A busy worker must not collect messages that an idle one could handle.
func TestIdleConsumerGetsTheNextMessage(t *testing.T) {
	b := newLiveBroker(t)
	conn := b.connect(t, "consumer")
	workers := make([]<-chan amqp091.Delivery, 3)
	for i := range workers {
		ch, err := conn.Channel()
		require.NoError(t, err)
		require.NoError(t, ch.Qos(1, 0, false))
		workers[i] = liveConsume(t, ch, liveQueueAddress, liveGroup, false)
	}
	publisher := b.channel(t, "publisher")
	require.NoError(t, publisher.Confirm(false))
	for range workers {
		require.True(t, livePublish(t, publisher, "", liveQueueAddress, amqp091.Publishing{Body: []byte("x")}))
	}

	for _, deliveries := range workers {
		assert.Equal(t, "x", receive(t, deliveries))
	}
}
