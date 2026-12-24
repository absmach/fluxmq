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
)

// liveConsume starts a consumer in group, or in the default group if empty.
func liveConsume(t *testing.T, ch *amqp091.Channel, queue, group string, autoAck bool) <-chan amqp091.Delivery {
	t.Helper()
	var args amqp091.Table
	if group != "" {
		args = amqp091.Table{"x-consumer-group": group}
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
