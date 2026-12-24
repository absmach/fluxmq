// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"testing"
	"time"

	"github.com/absmach/fluxmq/amqp/codec"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBasicRecoverRedeliversUnsettledMessages(t *testing.T) {
	b := newLiveBroker(t)
	ch := b.liveQueueWith(t, "a", "b", "c")
	deliveries, err := ch.Consume(liveQueue, "", false, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, (<-deliveries).Ack(false))
	require.Equal(t, "b", string((<-deliveries).Body))
	require.Equal(t, "c", string((<-deliveries).Body))

	require.NoError(t, ch.Recover(true))

	assert.Equal(t, "b", receive(t, deliveries))
	assert.Equal(t, "c", receive(t, deliveries))
	assert.Equal(t, 2, b.pending(t, liveQueue))
}

func TestBasicRecoverWithoutRequeueIsRefused(t *testing.T) {
	b := newLiveBroker(t)
	requireChannelError(t, codec.NotImplemented, b.channel(t, "user").Recover(false))
}

// What a channel or a consumer still holds when it ends goes to the other
// consumers of the connection. It used to stay with the connection, which was
// still in the group, and was not delivered until the connection closed.
func TestEndedConsumerReturnsWhatItHolds(t *testing.T) {
	cases := []struct {
		name     string
		prefetch int
		end      func(*amqp091.Channel) error
		want     []string
	}{
		{name: "channel closed", end: (*amqp091.Channel).Close, want: []string{"a", "b", "c"}},
		{name: "channel closed with messages over the prefetch limit", prefetch: 1, end: (*amqp091.Channel).Close, want: []string{"a", "b", "c"}},
		{
			// The client can still settle what it received.
			name: "consumer cancelled", prefetch: 1, want: []string{"b", "c"},
			end: func(ch *amqp091.Channel) error { return ch.Cancel("first", false) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLiveBroker(t)
			conn := b.connect(t, "worker")
			first, err := conn.Channel()
			require.NoError(t, err)
			require.NoError(t, first.Qos(tc.prefetch, 0, false))
			_, err = first.QueueDeclare(liveQueue, true, false, false, false, nil)
			require.NoError(t, err)
			held, err := first.Consume(liveQueue, "first", false, false, false, false, nil)
			require.NoError(t, err)
			b.liveQueueWith(t, "a", "b", "c")
			require.Equal(t, "a", receive(t, held))
			require.Eventually(t, func() bool { return b.pending(t, liveQueue) == 3 }, liveTimeout, 5*time.Millisecond)

			second, err := conn.Channel()
			require.NoError(t, err)
			deliveries := liveConsume(t, second, liveQueue, "", false)
			require.NoError(t, tc.end(first))

			got := make([]string, 0, len(tc.want))
			for range tc.want {
				got = append(got, receive(t, deliveries))
			}
			assert.ElementsMatch(t, tc.want, got)
		})
	}
}
