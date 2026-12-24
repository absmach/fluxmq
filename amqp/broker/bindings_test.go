// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"

	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueueGetsOneCopyOfAMessage(t *testing.T) {
	const queueName, exchangeName, key = "readings", "plant", "line.1"
	cases := []struct {
		name     string
		bindings []string // binding keys on a topic exchange
		exchange string
		key      string
		want     uint64
	}{
		{name: "declared twice", key: queueName, want: 1},
		{name: "bound twice", bindings: []string{key, key}, exchange: exchangeName, key: key, want: 1},
		{name: "two bindings match", bindings: []string{key, "#"}, exchange: exchangeName, key: key, want: 1},
		{name: "one word wildcard", bindings: []string{"line.*"}, exchange: exchangeName, key: key, want: 1},
		{name: "any words wildcard", bindings: []string{"#.1"}, exchange: exchangeName, key: key, want: 1},
		{name: "mqtt wildcard", bindings: []string{"line/+"}, exchange: exchangeName, key: "line/1", want: 1},
		{name: "unbound", bindings: []string{"line.2"}, exchange: exchangeName, key: key, want: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLiveBroker(t)
			ch := b.channel(t, "client")
			require.NoError(t, ch.Confirm(false))
			for range 2 {
				_, err := ch.QueueDeclare(queueName, true, false, false, false, nil)
				require.NoError(t, err)
			}
			require.NoError(t, ch.ExchangeDeclare(exchangeName, "topic", true, false, false, false, nil))
			for _, bindingKey := range tc.bindings {
				require.NoError(t, ch.QueueBind(queueName, bindingKey, exchangeName, false, nil))
			}

			require.True(t, livePublish(t, ch, tc.exchange, tc.key, amqp091.Publishing{Body: []byte("x")}))

			stored, err := b.store.Count(context.Background(), queueName)
			require.NoError(t, err)
			assert.Equal(t, tc.want, stored)
		})
	}
}

func TestUnbindRemovesTheBinding(t *testing.T) {
	b := newLiveBroker(t)
	ch := b.channel(t, "client")
	require.NoError(t, ch.Confirm(false))
	_, err := ch.QueueDeclare("q", true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.ExchangeDeclare("ex", "direct", true, false, false, false, nil))
	require.NoError(t, ch.QueueBind("q", "kept", "ex", false, nil))
	require.NoError(t, ch.QueueBind("q", "dropped", "ex", false, nil))
	require.NoError(t, ch.QueueBind("q", "dropped", "ex", false, nil))
	require.NoError(t, ch.QueueUnbind("q", "dropped", "ex", nil))

	require.True(t, livePublish(t, ch, "ex", "dropped", amqp091.Publishing{Body: []byte("x")}))
	require.True(t, livePublish(t, ch, "ex", "kept", amqp091.Publishing{Body: []byte("x")}))

	stored, err := b.store.Count(context.Background(), "q")
	require.NoError(t, err)
	assert.EqualValues(t, 1, stored)
}
