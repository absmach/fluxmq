// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"
	"time"

	corebroker "github.com/absmach/fluxmq/broker"
	qtypes "github.com/absmach/fluxmq/queue/types"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// subscribeACL authenticates everyone, permits every publish, and permits
// subscribing to the listed filters only.
type subscribeACL map[string]bool

func (subscribeACL) Authenticate(_ context.Context, _, username, _ string) (*corebroker.AuthnResult, error) {
	return &corebroker.AuthnResult{Authenticated: true, ID: username}, nil
}

func (subscribeACL) CanPublish(context.Context, string, string) bool { return true }

func (acl subscribeACL) CanSubscribe(_ context.Context, _, filter string) bool { return acl[filter] }

func TestPlainQueueNameReachesTheQueue(t *testing.T) {
	cases := []struct {
		name              string
		publisherDeclares bool
		publishTo         string
		consumeFrom       string
	}{
		{name: "both by name, both declare", publisherDeclares: true, publishTo: liveQueue, consumeFrom: liveQueue},
		{name: "both by name, consumer declares", publishTo: liveQueue, consumeFrom: liveQueue},
		{name: "publish by name, consume by address", publishTo: liveQueue, consumeFrom: liveQueueAddress},
		{name: "publish by address, consume by name", publishTo: liveQueueAddress, consumeFrom: liveQueue},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLiveBroker(t)
			consumer, publisher := b.channel(t, "consumer"), b.channel(t, "publisher")
			_, err := consumer.QueueDeclare(liveQueue, true, false, false, false, nil)
			require.NoError(t, err)
			if tc.publisherDeclares {
				_, err = publisher.QueueDeclare(liveQueue, true, false, false, false, nil)
				require.NoError(t, err)
			}
			require.NoError(t, publisher.Confirm(false))

			// The queue keeps what is published before there is a consumer.
			require.True(t, livePublish(t, publisher, "", tc.publishTo, amqp091.Publishing{Body: []byte("before")}))
			deliveries := liveConsume(t, consumer, tc.consumeFrom, "", false)
			assert.Equal(t, "before", receive(t, deliveries))
			require.True(t, livePublish(t, publisher, "", tc.publishTo, amqp091.Publishing{Body: []byte("after")}))
			assert.Equal(t, "after", receive(t, deliveries))
		})
	}
}

func TestConsumersByNameShareTheQueue(t *testing.T) {
	const messages = 10
	b := newLiveBroker(t)
	first, second := b.connect(t, "worker"), b.connect(t, "worker")
	publisher := b.channel(t, "publisher")
	_, err := publisher.QueueDeclare(liveQueue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, publisher.Confirm(false))

	received := make(chan string, 4*messages)
	for _, conn := range []*amqp091.Connection{first, second} {
		ch, err := conn.Channel()
		require.NoError(t, err)
		deliveries := liveConsume(t, ch, liveQueue, "", false)
		go func() {
			for delivery := range deliveries {
				received <- string(delivery.Body)
				_ = delivery.Ack(false)
			}
		}()
	}
	for range messages {
		require.True(t, livePublish(t, publisher, "", liveQueue, amqp091.Publishing{Body: []byte("work")}))
	}
	require.Eventually(t, func() bool { return b.settled(t, liveQueue) == messages }, liveTimeout, 5*time.Millisecond)
	require.Len(t, received, messages)

	// Settled messages stay settled for whoever connects next.
	require.NoError(t, first.Close())
	require.NoError(t, second.Close())
	require.True(t, livePublish(t, publisher, "", liveQueue, amqp091.Publishing{Body: []byte("new")}))
	assert.Equal(t, "new", receive(t, liveConsume(t, b.channel(t, "worker"), liveQueue, "", false)))
}

// The name must not open a queue to a client that may only use the topic of
// that name.
func TestConsumeByNameRequiresPermissionOnTheQueue(t *testing.T) {
	cases := []struct {
		name    string
		acl     subscribeACL
		allowed bool
	}{
		{name: "permitted by address", acl: subscribeACL{liveQueueAddress: true}, allowed: true},
		{name: "permitted by name only", acl: subscribeACL{liveQueue: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLiveBroker(t)
			b.SetAuthEngine(corebroker.NewAuthEngine(tc.acl, tc.acl))
			ch := b.channel(t, "user")
			_, err := ch.QueueDeclare(liveQueue, true, false, false, false, nil)
			require.NoError(t, err)

			_, err = ch.Consume(liveQueue, "", false, false, false, false, nil)
			if tc.allowed {
				require.NoError(t, err)
				return
			}
			requireAccessRefused(t, err)
		})
	}
}

func TestNameWithoutQueueIsATopic(t *testing.T) {
	cases := []struct {
		name  string
		queue *qtypes.QueueConfig
	}{
		{name: "no queue"},
		{name: "queue that captures the topic", queue: new(qtypes.DefaultQueueConfig(liveQueue, liveQueue+"/#"))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLiveBroker(t)
			if tc.queue != nil {
				require.NoError(t, b.queues.CreateQueue(t.Context(), *tc.queue))
			}
			first := liveConsume(t, b.channel(t, "one"), liveQueue, "", true)
			second := liveConsume(t, b.channel(t, "two"), liveQueue, "", true)
			publisher := b.channel(t, "publisher")
			require.NoError(t, publisher.Confirm(false))

			require.True(t, livePublish(t, publisher, "", liveQueue, amqp091.Publishing{Body: []byte("x")}))

			assert.Equal(t, "x", receive(t, first))
			assert.Equal(t, "x", receive(t, second))
		})
	}
}
