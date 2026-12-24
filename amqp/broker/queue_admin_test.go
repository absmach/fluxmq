// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"testing"

	"github.com/absmach/fluxmq/amqp/codec"
	corebroker "github.com/absmach/fluxmq/broker"
	qtypes "github.com/absmach/fluxmq/queue/types"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// queueACL authenticates everyone and permits publishing to and consuming from
// the live queue as set.
type queueACL struct{ publish, subscribe bool }

func (queueACL) Authenticate(_ context.Context, _, username, _ string) (*corebroker.AuthnResult, error) {
	return &corebroker.AuthnResult{Authenticated: true, ID: username}, nil
}

func (acl queueACL) CanPublish(_ context.Context, _, topic string) bool {
	return acl.publish && topic == liveQueueAddress
}

func (acl queueACL) CanSubscribe(_ context.Context, _, filter string) bool {
	return acl.subscribe && filter == liveQueueAddress
}

func requireChannelError(t *testing.T, code int, err error) {
	t.Helper()
	var amqpErr *amqp091.Error
	require.True(t, errors.As(err, &amqpErr), "error = %v", err)
	require.Equal(t, code, amqpErr.Code, amqpErr.Reason)
}

// liveQueueWith declares the live queue and publishes the bodies to it.
func (l *liveBroker) liveQueueWith(t *testing.T, bodies ...string) *amqp091.Channel {
	t.Helper()
	ch := l.channel(t, "owner")
	_, err := ch.QueueDeclare(liveQueue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	for _, body := range bodies {
		require.True(t, livePublish(t, ch, "", liveQueue, amqp091.Publishing{Body: []byte(body)}))
	}
	return ch
}

func TestQueueDeclareReportsUsage(t *testing.T) {
	b := newLiveBroker(t)
	ch := b.liveQueueWith(t, "a", "b")

	q, err := ch.QueueDeclarePassive(liveQueue, true, false, false, false, nil)
	require.NoError(t, err)
	assert.Equal(t, amqp091.Queue{Name: liveQueue, Messages: 2}, q)

	deliveries := liveConsume(t, ch, liveQueue, "", true)
	receive(t, deliveries)
	receive(t, deliveries)
	q, err = ch.QueueDeclare(liveQueue, true, false, false, false, nil)
	require.NoError(t, err)
	assert.Equal(t, amqp091.Queue{Name: liveQueue, Consumers: 1}, q)
}

func TestQueuePurge(t *testing.T) {
	b := newLiveBroker(t)
	ch := b.liveQueueWith(t)
	// The group stays behind its consumer and has yet to receive everything.
	idle := b.channel(t, "idle")
	_, err := idle.Consume(liveQueue, "idle", false, false, false, false, amqp091.Table{consumerGroupArgument: liveGroup})
	require.NoError(t, err)
	require.NoError(t, idle.Cancel("idle", false))
	for _, body := range []string{"a", "b", "c"} {
		require.True(t, livePublish(t, ch, "", liveQueue, amqp091.Publishing{Body: []byte(body)}))
	}

	purged, err := ch.QueuePurge(liveQueue, false)
	require.NoError(t, err)
	assert.Equal(t, 3, purged)

	require.True(t, livePublish(t, ch, "", liveQueue, amqp091.Publishing{Body: []byte("new")}))
	assert.Equal(t, "new", receive(t, liveConsume(t, b.channel(t, "worker"), liveQueue, liveGroup, false)))
}

// A message that a consumer holds is not waiting in the queue, so it is not
// lost if that consumer goes away.
func TestQueuePurgeKeepsUnsettledMessages(t *testing.T) {
	b := newLiveBroker(t)
	ch := b.liveQueueWith(t, "held")
	conn := b.connect(t, "worker")
	worker, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, worker.Qos(1, 0, false))
	require.Equal(t, "held", receive(t, liveConsume(t, worker, liveQueue, "", false)))

	purged, err := ch.QueuePurge(liveQueue, false)
	require.NoError(t, err)
	assert.Zero(t, purged)

	require.NoError(t, conn.Close())
	assert.Equal(t, "held", receive(t, liveConsume(t, ch, liveQueue, "", false)))
}

func TestQueueDelete(t *testing.T) {
	b := newLiveBroker(t)
	ch := b.liveQueueWith(t, "a", "b")
	worker := b.channel(t, "worker")
	cancelled := worker.NotifyCancel(make(chan string, 1))
	_, err := worker.Consume(liveQueue, "the-worker", false, false, false, false, nil)
	require.NoError(t, err)

	_, err = ch.QueueDelete(liveQueue, false, false, false)
	require.NoError(t, err)

	assert.Equal(t, "the-worker", <-cancelled)
	_, err = b.queues.GetQueue(t.Context(), liveQueue)
	require.Error(t, err)

	// A new queue of that name starts empty.
	ch = b.liveQueueWith(t, "new")
	assert.Equal(t, "new", receive(t, liveConsume(t, ch, liveQueue, "", false)))
}

func TestQueueMaintenanceRefusals(t *testing.T) {
	purge := func(ch *amqp091.Channel) error { _, err := ch.QueuePurge(liveQueue, false); return err }
	remove := func(ifUnused, ifEmpty bool) func(*amqp091.Channel) error {
		return func(ch *amqp091.Channel) error {
			_, err := ch.QueueDelete(liveQueue, ifUnused, ifEmpty, false)
			return err
		}
	}
	cases := []struct {
		name  string
		acl   *queueACL
		queue func(t *testing.T, b *liveBroker, ch *amqp091.Channel)
		op    func(*amqp091.Channel) error
		code  int
	}{
		{name: "purge a missing queue", op: purge, code: codec.NotFound},
		{name: "delete a missing queue", op: remove(true, true)},
		{name: "purge a stream", queue: declareLive(string(qtypes.QueueTypeStream)), op: purge, code: codec.PreconditionFailed},
		{name: "delete an unused queue", queue: declareLive(""), op: remove(true, false)},
		{name: "delete a used queue", queue: consumeLive, op: remove(true, false), code: codec.PreconditionFailed},
		{name: "delete an empty queue", queue: declareLive(""), op: remove(false, true)},
		{name: "delete a queue with messages", queue: fillLive, op: remove(false, true), code: codec.PreconditionFailed},
		{name: "purge as consumer", acl: &queueACL{subscribe: true}, queue: declareLive(""), op: purge},
		{name: "purge as publisher", acl: &queueACL{publish: true}, queue: declareLive(""), op: purge, code: codec.AccessRefused},
		{name: "delete with both permissions", acl: &queueACL{publish: true, subscribe: true}, queue: declareLive(""), op: remove(false, false)},
		{name: "delete as consumer", acl: &queueACL{subscribe: true}, queue: declareLive(""), op: remove(false, false), code: codec.AccessRefused},
		{name: "delete as publisher", acl: &queueACL{publish: true}, queue: declareLive(""), op: remove(false, false), code: codec.AccessRefused},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLiveBroker(t)
			if tc.acl != nil {
				b.SetAuthEngine(corebroker.NewAuthEngine(tc.acl, tc.acl))
			}
			ch := b.channel(t, "user")
			if tc.queue != nil {
				tc.queue(t, b, ch)
			}
			err := tc.op(ch)
			if tc.code == 0 {
				require.NoError(t, err)
				return
			}
			requireChannelError(t, tc.code, err)
		})
	}
}

func declareLive(queueType string) func(*testing.T, *liveBroker, *amqp091.Channel) {
	return func(t *testing.T, _ *liveBroker, ch *amqp091.Channel) {
		_, err := ch.QueueDeclare(liveQueue, true, false, false, false, amqp091.Table{queueTypeArg: queueType})
		require.NoError(t, err)
	}
}

func consumeLive(t *testing.T, b *liveBroker, ch *amqp091.Channel) {
	declareLive("")(t, b, ch)
	liveConsume(t, ch, liveQueue, "", false)
}

func fillLive(t *testing.T, b *liveBroker, _ *amqp091.Channel) {
	b.liveQueueWith(t, "a")
}
