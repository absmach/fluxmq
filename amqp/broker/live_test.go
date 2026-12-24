// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/absmach/fluxmq/logstorage"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/queue"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// liveTimeout bounds every wait on a live broker.
const liveTimeout = 5 * time.Second

// liveBroker serves real AMQP 0.9.1 connections over TCP, backed by a queue
// manager on file storage, so tests can drive it with a stock client.
type liveBroker struct {
	*Broker
	queues *queue.Manager
	store  *logstorage.Adapter
	addr   string
}

type liveDeliverer struct{ broker *Broker }

func (d liveDeliverer) Deliver(ctx context.Context, clientID string, msg *message.Envelope) error {
	return d.broker.DeliverToClient(ctx, clientID, msg)
}

func newLiveBroker(t *testing.T) *liveBroker {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	b := New(nil, logger)
	store, err := logstorage.NewAdapter(t.TempDir(), logstorage.DefaultAdapterConfig())
	require.NoError(t, err)
	queues := queue.NewManager(store, store, liveDeliverer{b}, queue.DefaultConfig(), logger, nil)
	b.SetQueueManager(queues)
	require.NoError(t, queues.Start(context.Background()))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	var handlers sync.WaitGroup
	handlers.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			handlers.Go(func() { b.HandleConnection(ctx, conn) })
		}
	})
	t.Cleanup(func() {
		cancel()
		listener.Close()
		b.Close()
		handlers.Wait()
		require.NoError(t, queues.Stop())
		require.NoError(t, store.Close())
	})
	return &liveBroker{Broker: b, queues: queues, store: store, addr: listener.Addr().String()}
}

// connect opens a connection as user.
func (l *liveBroker) connect(t *testing.T, user string) *amqp091.Connection {
	t.Helper()
	conn, err := amqp091.Dial("amqp://" + user + ":secret@" + l.addr + "/")
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

// channel opens a connection as user and returns a channel on it.
func (l *liveBroker) channel(t *testing.T, user string) *amqp091.Channel {
	t.Helper()
	ch, err := l.connect(t, user).Channel()
	require.NoError(t, err)
	return ch
}

// livePublish publishes in confirm mode and reports whether the broker acked.
// ch must already be in confirm mode.
func livePublish(t *testing.T, ch *amqp091.Channel, exchange, key string, msg amqp091.Publishing) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), liveTimeout)
	defer cancel()
	confirmation, err := ch.PublishWithDeferredConfirmWithContext(ctx, exchange, key, false, false, msg)
	require.NoError(t, err)
	acked, err := confirmation.WaitContext(ctx)
	return err == nil && acked
}
