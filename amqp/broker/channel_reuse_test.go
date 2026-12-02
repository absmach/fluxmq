// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"bufio"
	"bytes"
	"fmt"
	"testing"

	"github.com/absmach/fluxmq/amqp/codec"
	"github.com/stretchr/testify/require"
)

const reuseTopic = "reuse/topic"

// reuseConnection returns a connection that writes to the returned buffer.
func reuseConnection(t *testing.T) (*Connection, *bytes.Buffer) {
	t.Helper()
	b := New(nil, nil)
	_, server := newTestConn(t)
	conn := newTestConnection(t, b, server)
	conn.channelMax = 16
	written := &bytes.Buffer{}
	conn.writer = bufio.NewWriter(written)
	b.registerConnection(conn.connID, conn)
	return conn, written
}

func addReuseConsumer(conn *Connection, tag string) (*Channel, *consumer) {
	ch := conn.getChannel(1)
	cons := &consumer{tag: tag, mqttFilter: reuseTopic, noAck: true}
	ch.consumersMu.Lock()
	ch.consumers[tag] = cons
	ch.consumersMu.Unlock()
	return ch, cons
}

func writtenMethods(t *testing.T, written *bytes.Buffer) []any {
	t.Helper()
	var methods []any
	for written.Len() > 0 {
		frame, err := codec.ReadFrame(written)
		require.NoError(t, err)
		if frame.Type != codec.FrameMethod {
			continue
		}
		method, err := frame.Decode()
		require.NoError(t, err)
		methods = append(methods, method)
	}
	return methods
}

// A delivery that was already under way must not reach the wire once its
// channel is closed, whichever side closed it and whether or not the ID is in
// use again.
func TestDeliveryAfterChannelCloseIsNotWritten(t *testing.T) {
	for name, closeAndReuse := range map[string]func(*testing.T, *Connection, *Channel){
		"closed by client": func(t *testing.T, _ *Connection, ch *Channel) {
			require.NoError(t, ch.handleMethod(&codec.ChannelClose{}))
		},
		"closed by client and reopened": func(t *testing.T, conn *Connection, ch *Channel) {
			require.NoError(t, ch.handleMethod(&codec.ChannelClose{}))
			require.NoError(t, conn.handleChannelOpen(ch.id))
		},
		"closed by server": func(t *testing.T, _ *Connection, ch *Channel) {
			require.NoError(t, ch.sendChannelClose(codec.NotFound, "gone", 0, 0))
		},
		"closed by server and reopened": func(t *testing.T, conn *Connection, ch *Channel) {
			require.NoError(t, ch.sendChannelClose(codec.NotFound, "gone", 0, 0))
			require.NoError(t, ch.handleMethod(&codec.ChannelCloseOk{}))
			require.NoError(t, conn.handleChannelOpen(ch.id))
		},
	} {
		t.Run(name, func(t *testing.T) {
			conn, written := reuseConnection(t)
			require.NoError(t, conn.handleChannelOpen(1))
			ch, cons := addReuseConsumer(conn, "old")

			closeAndReuse(t, conn, ch)
			written.Reset()

			require.ErrorIs(t, ch.sendDelivery(cons, reuseTopic, []byte("stale"), nil), errChannelClosed)
			require.ErrorIs(t, ch.sendBasicCancel(cons.tag), errChannelClosed)
			require.Empty(t, written.Bytes())
			require.Zero(t, conn.broker.stats.GetMessagesSent())
		})
	}
}

// closeOkObserver records whether the channel was already closed to deliveries
// when its CloseOk was written.
type closeOkObserver struct {
	ch              *Channel
	closedAtCloseOk bool
}

func (o *closeOkObserver) Write(p []byte) (int, error) {
	o.closedAtCloseOk = o.ch.closed.Load()
	return len(p), nil
}

func TestChannelStopsDeliveringBeforeCloseOk(t *testing.T) {
	conn, _ := reuseConnection(t)
	require.NoError(t, conn.handleChannelOpen(1))
	ch, _ := addReuseConsumer(conn, "old")
	observer := &closeOkObserver{ch: ch}
	conn.writer = bufio.NewWriter(observer)

	require.NoError(t, ch.handleMethod(&codec.ChannelClose{}))
	require.True(t, observer.closedAtCloseOk)
	require.Nil(t, conn.getChannel(1))
}

// Replays what the client sees while a publisher races channel close and reuse.
func TestConcurrentDeliveryNeverReachesReusedChannel(t *testing.T) {
	const generations = 300
	conn, written := reuseConnection(t)

	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
				conn.deliverMessage(reuseTopic, []byte("payload"), nil)
			}
		}
	}()
	for generation := range generations {
		require.NoError(t, conn.handleChannelOpen(1))
		ch, _ := addReuseConsumer(conn, fmt.Sprintf("consumer-%d", generation))
		require.NoError(t, ch.handleMethod(&codec.ChannelClose{}))
	}
	close(stop)
	<-stopped

	generation, open := -1, false
	for _, method := range writtenMethods(t, written) {
		switch m := method.(type) {
		case *codec.ChannelOpenOk:
			generation, open = generation+1, true
		case *codec.ChannelCloseOk:
			open = false
		case *codec.BasicDeliver:
			require.True(t, open, "%s delivered on a closed channel", m.ConsumerTag)
			require.Equal(t, fmt.Sprintf("consumer-%d", generation), m.ConsumerTag)
		}
	}
	require.Equal(t, generations-1, generation)
}
