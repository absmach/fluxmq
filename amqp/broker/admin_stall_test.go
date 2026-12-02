// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"bufio"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// requireInventoryResponsive fails if a peer that has stopped reading blocks
// the admin inventory, which is shared by every client on the node.
func requireInventoryResponsive(t *testing.T, b *Broker) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.ListSubscriptionSnapshots()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("subscription inventory blocked by a stalled connection")
	}
}

// stalledConnection returns a connection whose next write blocks until the
// test ends, and a channel closed once that write has started.
func stalledConnection(t *testing.T, b *Broker) (*Connection, <-chan struct{}) {
	t.Helper()
	_, server := newTestConn(t)
	conn := newTestConnection(t, b, server)
	conn.channelMax = 16
	writing, release := make(chan struct{}), make(chan struct{})
	conn.writer = bufio.NewWriter(&stalledWriter{writing: writing, release: release})
	b.registerConnection(conn.connID, conn)
	t.Cleanup(func() { close(release) })
	return conn, writing
}

type stalledWriter struct {
	writing chan struct{}
	release chan struct{}
}

func (w *stalledWriter) Write(p []byte) (int, error) {
	select {
	case <-w.writing:
	default:
		close(w.writing)
	}
	<-w.release
	return len(p), nil
}

func TestChannelOpenToStalledPeerDoesNotBlockInventory(t *testing.T) {
	b := New(nil, nil)
	conn, writing := stalledConnection(t, b)

	opened := make(chan error, 1)
	go func() { opened <- conn.handleChannelOpen(1) }()
	<-writing

	requireInventoryResponsive(t, b)
}

func TestDeliveryToStalledPeerDoesNotBlockInventory(t *testing.T) {
	b := New(nil, nil)
	conn, writing := stalledConnection(t, b)
	ch := newChannel(conn, 1)
	ch.consumers[testCtag] = &consumer{tag: testCtag, mqttFilter: "stall/topic", noAck: true}
	conn.channels[1] = ch

	go conn.deliverMessage("stall/topic", []byte("payload"), nil)
	<-writing

	// Checked directly: readers may share a held read lock until a writer waits.
	require.True(t, conn.channelsMu.TryLock(), "channel table locked during delivery")
	conn.channelsMu.Unlock()
	requireInventoryResponsive(t, b)
}
