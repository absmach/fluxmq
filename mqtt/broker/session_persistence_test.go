// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/absmach/fluxmq/config"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/mqtt/session"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	persistedClient = "persisted"
	inflightBody    = "inflight"
	pendingBody     = "pending"
)

func newPersistenceBroker(t *testing.T, store storage.Store) *Broker {
	t.Helper()
	b := NewBroker(store, nil, WithSessionConfig(config.Default().Session))
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func resumeSession(t *testing.T, b *Broker, expiry uint32) *session.Session {
	t.Helper()
	s, _, err := b.CreateSession(persistedClient, 5, session.Options{ExpiryInterval: expiry, ReceiveMaximum: 2})
	require.NoError(t, err)
	return s
}

func connectSession(t *testing.T, s *session.Session) {
	t.Helper()
	_, err := s.Connect(&captureConnection{})
	require.NoError(t, err)
}

func deliver(t *testing.T, b *Broker, s *session.Session, payload string) uint16 {
	t.Helper()
	id, err := b.DeliverToSession(readLoopContext, s, message.NewDelivery("t", []byte(payload), 1, false))
	require.NoError(t, err)
	return id
}

// disconnectSession drops the connection and waits until the broker is done
// with it.
func disconnectSession(t *testing.T, b *Broker, s *session.Session) {
	t.Helper()
	done := make(chan struct{})
	s.SetOnDisconnectWithCause(func(s *session.Session, cause session.DisconnectCause, epoch uint64) {
		b.handleDisconnect(s, cause, epoch)
		close(done)
	})
	require.NoError(t, s.Disconnect(false, 0))
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("disconnect was not handled")
	}
}

func queuedPayloads(s *session.Session) []string {
	var payloads []string
	for _, msg := range s.OfflineQueue().Snapshot() {
		payloads = append(payloads, string(msg.PayloadBytes()))
		message.Release(msg)
	}
	return payloads
}

func inflightPayloads(s *session.Session) []string {
	var payloads []string
	for _, inf := range s.Inflight().GetAll() {
		payloads = append(payloads, string(inf.Message.PayloadBytes()))
	}
	return payloads
}

func TestRestartKeepsMessagesQueuedBeforeAndAfterDisconnect(t *testing.T) {
	store := memory.New()
	b := newPersistenceBroker(t, store)
	s := resumeSession(t, b, 3600)
	connectSession(t, s)

	deliver(t, b, s, "inflight-0")
	deliver(t, b, s, "inflight-1")
	var want []string
	// More than ten, because storage lists keys in byte order.
	for i := range 12 {
		want = append(want, fmt.Sprintf("pending-%02d", i))
		deliver(t, b, s, want[i])
	}
	disconnectSession(t, b, s)
	for i := range 3 {
		payload := fmt.Sprintf("offline-%d", i)
		want = append(want, payload)
		deliver(t, b, s, payload)
	}
	assert.Equal(t, want, queuedPayloads(s), "the session keeps its messages")
	require.NoError(t, b.Close())

	restored := resumeSession(t, newPersistenceBroker(t, store), 3600)
	assert.Equal(t, want, queuedPayloads(restored))
	assert.ElementsMatch(t, []string{"inflight-0", "inflight-1"}, inflightPayloads(restored))
}

func TestCloseStoresConnectedSessions(t *testing.T) {
	// Several, since a Close that leaves the work to other goroutines gets some
	// of it done.
	const clients = 50
	store := memory.New()
	b := newPersistenceBroker(t, store)
	for i := range clients {
		s, _, err := b.CreateSession(fmt.Sprintf("c%d", i), 5, session.Options{ExpiryInterval: 3600, ReceiveMaximum: 1})
		require.NoError(t, err)
		connectSession(t, s)
		deliver(t, b, s, inflightBody)
		deliver(t, b, s, pendingBody)
	}
	require.NoError(t, b.Close())

	b = newPersistenceBroker(t, store)
	for i := range clients {
		s, _, err := b.CreateSession(fmt.Sprintf("c%d", i), 5, session.Options{ExpiryInterval: 3600})
		require.NoError(t, err)
		assert.Equal(t, []string{pendingBody}, queuedPayloads(s), s.ID)
		assert.Equal(t, []string{inflightBody}, inflightPayloads(s), s.ID)
	}
}

func TestAcknowledgedMessageStaysGoneAfterRestart(t *testing.T) {
	store := memory.New()
	b := newPersistenceBroker(t, store)
	s := resumeSession(t, b, 3600)
	connectSession(t, s)
	packetID := deliver(t, b, s, "acknowledged later")
	disconnectSession(t, b, s)

	s = resumeSession(t, b, 3600)
	connectSession(t, s)
	require.NoError(t, b.AckMessage(s, packetID))

	// A crash leaves the store as it is now, without a clean shutdown.
	for _, prefix := range []string{inflightPrefix, queuePrefix} {
		stored, err := store.Messages().List(persistedClient + prefix)
		require.NoError(t, err)
		assert.Empty(t, stored)
	}
	require.NoError(t, b.Close())
	assert.Empty(t, inflightPayloads(resumeSession(t, newPersistenceBroker(t, store), 3600)))
}

func TestTakeoverCarriesMessagesQueuedAtDisconnect(t *testing.T) {
	b := newPersistenceBroker(t, memory.New())
	s := resumeSession(t, b, 3600)
	connectSession(t, s)
	for _, payload := range []string{inflightBody, inflightBody, pendingBody} {
		deliver(t, b, s, payload)
	}
	disconnectSession(t, b, s)
	deliver(t, b, s, "offline")

	state, err := b.GetSessionStateAndClose(context.Background(), persistedClient, nil)
	require.NoError(t, err)
	var got []string
	for _, queued := range state.QueuedMessages {
		msg, err := message.UnmarshalBinary(queued.Envelope)
		require.NoError(t, err)
		got = append(got, string(msg.PayloadBytes()))
		message.Release(msg)
	}
	assert.Equal(t, []string{pendingBody, "offline"}, got)
	assert.Len(t, state.InflightMessages, 2)
}

func TestCloseDeletesSessionsThatEndWithTheirConnection(t *testing.T) {
	store := memory.New()
	b := newPersistenceBroker(t, store)
	s, _, err := b.CreateSession(persistedClient, 5, session.Options{CleanStart: true, ReceiveMaximum: 1})
	require.NoError(t, err)
	connectSession(t, s)
	deliver(t, b, s, inflightBody)
	deliver(t, b, s, pendingBody)
	require.NoError(t, b.Close())

	stored, err := store.Sessions().List()
	require.NoError(t, err)
	assert.Empty(t, stored)
	msgs, err := store.Messages().List(persistedClient)
	require.NoError(t, err)
	assert.Empty(t, msgs)
}

func TestCloseQueuesWillForPersistentSubscriber(t *testing.T) {
	store := memory.New()
	b := newPersistenceBroker(t, store)
	subscriber := resumeSession(t, b, 3600)
	require.NoError(t, b.subscribe(subscriber, "status/#", 1, storage.SubscribeOptions{}))

	device, _, err := b.CreateSession("device", 5, session.Options{
		CleanStart: true,
		Will:       &storage.WillMessage{ClientID: "device", Topic: "status/device", Payload: []byte("gone"), QoS: 1},
	})
	require.NoError(t, err)
	connectSession(t, device)
	require.NoError(t, b.Close())

	assert.Equal(t, []string{"gone"}, queuedPayloads(resumeSession(t, newPersistenceBroker(t, store), 3600)))
}

// disconnectHook runs a function for each client that disconnected.
type disconnectHook func(clientID string)

func (h disconnectHook) OnDisconnect(_ context.Context, clientID, _ string) error {
	h(clientID)
	return nil
}
func (disconnectHook) OnConnect(context.Context, string, string, string) error       { return nil }
func (disconnectHook) OnSubscribe(context.Context, string, string, byte) error       { return nil }
func (disconnectHook) OnUnsubscribe(context.Context, string, string) error           { return nil }
func (disconnectHook) OnPublish(context.Context, string, string, byte, []byte) error { return nil }
func (disconnectHook) Close() error                                                  { return nil }

// A client that a closing broker disconnects may resume on another node before
// the broker is done. Its session is that node's from then on.
func TestCloseDoesNotStoreSessionTakenOverMeanwhile(t *testing.T) {
	store := memory.New()
	b := newPersistenceBroker(t, store)
	s := resumeSession(t, b, 3600)
	connectSession(t, s)
	deliver(t, b, s, inflightBody)
	b.SetEventHook(disconnectHook(func(clientID string) {
		state, err := b.GetSessionStateAndClose(context.Background(), clientID, nil)
		require.NoError(t, err)
		require.NotNil(t, state)
		assert.Len(t, state.InflightMessages, 1)
	}))
	require.NoError(t, b.Close())

	stored, err := store.Sessions().List()
	require.NoError(t, err)
	assert.Empty(t, stored)
	msgs, err := store.Messages().List(persistedClient)
	require.NoError(t, err)
	assert.Empty(t, msgs)
}
