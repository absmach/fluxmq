// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package coap

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/broker/router"
	coremessage "github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/mqtt/broker"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/mux"
	"github.com/plgd-dev/go-coap/v3/net/responsewriter"
	udpclient "github.com/plgd-dev/go-coap/v3/udp/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	observeTopic   = "m/ws/c/ch/temperature"
	observeWait    = 3 * time.Second
	observeNothing = 300 * time.Millisecond
)

type observeEnv struct {
	broker       *broker.Broker
	router       *router.TrieRouter
	observations *Observations
	server       *Server
}

// newObserveEnv wires a broker, its router and the CoAP observations as
// cmd/main.go does: publishes reach observers through cross-delivery.
func newObserveEnv(t *testing.T, cfg Config) *observeEnv {
	t.Helper()
	b := newTestBroker(t)
	r := router.NewRouter()
	b.SetRouter(r)
	obs := NewObservations(r, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(obs.Close)
	b.SetCrossDeliver(obs.Deliver)
	cfg.Observations = obs
	return &observeEnv{
		broker:       b,
		router:       r,
		observations: obs,
		server:       New(cfg, b, slog.New(slog.NewTextHandler(io.Discard, nil))),
	}
}

func (e *observeEnv) publish(t *testing.T, topic, payload string, retain bool) {
	t.Helper()
	msg := coremessage.New(topic, []byte(payload))
	msg.BrokerMeta.Delivery.Retain = retain
	require.NoError(t, e.broker.Publish(context.Background(), msg))
}

func (e *observeEnv) observers(t *testing.T, topic string) int {
	t.Helper()
	subs, err := e.router.Match(topic)
	require.NoError(t, err)
	n := 0
	for _, sub := range subs {
		if IsObserver(sub.ClientID) {
			n++
		}
	}
	return n
}

type observer struct {
	notes chan *pool.Message
	obs   interface {
		Cancel(ctx context.Context, opts ...message.Option) error
	}
}

// observe registers path on cc and returns the registration response
// followed by every notification.
func observe(t *testing.T, cc *udpclient.Conn, path string, opts ...message.Option) *observer {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), observeWait)
	defer cancel()
	o := &observer{notes: make(chan *pool.Message, 16)}
	obs, err := cc.Observe(ctx, path, func(m *pool.Message) {
		c := pool.NewMessage(context.Background())
		_ = m.Clone(c)
		o.notes <- c
	}, opts...)
	require.NoError(t, err)
	o.obs = obs
	return o
}

func (o *observer) next(t *testing.T) *pool.Message {
	t.Helper()
	select {
	case m := <-o.notes:
		return m
	case <-time.After(observeWait):
		t.Fatal("no notification")
		return nil
	}
}

func (o *observer) none(t *testing.T) {
	t.Helper()
	select {
	case m := <-o.notes:
		body, _ := m.ReadBody()
		t.Fatalf("unexpected notification %q", body)
	case <-time.After(observeNothing):
	}
}

func body(t *testing.T, m *pool.Message) string {
	t.Helper()
	b, err := m.ReadBody()
	require.NoError(t, err)
	return string(b)
}

func TestObserveDeliversPublishes(t *testing.T) {
	env := newObserveEnv(t, Config{})
	cc := startUDPServer(t, env.server)

	o := observe(t, cc, "/"+observeTopic)
	reg := o.next(t)
	assert.Equal(t, codes.Content, reg.Code())
	_, err := reg.Observe()
	require.NoError(t, err, "registration response must carry the Observe option")
	assert.Equal(t, 1, env.observers(t, observeTopic))

	var last uint32
	for _, payload := range []string{"21.5", "22.0"} {
		env.publish(t, observeTopic, payload, false)
		n := o.next(t)
		assert.Equal(t, codes.Content, n.Code())
		assert.Equal(t, payload, body(t, n))
		seq, err := n.Observe()
		require.NoError(t, err)
		assert.Greater(t, seq, last, "Observe sequence must grow")
		last = seq
	}

	env.publish(t, "m/ws/c/ch/humidity", "40", false)
	o.none(t)
}

func TestObserveWildcardFilter(t *testing.T) {
	env := newObserveEnv(t, Config{})
	cc := startUDPServer(t, env.server)

	o := observe(t, cc, "/m/ws/c/ch/#")
	o.next(t)

	env.publish(t, "m/ws/c/ch/humidity", "40", false)
	assert.Equal(t, "40", body(t, o.next(t)))
}

func TestObserveStartsWithRetainedMessage(t *testing.T) {
	env := newObserveEnv(t, Config{})
	cc := startUDPServer(t, env.server)
	env.publish(t, observeTopic, "19.0", true)

	o := observe(t, cc, "/"+observeTopic)
	assert.Equal(t, "19.0", body(t, o.next(t)))
}

func TestGetReadsRetainedMessage(t *testing.T) {
	env := newObserveEnv(t, Config{})
	cc := startUDPServer(t, env.server)

	resp := doUDP(t, cc, message.Confirmable, codes.GET, "/"+observeTopic, nil)
	assert.Equal(t, codes.NotFound, resp.Code())

	env.publish(t, observeTopic, "19.0", true)
	resp = doUDP(t, cc, message.Confirmable, codes.GET, "/"+observeTopic, nil)
	assert.Equal(t, codes.Content, resp.Code())
	assert.Equal(t, "19.0", body(t, resp))
	_, err := resp.Observe()
	assert.Error(t, err, "a plain GET registers nothing")
	assert.Equal(t, 0, env.observers(t, observeTopic))
}

func TestObserveCancel(t *testing.T) {
	env := newObserveEnv(t, Config{})
	cc := startUDPServer(t, env.server)

	o := observe(t, cc, "/"+observeTopic)
	o.next(t)
	ctx, cancel := context.WithTimeout(context.Background(), observeWait)
	defer cancel()
	require.NoError(t, o.obs.Cancel(ctx))

	assert.Equal(t, 0, env.observers(t, observeTopic))
	env.publish(t, observeTopic, "23.0", false)
	o.none(t)
}

func TestObserveEndsWithSession(t *testing.T) {
	env := newObserveEnv(t, Config{})
	cc := startUDPServer(t, env.server)

	o := observe(t, cc, "/"+observeTopic)
	o.next(t)
	require.Equal(t, 1, env.observers(t, observeTopic))

	// The client goes away without cancelling: the next notification is
	// never acknowledged, and the observation ends.
	env.observations.notifyTimeout = 500 * time.Millisecond
	require.NoError(t, cc.Close())
	env.publish(t, observeTopic, "24.0", false)
	assert.Eventually(t, func() bool { return env.observers(t, observeTopic) == 0 }, 3*time.Second, 50*time.Millisecond)
}

// An observing session outlives the idle timeout of one that observes
// nothing: the server pings it instead of dropping it.
func TestObserveSurvivesQuietPeriods(t *testing.T) {
	env := newObserveEnv(t, Config{ObserveKeepAlive: 100 * time.Millisecond})
	env.server.idleTimeout = 200 * time.Millisecond
	env.server.checkInterval = 50 * time.Millisecond
	cc := startUDPServer(t, env.server)

	o := observe(t, cc, "/"+observeTopic)
	o.next(t)
	time.Sleep(4 * env.server.idleTimeout)

	require.Equal(t, 1, env.observers(t, observeTopic))
	env.publish(t, observeTopic, "25.0", false)
	assert.Equal(t, "25.0", body(t, o.next(t)))
}

// Once its observations end, a session falls back to the idle timeout.
func TestSessionWithoutObservationsIdlesOut(t *testing.T) {
	env := newObserveEnv(t, Config{ObserveKeepAlive: 100 * time.Millisecond})
	env.server.idleTimeout = 200 * time.Millisecond
	env.server.checkInterval = 50 * time.Millisecond
	// /session answers with the identity of the server's session, so the
	// test sees whether a request arrives on the same one.
	var sessions sync.Map
	require.NoError(t, env.server.mux.Handle("/session", mux.HandlerFunc(func(w mux.ResponseWriter, _ *mux.Message) {
		id, _ := sessions.LoadOrStore(w.Conn(), fmt.Sprintf("%p", w.Conn()))
		_ = w.SetResponse(codes.Content, message.TextPlain, strings.NewReader(id.(string)))
	})))
	cc := startUDPServer(t, env.server)
	session := func() string {
		return body(t, doUDP(t, cc, message.Confirmable, codes.GET, "/session", nil))
	}

	o := observe(t, cc, "/"+observeTopic)
	o.next(t)
	first := session()
	time.Sleep(4 * env.server.idleTimeout)
	assert.Equal(t, first, session(), "an observing session must be kept")

	ctx, cancel := context.WithTimeout(context.Background(), observeWait)
	defer cancel()
	require.NoError(t, o.obs.Cancel(ctx))
	time.Sleep(4 * env.server.idleTimeout)
	assert.NotEqual(t, first, session(), "an idle session without observations must be closed")
}

func TestObserveIsAuthorized(t *testing.T) {
	env := newObserveEnv(t, Config{})
	authz := &subscribeRecorder{allow: false}
	env.broker.SetAuthEngine(corebroker.NewAuthEngine(nil, authz))
	cc := startUDPServer(t, env.server)

	resp := doUDP(t, cc, message.Confirmable, codes.GET, "/"+observeTopic, nil)
	assert.Equal(t, codes.Forbidden, resp.Code())

	ctx, cancel := context.WithTimeout(context.Background(), observeWait)
	defer cancel()
	notes := make(chan *pool.Message, 1)
	_, err := cc.Observe(ctx, "/"+observeTopic, func(m *pool.Message) {
		c := pool.NewMessage(context.Background())
		_ = m.Clone(c)
		notes <- c
	})
	if err == nil {
		select {
		case m := <-notes:
			assert.Equal(t, codes.Forbidden, m.Code())
		case <-time.After(observeWait):
			t.Fatal("no response")
		}
	}
	assert.Equal(t, 0, env.observers(t, observeTopic))
	authz.mu.Lock()
	defer authz.mu.Unlock()
	assert.Contains(t, authz.filters, observeTopic)
	assert.Equal(t, corebroker.HookProtocolCoAP, authz.protocol)
}

func TestObserveRejectsInvalidFilter(t *testing.T) {
	env := newObserveEnv(t, Config{})
	cc := startUDPServer(t, env.server)

	resp := doUDP(t, cc, message.Confirmable, codes.GET, "/m/#/x", nil)
	assert.Equal(t, codes.BadRequest, resp.Code())
}

func TestObservationsPerConnectionAreBounded(t *testing.T) {
	env := newObserveEnv(t, Config{})
	conn := newStubConn()
	for i := range maxObservationsPerConn {
		_, _, err := env.observations.register(conn, message.Token{byte(i)}, observeTopic)
		require.NoError(t, err)
	}
	_, _, err := env.observations.register(conn, message.Token{0xff}, observeTopic)
	require.ErrorIs(t, err, errTooManyObservations)

	// Re-registering a token replaces its observation, so it is not refused.
	_, _, err = env.observations.register(conn, message.Token{0}, observeTopic)
	require.NoError(t, err)
	assert.Equal(t, maxObservationsPerConn, env.observers(t, observeTopic))
}

func TestSlowObserverKeepsLatestNotifications(t *testing.T) {
	obs := &observation{wake: make(chan struct{}, 1)}
	for i := range notificationQueueSize + 3 {
		obs.enqueue([]byte{byte(i)})
	}
	first, ok := obs.next()
	require.True(t, ok)
	assert.Equal(t, []byte{3}, first, "the oldest notifications are dropped")
}

type subscribeRecorder struct {
	mu       sync.Mutex
	allow    bool
	filters  []string
	protocol string
}

func (r *subscribeRecorder) CanPublish(context.Context, string, string) bool { return true }

func (r *subscribeRecorder) CanSubscribe(ctx context.Context, _, filter string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.filters = append(r.filters, filter)
	r.protocol, _ = corebroker.IngressProtocol(ctx)
	return r.allow
}

type closeCountingConn struct {
	*stubConn
	hooks int
}

func (c *closeCountingConn) AddOnClose(func()) { c.hooks++ }

// A client that registers and cancels over and over on one session must not
// pile up close hooks on it.
func TestObservationsHookEachConnectionOnce(t *testing.T) {
	env := newObserveEnv(t, Config{})
	conn := &closeCountingConn{stubConn: newStubConn()}
	for range 5 {
		_, _, err := env.observations.register(conn, message.Token{1}, observeTopic)
		require.NoError(t, err)
		env.observations.deregister(conn, message.Token{1})
	}
	assert.Equal(t, 1, conn.hooks)
	assert.Equal(t, 0, env.observers(t, observeTopic))
}

// Re-registering the token of a connection's only observation replaces it,
// and the replacement can still be found, cancelled and cleaned up.
func TestReRegisteredObservationCanBeCancelled(t *testing.T) {
	env := newObserveEnv(t, Config{})
	conn := newStubConn()
	for range 2 {
		_, _, err := env.observations.register(conn, message.Token{1}, observeTopic)
		require.NoError(t, err)
	}
	assert.True(t, env.observations.observing(conn))
	assert.Equal(t, 1, env.observers(t, observeTopic))

	env.observations.deregister(conn, message.Token{1})
	assert.False(t, env.observations.observing(conn))
	assert.Equal(t, 0, env.observers(t, observeTopic))
}

// notifyingConn reports the body of every message written to it.
type notifyingConn struct {
	*stubConn
	bodies chan string
}

func (c *notifyingConn) WriteMessage(req *pool.Message) error {
	b, err := req.ReadBody()
	if err != nil {
		return err
	}
	c.bodies <- string(b)
	return nil
}

// A message published while the registration's response is being built
// waits for it: no notification is sent before start.
func TestNotificationsWaitForRegistrationResponse(t *testing.T) {
	env := newObserveEnv(t, Config{})
	conn := &notifyingConn{stubConn: newStubConn(), bodies: make(chan string, 1)}

	_, start, err := env.observations.register(conn, message.Token{1}, observeTopic)
	require.NoError(t, err)
	env.publish(t, observeTopic, "25.0", false)
	select {
	case b := <-conn.bodies:
		t.Fatalf("notification %q sent before the registration response", b)
	case <-time.After(observeNothing):
	}

	start()
	select {
	case b := <-conn.bodies:
		assert.Equal(t, "25.0", b)
	case <-time.After(observeWait):
		t.Fatal("no notification after start")
	}
}

// Notifications start only once go-coap has written the registration's
// response. A request served without that hook starts them at once.
func TestNotificationsStartAfterResponseIsWritten(t *testing.T) {
	cases := []struct {
		name         string
		postWrite    bool
		startedEarly bool
	}{
		{name: "after_write", postWrite: true, startedEarly: false},
		{name: "no_post_write_hook", postWrite: false, startedEarly: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, afterWrite := context.Background(), func() {}
			if tc.postWrite {
				ctx, afterWrite = responsewriter.WithPostWriteCallbacks(ctx)
			}
			started := false
			startAfterResponse(&mux.Message{Message: pool.NewMessage(ctx)}, func() { started = true })
			assert.Equal(t, tc.startedEarly, started)

			afterWrite()
			assert.True(t, started)
		})
	}
}
