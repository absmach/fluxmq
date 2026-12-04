// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package coap

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/cluster"
	coremessage "github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/mqtt/broker"
	"github.com/absmach/fluxmq/storage/memory"
	piondtls "github.com/pion/dtls/v3"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/noresponse"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubConn struct {
	written *pool.Message
	done    chan struct{}
}

type normalizingHookProvider struct {
	aliasTopic     string
	canonicalTopic string
}

func (n *normalizingHookProvider) HandleHook(_ context.Context, req corebroker.BlockingHookRequest) (corebroker.BlockingHookResult, error) {
	switch req.Topic {
	case n.aliasTopic, n.canonicalTopic:
		return corebroker.BlockingHookResult{Allowed: true, Topic: n.canonicalTopic}, nil
	default:
		return corebroker.BlockingHookResult{Allowed: true}, nil
	}
}

type publishHook struct {
	topic   string
	payload []byte
}

func (h *publishHook) OnConnect(context.Context, string, string, string) error { return nil }
func (h *publishHook) OnDisconnect(context.Context, string, string) error      { return nil }
func (h *publishHook) OnSubscribe(context.Context, string, string, byte) error { return nil }
func (h *publishHook) OnUnsubscribe(context.Context, string, string) error     { return nil }
func (h *publishHook) OnPublish(_ context.Context, _ string, topic string, _ byte, payload []byte) error {
	h.topic = topic
	h.payload = append(h.payload[:0], payload...)
	return nil
}
func (h *publishHook) Close() error { return nil }

func newStubConn() *stubConn {
	return &stubConn{done: make(chan struct{})}
}

func (c *stubConn) AcquireMessage(ctx context.Context) *pool.Message {
	return pool.NewMessage(ctx)
}

func (c *stubConn) ReleaseMessage(*pool.Message) {}

func (c *stubConn) Ping(ctx context.Context) error { return nil }
func (c *stubConn) Get(ctx context.Context, path string, opts ...message.Option) (*pool.Message, error) {
	return nil, nil
}

func (c *stubConn) Delete(ctx context.Context, path string, opts ...message.Option) (*pool.Message, error) {
	return nil, nil
}

func (c *stubConn) Post(ctx context.Context, path string, contentFormat message.MediaType, payload io.ReadSeeker, opts ...message.Option) (*pool.Message, error) {
	return nil, nil
}

func (c *stubConn) Put(ctx context.Context, path string, contentFormat message.MediaType, payload io.ReadSeeker, opts ...message.Option) (*pool.Message, error) {
	return nil, nil
}

func (c *stubConn) Observe(ctx context.Context, path string, observeFunc func(notification *pool.Message), opts ...message.Option) (mux.Observation, error) {
	return nil, nil
}
func (c *stubConn) RemoteAddr() net.Addr { return stubAddr("coap-stub") }
func (c *stubConn) NetConn() net.Conn    { return nil }
func (c *stubConn) Context() context.Context {
	return context.Background()
}
func (c *stubConn) SetContextValue(key any, val any) {}
func (c *stubConn) WriteMessage(req *pool.Message) error {
	c.written = req
	return nil
}
func (c *stubConn) Do(req *pool.Message) (*pool.Message, error) { return nil, nil }
func (c *stubConn) DoObserve(req *pool.Message, observeFunc func(req *pool.Message)) (mux.Observation, error) {
	return nil, nil
}

func (c *stubConn) Close() error {
	close(c.done)
	return nil
}
func (c *stubConn) Sequence() uint64 { return 0 }
func (c *stubConn) Done() <-chan struct{} {
	return c.done
}
func (c *stubConn) AddOnClose(func()) {}
func (c *stubConn) NewGetRequest(ctx context.Context, path string, opts ...message.Option) (*pool.Message, error) {
	return nil, nil
}

func (c *stubConn) NewObserveRequest(ctx context.Context, path string, opts ...message.Option) (*pool.Message, error) {
	return nil, nil
}

func (c *stubConn) NewPutRequest(ctx context.Context, path string, contentFormat message.MediaType, payload io.ReadSeeker, opts ...message.Option) (*pool.Message, error) {
	return nil, nil
}

func (c *stubConn) NewPostRequest(ctx context.Context, path string, contentFormat message.MediaType, payload io.ReadSeeker, opts ...message.Option) (*pool.Message, error) {
	return nil, nil
}

func (c *stubConn) NewDeleteRequest(ctx context.Context, path string, opts ...message.Option) (*pool.Message, error) {
	return nil, nil
}

// stubResponseWriter records the response a handler sets, apart from anything
// written straight to the connection, and applies the request's No-Response
// option the way go-coap's writer does.
type stubResponseWriter struct {
	conn       *stubConn
	msg        *pool.Message
	resp       *pool.Message
	noResponse *uint32
}

func (w *stubResponseWriter) SetResponse(code codes.Code, contentFormat message.MediaType, d io.ReadSeeker, opts ...message.Option) error {
	if w.noResponse != nil {
		if err := noresponse.IsNoResponseCode(code, *w.noResponse); err != nil {
			return err
		}
	}
	resp := w.conn.AcquireMessage(context.Background())
	resp.SetCode(code)
	resp.SetContentFormat(contentFormat)
	resp.SetBody(d)
	w.resp = resp
	return nil
}

func (w *stubResponseWriter) Conn() mux.Conn { return w.conn }
func (w *stubResponseWriter) SetMessage(m *pool.Message) {
	w.msg = m
}
func (w *stubResponseWriter) Message() *pool.Message { return w.msg }

type stubAddr string

func (a stubAddr) Network() string { return "stub" }
func (a stubAddr) String() string  { return string(a) }

func TestNew(t *testing.T) {
	store := memory.New()
	cl := cluster.NewNoopCluster("test-node")
	stats := broker.NewStats()
	b := broker.NewBroker(store, cl, broker.WithLogger(slog.Default()), broker.WithStats(stats))
	defer b.Close()

	cfg := Config{
		Address:         ":5683",
		ShutdownTimeout: 5 * time.Second,
	}

	server := New(cfg, b, nil)

	if server == nil {
		t.Fatal("Expected non-nil server")
	}
	if server.config.Address != ":5683" {
		t.Errorf("Expected address :5683, got %s", server.config.Address)
	}
	if server.broker == nil {
		t.Error("Expected broker to be set")
	}
	if server.mux == nil {
		t.Error("Expected mux router to be set")
	}
}

func TestConfig_TLSConfig(t *testing.T) {
	cfg := Config{
		Address: ":5684",
		TLSConfig: &piondtls.Config{
			ClientAuth: piondtls.RequireAndVerifyClientCert,
		},
	}

	if cfg.TLSConfig == nil {
		t.Fatal("Expected TLSConfig to be set")
	}
	if cfg.TLSConfig.ClientAuth != piondtls.RequireAndVerifyClientCert {
		t.Errorf("Expected RequireAndVerifyClientCert, got %v", cfg.TLSConfig.ClientAuth)
	}
}

const testTopicPath = "/test/topic"

func newTestBroker(t *testing.T) *broker.Broker {
	t.Helper()
	b := broker.NewBroker(memory.New(), cluster.NewNoopCluster("test-node"), broker.WithLogger(slog.Default()), broker.WithStats(broker.NewStats()))
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func newRequest(path string, body []byte) *mux.Message {
	msg := pool.NewMessage(context.Background())
	msg.MustSetPath(path)
	if body != nil {
		msg.SetBody(bytes.NewReader(body))
	}
	return &mux.Message{Message: msg}
}

// serveStub runs h and returns the response it set. A handler must set its
// reply on the writer: a message written straight to the connection is not
// paired with the request, so the client never matches it.
func serveStub(t *testing.T, w *stubResponseWriter, h func(mux.ResponseWriter, *mux.Message), req *mux.Message) *pool.Message {
	t.Helper()
	h(w, req)
	require.Nil(t, w.conn.written, "handler wrote to the connection instead of setting the response")
	return w.resp
}

func requireResponse(t *testing.T, resp *pool.Message, code codes.Code, body string) {
	t.Helper()
	require.NotNil(t, resp, "expected a response")
	assert.Equal(t, code, resp.Code())
	got, err := resp.ReadBody()
	require.NoError(t, err)
	assert.Equal(t, body, string(got))
}

func TestHandleHealth(t *testing.T) {
	server := New(Config{}, newTestBroker(t), slog.Default())
	w := &stubResponseWriter{conn: newStubConn()}

	resp := serveStub(t, w, server.handleHealth, newRequest("/health", nil))

	requireResponse(t, resp, codes.Content, "healthy")
}

func TestHandlePublish(t *testing.T) {
	server := New(Config{}, newTestBroker(t), slog.Default())

	cases := []struct {
		name     string
		path     string
		body     []byte
		wantCode codes.Code
		wantBody string
	}{
		{name: "legacy path/missing topic", path: "/mqtt/publish", wantCode: codes.BadRequest, wantBody: "topic is required in path"},
		{name: "legacy path/ok", path: "/mqtt/publish/test/topic", body: []byte("payload"), wantCode: codes.Changed, wantBody: "ok"},
		{name: "topic path/ok", path: testTopicPath, body: []byte("payload"), wantCode: codes.Changed, wantBody: "ok"},
		{name: "reserved mqtt path", path: "/mqtt/other", body: []byte("payload"), wantCode: codes.BadRequest, wantBody: "invalid path"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := &stubResponseWriter{conn: newStubConn()}

			resp := serveStub(t, w, server.handlePublish, newRequest(tc.path, tc.body))

			requireResponse(t, resp, tc.wantCode, tc.wantBody)
		})
	}
}

type failingQueueManager struct {
	corebroker.QueueManager
	err error
}

func (q *failingQueueManager) Start(context.Context) error { return nil }
func (q *failingQueueManager) Stop() error                 { return nil }
func (q *failingQueueManager) Publish(context.Context, *coremessage.Envelope) error {
	return q.err
}

// The reply to an unauthenticated UDP peer must not carry broker internals;
// the cause belongs in the server log.
func TestHandlePublishHidesPublishError(t *testing.T) {
	b := newTestBroker(t)
	require.NoError(t, b.SetQueueManager(&failingQueueManager{err: errors.New("append to /var/lib/fluxmq/queues/orders: disk full")}))
	var logs bytes.Buffer
	server := New(Config{}, b, slog.New(slog.NewTextHandler(&logs, nil)))
	w := &stubResponseWriter{conn: newStubConn()}

	resp := serveStub(t, w, server.handlePublish, newRequest("/$queue/orders", []byte("payload")))

	requireResponse(t, resp, codes.InternalServerError, "publish failed")
	assert.Contains(t, logs.String(), "disk full")
}

// A client may decline a class of responses with the No-Response option
// (RFC 7967). Honouring that is not a server error.
func TestSendResponseHonoursNoResponse(t *testing.T) {
	cases := []struct {
		name       string
		noResponse uint32
		wantResp   bool
	}{
		{name: "suppress 2xx/health reply dropped", noResponse: 2, wantResp: false},
		{name: "suppress 4xx/health reply sent", noResponse: 8, wantResp: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))
			server := New(Config{}, newTestBroker(t), logger)
			w := &stubResponseWriter{conn: newStubConn(), noResponse: &tc.noResponse}

			resp := serveStub(t, w, server.handleHealth, newRequest("/health", nil))

			assert.Equal(t, tc.wantResp, resp != nil)
			assert.Empty(t, logs.String())
		})
	}
}

// protocolRecorder records the protocol each publish was authorized for; a
// publish authorized through plain CanPublish records an empty protocol.
type protocolRecorder struct {
	protocols []string
}

func (r *protocolRecorder) CanPublish(context.Context, string, string) bool {
	r.protocols = append(r.protocols, "")
	return true
}

func (r *protocolRecorder) CanSubscribe(context.Context, string, string) bool { return true }

func (r *protocolRecorder) CanPublishForProtocol(_ context.Context, _, _, protocol string) bool {
	r.protocols = append(r.protocols, protocol)
	return true
}

// The CoAP bridge publishes through the MQTT broker and its MQTT authorizer,
// but the authorizer must be told the request came over CoAP.
func TestHandlePublishIsAuthorizedAsCoAP(t *testing.T) {
	b := newTestBroker(t)
	authz := &protocolRecorder{}
	b.SetAuthEngine(corebroker.NewAuthEngine(nil, authz))
	server := New(Config{}, b, slog.Default())
	w := &stubResponseWriter{conn: newStubConn()}

	resp := serveStub(t, w, server.handlePublish, newRequest(testTopicPath, []byte("payload")))

	requireResponse(t, resp, codes.Changed, "ok")
	assert.Equal(t, []string{corebroker.HookProtocolCoAP}, authz.protocols)
}

func TestHandlePublishUsesHookTopic(t *testing.T) {
	aliasTopic := "m/d1/c/ch1/messages"
	canonicalTopic := "m/26ad5c3f-cd91-4ff0-9685-0c3115643174/c/cdc8f55f-0c54-4a9f-b4aa-8c69d4a8ce15/messages"
	b := newTestBroker(t)
	b.SetAuthEngine(corebroker.NewAuthEngine(nil, nil))
	b.SetBlockingHooks(corebroker.NewBlockingHookEngine(&normalizingHookProvider{
		aliasTopic:     aliasTopic,
		canonicalTopic: canonicalTopic,
	}, corebroker.HookFailDeny, nil, nil, nil))
	hook := &publishHook{}
	b.SetEventHook(hook)
	server := New(Config{}, b, slog.Default())
	w := &stubResponseWriter{conn: newStubConn()}

	resp := serveStub(t, w, server.handlePublish, newRequest("/mqtt/publish/"+aliasTopic, []byte("payload")))

	requireResponse(t, resp, codes.Changed, "ok")
	assert.Equal(t, canonicalTopic, hook.topic)
	assert.Equal(t, []byte("payload"), hook.payload)
}

func TestBuildPublishMessage(t *testing.T) {
	t.Run("with external id and content type", func(t *testing.T) {
		msg := buildPublishMessage("m/d1/c/c1/test", []byte("payload"), "coap:1.2.3.4:5683", "ext-7", "application/senml+json")
		require.NotNil(t, msg)
		assert.Equal(t, "m/d1/c/c1/test", msg.Topic)
		assert.Equal(t, []byte("payload"), msg.PayloadBytes())
		assert.Equal(t, byte(0), msg.BrokerMeta.Delivery.QoS)
		assert.False(t, msg.BrokerMeta.Delivery.Retain)
		assert.Equal(t, "coap:1.2.3.4:5683", msg.BrokerMeta.Source.ClientID)
		assert.Equal(t, "application/senml+json", msg.PublisherMeta.ContentType)
		assert.Equal(t, coremessage.ProtocolCoAP, msg.BrokerMeta.Source.Protocol)
		assert.Equal(t, "ext-7", msg.BrokerMeta.Source.ExternalID)
	})

	t.Run("omits external id when empty", func(t *testing.T) {
		msg := buildPublishMessage("topic", []byte("p"), "client", "", "")
		require.NotNil(t, msg)
		assert.Equal(t, coremessage.ProtocolCoAP, msg.BrokerMeta.Source.Protocol)
		assert.Empty(t, msg.BrokerMeta.Source.ExternalID)
	})
}
