// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package coap

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/mux"
	"github.com/plgd-dev/go-coap/v3/udp"
	udpclient "github.com/plgd-dev/go-coap/v3/udp/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const udpRequestTimeout = 2 * time.Second

// The client matches replies by token, so a reply that does not echo the
// request token never completes the request, and over UDP a confirmable
// request needs the reply piggybacked on its ACK.
func TestUDPRequestsGetMatchedResponses(t *testing.T) {
	cc := startUDPServer(t, New(Config{}, newTestBroker(t), slog.Default()))

	cases := []struct {
		name     string
		msgType  message.Type
		code     codes.Code
		path     string
		body     []byte
		wantCode codes.Code
		wantBody string
	}{
		{name: "health/con/get", msgType: message.Confirmable, code: codes.GET, path: "/health", wantCode: codes.Content, wantBody: "healthy"},
		{name: "publish/con/post", msgType: message.Confirmable, code: codes.POST, path: testTopicPath, body: []byte("payload"), wantCode: codes.Changed, wantBody: "ok"},
		{name: "publish/con/post/missing topic", msgType: message.Confirmable, code: codes.POST, path: "/mqtt/publish", body: []byte("payload"), wantCode: codes.BadRequest, wantBody: "topic is required in path"},
		{name: "publish/non/post", msgType: message.NonConfirmable, code: codes.POST, path: testTopicPath, body: []byte("payload"), wantCode: codes.Changed, wantBody: "ok"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := doUDP(t, cc, tc.msgType, tc.code, tc.path, tc.body)

			assert.Equal(t, tc.wantCode, resp.Code())
			body, err := resp.ReadBody()
			require.NoError(t, err)
			assert.Equal(t, tc.wantBody, string(body))
		})
	}
}

// A panicking handler must still answer a confirmable request; an empty ACK
// alone leaves the client waiting for a separate response that never comes.
func TestUDPPanickingHandlerRepliesInternalError(t *testing.T) {
	server := New(Config{}, newTestBroker(t), slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, server.mux.Handle("/panic", mux.HandlerFunc(server.guarded(func(mux.ResponseWriter, *mux.Message) {
		panic("boom")
	}))))
	cc := startUDPServer(t, server)

	resp := doUDP(t, cc, message.Confirmable, codes.GET, "/panic", nil)

	assert.Equal(t, codes.InternalServerError, resp.Code())
	body, err := resp.ReadBody()
	require.NoError(t, err)
	assert.Equal(t, "internal error", string(body))
}

// startUDPServer runs server on a free local port until the test ends and
// returns a client connected to it once it answers.
func startUDPServer(t *testing.T, server *Server) *udpclient.Conn {
	t.Helper()
	server.config.Address = freeUDPAddr(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- server.Listen(ctx) }()
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-done, "listen")
	})

	cc, err := udp.Dial(server.config.Address)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cc.Close() })

	waitUDPReady(t, cc, done)
	return cc
}

// waitUDPReady retries a health check until the listener, which starts
// asynchronously, answers. It fails at once if Listen returns first.
func waitUDPReady(t *testing.T, cc *udpclient.Conn, done chan error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case err := <-done:
			done <- err // leave it for the cleanup
			require.FailNow(t, "listener stopped before answering", "listen: %v", err)
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_, err := cc.Get(ctx, "/health")
		cancel()
		if err == nil {
			return
		}
		require.True(t, time.Now().Before(deadline), "listener never answered: %v", err)
	}
}

func doUDP(t *testing.T, cc *udpclient.Conn, msgType message.Type, code codes.Code, path string, body []byte) *pool.Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), udpRequestTimeout)
	t.Cleanup(cancel)

	var req *pool.Message
	var err error
	switch code {
	case codes.POST:
		req, err = cc.NewPostRequest(ctx, path, message.TextPlain, bytes.NewReader(body))
	default:
		req, err = cc.NewGetRequest(ctx, path)
	}
	require.NoError(t, err)
	t.Cleanup(func() { cc.ReleaseMessage(req) })
	req.SetType(msgType)

	resp, err := cc.Do(req)
	require.NoError(t, err, "no matched response")
	return resp
}

func freeUDPAddr(t *testing.T) string {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := pc.LocalAddr().String()
	require.NoError(t, pc.Close())
	return addr
}
