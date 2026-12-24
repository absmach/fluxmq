// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	corebroker "github.com/absmach/fluxmq/broker"
	mqttbroker "github.com/absmach/fluxmq/mqtt/broker"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const writerUser = "writer"

// usernameAuth resolves every user to an identity of the same name and lets
// only writerUser publish.
type usernameAuth struct{}

func (usernameAuth) Authenticate(_ context.Context, _, username, _ string) (*corebroker.AuthnResult, error) {
	return &corebroker.AuthnResult{Authenticated: true, ID: username}, nil
}

func (usernameAuth) CanPublish(_ context.Context, id, _ string) bool { return id == writerUser }

func (usernameAuth) CanSubscribe(_ context.Context, id, _ string) bool { return id == writerUser }

// interleavedLogin authenticates another user under the same client ID while a
// publish is between its own authentication and its authorization.
type interleavedLogin struct {
	broker *mqttbroker.Broker
	user   string
}

func (h *interleavedLogin) HandleHook(ctx context.Context, req corebroker.BlockingHookRequest) (corebroker.BlockingHookResult, error) {
	_, _, err := h.broker.Authenticate(ctx, req.ClientID, h.user, "secret")
	return corebroker.BlockingHookResult{Allowed: true}, err
}

func TestPublishIsAuthorizedByRequestIdentity(t *testing.T) {
	cases := []struct {
		name     string
		user     string
		other    string
		wantCode int
	}{
		{name: "reader stays denied while writer logs in", user: "reader", other: writerUser, wantCode: http.StatusForbidden},
		{name: "writer stays allowed while reader logs in", user: writerUser, other: "reader", wantCode: http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := mqttbroker.NewBroker(memory.New(), nil)
			t.Cleanup(func() { b.Close() })
			b.SetAuthEngine(corebroker.NewAuthEngine(usernameAuth{}, usernameAuth{}))
			b.SetBlockingHooks(corebroker.NewBlockingHookEngine(
				&interleavedLogin{broker: b, user: tc.other}, corebroker.HookFailDeny, nil, nil, nil))
			srv := New(Config{}, b, slog.New(slog.NewTextHandler(io.Discard, nil)))
			req := httptest.NewRequest(http.MethodPost, "/publish", strings.NewReader(`{"topic":"plant/line","payload":"eA=="}`))
			req.SetBasicAuth(tc.user, "secret")
			req.Header.Set("X-FluxMQ-Client-ID", "gateway")
			rec := httptest.NewRecorder()

			srv.handlePublish(rec, req)

			require.Equal(t, tc.wantCode, rec.Code)
		})
	}
}

// The client ID of a request is chosen by its sender, so a request must not
// replace the identity recorded for a connected client of that ID.
func TestPublishKeepsConnectedClientIdentity(t *testing.T) {
	b := mqttbroker.NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() })
	b.SetAuthEngine(corebroker.NewAuthEngine(usernameAuth{}, usernameAuth{}))
	b.BindExternalID("gateway", "device-7")
	srv := New(Config{}, b, slog.New(slog.NewTextHandler(io.Discard, nil)))
	req := httptest.NewRequest(http.MethodPost, "/publish", strings.NewReader(`{"topic":"plant/line","payload":"eA=="}`))
	req.SetBasicAuth(writerUser, "secret")
	req.Header.Set("X-FluxMQ-Client-ID", "gateway")
	rec := httptest.NewRecorder()

	srv.handlePublish(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "device-7", b.ExternalID("gateway"))
}
