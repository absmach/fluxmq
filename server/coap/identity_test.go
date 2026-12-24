// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package coap

import (
	"context"
	"io"
	"log/slog"
	"testing"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/mqtt/broker"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	allowedUser = "allowed"
	deniedUser  = "denied"
)

// usernameAuth resolves every user to an identity of the same name and lets
// only allowedUser publish and subscribe.
type usernameAuth struct{}

func (usernameAuth) Authenticate(_ context.Context, _, username, _ string) (*corebroker.AuthnResult, error) {
	return &corebroker.AuthnResult{Authenticated: true, ID: username}, nil
}

func (usernameAuth) CanPublish(_ context.Context, id, _ string) bool { return id == allowedUser }

func (usernameAuth) CanSubscribe(_ context.Context, id, _ string) bool { return id == allowedUser }

// interleavedLogin authenticates another user under the same client ID while a
// request is between its own authentication and its authorization.
type interleavedLogin struct {
	broker *broker.Broker
	user   string
}

func (h *interleavedLogin) HandleHook(ctx context.Context, req corebroker.BlockingHookRequest) (corebroker.BlockingHookResult, error) {
	_, _, err := h.broker.Authenticate(ctx, req.ClientID, h.user, "secret")
	return corebroker.BlockingHookResult{Allowed: true}, err
}

func TestRequestsAreAuthorizedByTheirOwnIdentity(t *testing.T) {
	cases := []struct {
		name        string
		user        string
		other       string
		wantPublish codes.Code
		wantRead    codes.Code
	}{
		{
			name: "denied user stays denied while allowed user logs in",
			user: deniedUser, other: allowedUser,
			wantPublish: codes.Forbidden, wantRead: codes.Forbidden,
		},
		{
			name: "allowed user stays allowed while denied user logs in",
			user: allowedUser, other: deniedUser,
			wantPublish: codes.Changed, wantRead: codes.NotFound,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newTestBroker(t)
			b.SetAuthEngine(corebroker.NewAuthEngine(usernameAuth{}, usernameAuth{}))
			b.SetBlockingHooks(corebroker.NewBlockingHookEngine(
				&interleavedLogin{broker: b, user: tc.other}, corebroker.HookFailDeny, nil, nil, nil))
			server := New(Config{}, b, slog.New(slog.NewTextHandler(io.Discard, nil)))
			request := func() *mux.Message {
				r := newRequest("/plant/line", []byte("payload"))
				for _, query := range []string{"client_id=gateway", "username=" + tc.user, "password=secret"} {
					r.AddOptionString(message.URIQuery, query)
				}
				return r
			}

			resp := serveStub(t, &stubResponseWriter{conn: newStubConn()}, server.handlePublish, request())
			require.NotNil(t, resp)
			assert.Equal(t, tc.wantPublish, resp.Code())

			resp = serveStub(t, &stubResponseWriter{conn: newStubConn()}, server.handleRead, request())
			require.NotNil(t, resp)
			assert.Equal(t, tc.wantRead, resp.Code())
		})
	}
}
