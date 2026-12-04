// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package authcallout

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"

	"connectrpc.com/connect"
	"github.com/absmach/fluxmq/broker"
	authv1 "github.com/absmach/fluxmq/pkg/proto/auth/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testSharedFilter = "$share/g1/m/ws/c/ch"
	testPublishTopic = "m/ws/c/ch"
)

// recordingAuthzServer allows every authorization and keeps each request.
type recordingAuthzServer struct {
	fakeAuthServer
	mu   sync.Mutex
	reqs []*authv1.AuthzReq
}

func (r *recordingAuthzServer) Authorize(_ context.Context, req *connect.Request[authv1.AuthzReq]) (*connect.Response[authv1.AuthzRes], error) {
	r.mu.Lock()
	r.reqs = append(r.reqs, req.Msg)
	r.mu.Unlock()
	return connect.NewResponse(&authv1.AuthzRes{Authorized: true}), nil
}

func (r *recordingAuthzServer) last(t *testing.T) *authv1.AuthzReq {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotEmpty(t, r.reqs, "authorizer was never called")
	return r.reqs[len(r.reqs)-1]
}

// authzCall is one authorization a callout client makes. The topic is sent as
// given: a shared filter keeps its prefix, and the protocol tells the
// authorizer whether that prefix means anything.
type authzCall struct {
	name      string
	client    Protocol
	call      func(ctx context.Context, a broker.Authorizer) bool
	wantTopic string
	wantProto Protocol
}

func authzCalls() []authzCall {
	subscribeShared := func(ctx context.Context, a broker.Authorizer) bool {
		return a.CanSubscribe(ctx, testExternalID, testSharedFilter)
	}
	publish := func(ctx context.Context, a broker.Authorizer) bool {
		return a.CanPublish(ctx, testExternalID, testPublishTopic)
	}
	publishOver := func(protocol string) func(context.Context, broker.Authorizer) bool {
		return func(ctx context.Context, a broker.Authorizer) bool {
			pa, ok := a.(broker.ProtocolPublishAuthorizer)
			if !ok {
				return false
			}
			return pa.CanPublishForProtocol(ctx, testExternalID, testPublishTopic, protocol)
		}
	}
	return []authzCall{
		{name: "subscribe/mqtt/shared filter", client: ProtocolMQTT, call: subscribeShared, wantTopic: testSharedFilter, wantProto: ProtocolMQTT},
		{name: "subscribe/amqp 1.0/literal name", client: ProtocolAMQP10, call: subscribeShared, wantTopic: testSharedFilter, wantProto: ProtocolAMQP10},
		{name: "subscribe/amqp 0.9.1/literal name", client: ProtocolAMQP091, call: subscribeShared, wantTopic: testSharedFilter, wantProto: ProtocolAMQP091},
		{name: "subscribe/unspecified", client: ProtocolUnspecified, call: subscribeShared, wantTopic: testSharedFilter, wantProto: ProtocolUnspecified},
		{name: "publish/mqtt", client: ProtocolMQTT, call: publish, wantTopic: testPublishTopic, wantProto: ProtocolMQTT},
		{name: "publish/http over mqtt client", client: ProtocolMQTT, call: publishOver(broker.HookProtocolHTTP), wantTopic: testPublishTopic, wantProto: ProtocolHTTP},
		{name: "publish/coap over mqtt client", client: ProtocolMQTT, call: publishOver(broker.HookProtocolCoAP), wantTopic: testPublishTopic, wantProto: ProtocolCoAP},
		{name: "publish/unknown protocol name", client: ProtocolMQTT, call: publishOver("carrier-pigeon"), wantTopic: testPublishTopic, wantProto: ProtocolUnspecified},
	}
}

func TestGRPCClientAuthorizeSendsProtocol(t *testing.T) {
	for _, tc := range authzCalls() {
		t.Run(tc.name, func(t *testing.T) {
			server := &recordingAuthzServer{}
			srv, _ := startTestServer(t, server)
			client := NewGRPCClient(srv.Client(), srv.URL, WithLogger(discardLogger()), WithProtocol(tc.client))

			require.True(t, tc.call(context.Background(), client))

			req := server.last(t)
			assert.Equal(t, testExternalID, req.GetExternalId())
			assert.Equal(t, tc.wantTopic, req.GetTopic())
			assert.Equal(t, tc.wantProto, req.GetProtocol())
		})
	}
}

func TestHTTPClientAuthorizeSendsProtocol(t *testing.T) {
	for _, tc := range authzCalls() {
		t.Run(tc.name, func(t *testing.T) {
			var body map[string]any
			srv := newHTTPTestServer(t, nil, func(w http.ResponseWriter, r *http.Request) {
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				w.Header().Set("Content-Type", "application/json")
				assert.NoError(t, json.NewEncoder(w).Encode(authzResponse{Authorized: true}))
			})
			client := NewHTTPClient(srv.Client(), srv.URL, WithLogger(discardLogger()), WithProtocol(tc.client))

			require.True(t, tc.call(context.Background(), client))

			assert.Equal(t, testExternalID, body["external_id"])
			assert.Equal(t, tc.wantTopic, body["topic"])
			protocol, present := body["protocol"]
			if tc.wantProto == ProtocolUnspecified {
				assert.False(t, present, "an unspecified protocol must be omitted, got %v", protocol)
				return
			}
			assert.Equal(t, protocolToString(tc.wantProto), protocol)
		})
	}
}

func TestHTTPClientProtocolNamesForBridges(t *testing.T) {
	assert.Equal(t, "http", protocolToString(ProtocolHTTP))
	assert.Equal(t, "coap", protocolToString(ProtocolCoAP))
}
