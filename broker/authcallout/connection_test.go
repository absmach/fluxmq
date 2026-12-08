// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package authcallout

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"connectrpc.com/connect"
	"github.com/absmach/fluxmq/broker"
	authv1 "github.com/absmach/fluxmq/pkg/proto/auth/v1"
	"github.com/absmach/fluxmq/pkg/proto/auth/v1/authv1connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

var testClientCertificate = &broker.ClientCertificate{
	CommonName:        "device-1",
	Subject:           "CN=device-1,O=tenant-a",
	Issuer:            "CN=Device CA",
	SerialNumber:      "abcdef",
	SHA256Fingerprint: "0f1e",
}

// connectionCases are the connection facts a transport may record, keyed by
// how the callout must encode them.
var connectionCases = []struct {
	name     string
	ctx      context.Context
	wantJSON string
	wantGRPC *authv1.ConnectionInfo
}{
	{
		name:     "no-connection-info",
		ctx:      context.Background(),
		wantJSON: "",
	},
	{
		name:     "tls/no-client-certificate",
		ctx:      broker.WithConnectionInfo(context.Background(), broker.ConnectionInfo{Listener: "mqtt.websocket.tls", TLS: true}),
		wantJSON: `{"listener":"mqtt.websocket.tls","tls":true}`,
		wantGRPC: &authv1.ConnectionInfo{Listener: "mqtt.websocket.tls", Tls: true},
	},
	{
		name: "tls/verified-client-certificate",
		ctx: broker.WithConnectionInfo(context.Background(), broker.ConnectionInfo{
			Listener: "mqtt.tcp.mtls", TLS: true, ClientCertificate: testClientCertificate,
		}),
		wantJSON: `{"listener":"mqtt.tcp.mtls","tls":true,"client_certificate":{` +
			`"common_name":"device-1","subject":"CN=device-1,O=tenant-a","issuer":"CN=Device CA",` +
			`"serial_number":"abcdef","sha256_fingerprint":"0f1e"}}`,
		wantGRPC: &authv1.ConnectionInfo{
			Listener: "mqtt.tcp.mtls",
			Tls:      true,
			ClientCertificate: &authv1.ClientCertificate{
				CommonName:        "device-1",
				Subject:           "CN=device-1,O=tenant-a",
				Issuer:            "CN=Device CA",
				SerialNumber:      "abcdef",
				Sha256Fingerprint: "0f1e",
			},
		},
	},
}

func TestHTTPClientAuthenticateSendsConnection(t *testing.T) {
	for _, tc := range connectionCases {
		t.Run(tc.name, func(t *testing.T) {
			var body map[string]json.RawMessage
			srv := newHTTPTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"authenticated":true}`))
			}, nil)
			client := NewHTTPClient(srv.Client(), srv.URL, WithLogger(discardLogger()))

			_, err := client.Authenticate(tc.ctx, "client-1", "user", "pass")
			require.NoError(t, err)

			connection, ok := body["connection"]
			if tc.wantJSON == "" {
				assert.False(t, ok, "connection must be omitted when the transport recorded none")
				return
			}
			require.True(t, ok)
			assert.JSONEq(t, tc.wantJSON, string(connection))
		})
	}
}

type recordingAuthServer struct {
	authv1connect.UnimplementedAuthServiceHandler
	seen chan *authv1.AuthnReq
}

func (r *recordingAuthServer) Authenticate(_ context.Context, req *connect.Request[authv1.AuthnReq]) (*connect.Response[authv1.AuthnRes], error) {
	r.seen <- req.Msg
	return connect.NewResponse(&authv1.AuthnRes{Authenticated: true}), nil
}

func TestGRPCClientAuthenticateSendsConnection(t *testing.T) {
	for _, tc := range connectionCases {
		t.Run(tc.name, func(t *testing.T) {
			server := &recordingAuthServer{seen: make(chan *authv1.AuthnReq, 1)}
			_, client := startTestServer(t, server)

			_, err := client.Authenticate(tc.ctx, "client-1", "user", "pass")
			require.NoError(t, err)

			got := (<-server.seen).GetConnection()
			assert.True(t, proto.Equal(tc.wantGRPC, got), "want %v, got %v", tc.wantGRPC, got)
		})
	}
}
