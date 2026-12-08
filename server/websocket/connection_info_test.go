// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"bytes"
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	fluxbroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/mqtt/broker"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	"github.com/absmach/fluxmq/server/tcp"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type connectionInfoRecorder struct {
	seen chan fluxbroker.ConnectionInfo
}

func (r *connectionInfoRecorder) Authenticate(ctx context.Context, _, _, _ string) (*fluxbroker.AuthnResult, error) {
	info, _ := fluxbroker.ConnectionInfoFrom(ctx)
	r.seen <- info
	return &fluxbroker.AuthnResult{Authenticated: true}, nil
}

func TestWSAuthenticatorReceivesConnectionInfo(t *testing.T) {
	certs := tcp.GenerateTestCerts(t)

	cases := []struct {
		name          string
		useTLS        bool
		useClientCert bool
		wantCN        string
	}{
		{name: "plain"},
		{name: "tls/no-client-certificate", useTLS: true},
		{name: "tls/verified-client-certificate", useTLS: true, useClientCert: true, wantCN: "test-client"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := &connectionInfoRecorder{seen: make(chan fluxbroker.ConnectionInfo, 1)}
			b := broker.NewBroker(nil, nil)
			t.Cleanup(func() { b.Close() }) //nolint:errcheck // best-effort teardown
			b.SetAuthEngine(fluxbroker.NewAuthEngine(recorder, nil))
			s := New(Config{Path: defaultPath, Listener: "mqtt.websocket.test", ReadTimeout: 5 * time.Second}, b, nil)

			ts := httptest.NewUnstartedServer(http.HandlerFunc(s.handleWebSocket))
			dialer := *websocket.DefaultDialer
			scheme := "ws://"
			if tc.useTLS {
				ts.TLS = tcp.LoadServerTLSConfig(t, certs, tls.VerifyClientCertIfGiven)
				ts.StartTLS()
				dialer.TLSClientConfig = tcp.LoadClientTLSConfig(t, certs, tc.useClientCert)
				scheme = "wss://"
			} else {
				ts.Start()
			}
			t.Cleanup(ts.Close)

			conn, _, err := dialer.Dial(scheme+ts.Listener.Addr().String()+defaultPath, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() }) //nolint:errcheck // best-effort teardown
			sendConnect(t, conn)

			var info fluxbroker.ConnectionInfo
			select {
			case info = <-recorder.seen:
			case <-time.After(5 * time.Second):
				t.Fatal("authenticator was not called")
			}
			assert.Equal(t, "mqtt.websocket.test", info.Listener)
			assert.Equal(t, tc.useTLS, info.TLS)
			if tc.wantCN == "" {
				assert.Nil(t, info.ClientCertificate)
				return
			}
			require.NotNil(t, info.ClientCertificate)
			assert.Equal(t, tc.wantCN, info.ClientCertificate.CommonName)
		})
	}
}

func sendConnect(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	connect := &v3.Connect{
		FixedHeader:     v3.FixedHeader{PacketType: v3.ConnectType},
		ProtocolName:    "MQTT",
		ProtocolVersion: 4,
		CleanSession:    true,
		ClientID:        "ws-connection-info",
	}
	var buf bytes.Buffer
	require.NoError(t, connect.Pack(&buf))
	require.NoError(t, conn.WriteMessage(websocket.BinaryMessage, buf.Bytes()))
}
