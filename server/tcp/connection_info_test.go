// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package tcp

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	fluxbroker "github.com/absmach/fluxmq/broker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// connectionInfoRecorder accepts every client and records the connection info
// the transport put on the authentication context.
type connectionInfoRecorder struct {
	seen chan fluxbroker.ConnectionInfo
}

func (r *connectionInfoRecorder) Authenticate(ctx context.Context, _, _, _ string) (*fluxbroker.AuthnResult, error) {
	info, _ := fluxbroker.ConnectionInfoFrom(ctx)
	r.seen <- info
	return &fluxbroker.AuthnResult{Authenticated: true}, nil
}

func TestAuthenticatorReceivesConnectionInfo(t *testing.T) {
	certs := GenerateTestCerts(t)

	cases := []struct {
		name          string
		clientAuth    tls.ClientAuthType
		useTLS        bool
		useClientCert bool
		wantTLS       bool
		wantCN        string
	}{
		{name: "plain", wantTLS: false},
		{name: "tls/no-client-certificate", useTLS: true, clientAuth: tls.NoClientCert, wantTLS: true},
		{name: "tls/unverified-client-certificate", useTLS: true, clientAuth: tls.RequireAnyClientCert, useClientCert: true, wantTLS: true},
		{name: "tls/verified-client-certificate", useTLS: true, clientAuth: tls.RequireAndVerifyClientCert, useClientCert: true, wantTLS: true, wantCN: "test-client"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := &connectionInfoRecorder{seen: make(chan fluxbroker.ConnectionInfo, 1)}
			b := newTestBroker(t)
			b.SetAuthEngine(fluxbroker.NewAuthEngine(recorder, nil))
			server := New(Config{Listener: "mqtt.tcp.test", ReadTimeout: 5 * time.Second}, b)

			serverConn, clientConn := net.Pipe()
			var client net.Conn = clientConn
			if tc.useTLS {
				tlsClientCfg := LoadClientTLSConfig(t, certs, tc.useClientCert)
				tlsClientCfg.ServerName = hostLocalhost
				tlsClient := tls.Client(clientConn, tlsClientCfg)
				runHandleConnection(server, tls.Server(serverConn, LoadServerTLSConfig(t, certs, tc.clientAuth)))
				require.NoError(t, tlsHandshakeWithTimeout(tlsClient, 2*time.Second))
				client = tlsClient
			} else {
				runHandleConnection(server, serverConn)
			}

			mqttHandshake(t, client)
			// Closing the pipe, not the TLS client, keeps close_notify from
			// blocking on a peer that has stopped reading.
			_ = clientConn.Close()
			waitForConnections(t, server)

			var info fluxbroker.ConnectionInfo
			select {
			case info = <-recorder.seen:
			default:
				t.Fatal("authenticator was not called")
			}
			assert.Equal(t, "mqtt.tcp.test", info.Listener)
			assert.Equal(t, tc.wantTLS, info.TLS)
			if tc.wantCN == "" {
				assert.Nil(t, info.ClientCertificate)
				return
			}
			require.NotNil(t, info.ClientCertificate)
			assert.Equal(t, tc.wantCN, info.ClientCertificate.CommonName)
			assert.Equal(t, "03", info.ClientCertificate.SerialNumber)
			assert.Len(t, info.ClientCertificate.SHA256Fingerprint, 64)
		})
	}
}
