// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewConnectionInfo(t *testing.T) {
	const listener = "mqtt.tcp.v5"
	leaf := &x509.Certificate{
		Raw:          []byte("leaf-der"),
		SerialNumber: big.NewInt(0x04abcdef),
		Subject:      pkix.Name{CommonName: "device-1", Organization: []string{"tenant-a"}},
		Issuer:       pkix.Name{CommonName: "Device CA"},
	}
	digest := sha256.Sum256(leaf.Raw)
	verifiedLeaf := &ClientCertificate{
		CommonName:        "device-1",
		Subject:           "CN=device-1,O=tenant-a",
		Issuer:            "CN=Device CA",
		SerialNumber:      "04abcdef",
		SHA256Fingerprint: hex.EncodeToString(digest[:]),
	}

	cases := []struct {
		name  string
		state *tls.ConnectionState
		want  ConnectionInfo
	}{
		{
			name: "plain",
			want: ConnectionInfo{Listener: listener},
		},
		{
			name:  "tls/no-client-certificate",
			state: &tls.ConnectionState{},
			want:  ConnectionInfo{Listener: listener, TLS: true},
		},
		{
			name:  "tls/presented-but-unverified-certificate",
			state: &tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf}},
			want:  ConnectionInfo{Listener: listener, TLS: true},
		},
		{
			name: "tls/verified-certificate",
			state: &tls.ConnectionState{
				PeerCertificates: []*x509.Certificate{leaf},
				VerifiedChains:   [][]*x509.Certificate{{leaf, {Raw: []byte("ca-der")}}},
			},
			want: ConnectionInfo{Listener: listener, TLS: true, ClientCertificate: verifiedLeaf},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, NewConnectionInfo(listener, tc.state))
		})
	}
}

func TestConnectionInfoContext(t *testing.T) {
	_, ok := ConnectionInfoFrom(context.Background())
	assert.False(t, ok, "a context without connection info must report none")

	info := ConnectionInfo{Listener: "mqtt.websocket.tls", TLS: true}
	got, ok := ConnectionInfoFrom(WithConnectionInfo(context.Background(), info))
	require.True(t, ok)
	assert.Equal(t, info, got)
}
