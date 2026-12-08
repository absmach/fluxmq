// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testCAName = "Device CA"
	testTenant = "tenant"
)

func TestNewConnectionInfo(t *testing.T) {
	const listener = "mqtt.tcp.v5"
	leaf := &x509.Certificate{
		Raw:          []byte("leaf-der"),
		SerialNumber: big.NewInt(0x04abcdef),
		Subject:      pkix.Name{CommonName: "device-1", Organization: []string{"tenant-a"}},
		Issuer:       pkix.Name{CommonName: testCAName},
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

func TestConnectionInfoPreservesCertificateNamesAndZeroSerial(t *testing.T) {
	commonName := asn1.ObjectIdentifier{2, 5, 4, 3}
	organization := asn1.ObjectIdentifier{2, 5, 4, 10}
	unit := asn1.ObjectIdentifier{2, 5, 4, 11}
	subject, err := asn1.Marshal(pkix.RDNSequence{
		{{Type: commonName, Value: "device"}, {Type: unit, Value: "devices"}},
		{{Type: organization, Value: testTenant}},
	})
	require.NoError(t, err)
	issuer, err := asn1.Marshal(pkix.RDNSequence{
		{{Type: commonName, Value: testCAName}},
		{{Type: organization, Value: testTenant}, {Type: unit, Value: "identity"}},
	})
	require.NoError(t, err)

	leaf := &x509.Certificate{
		RawSubject:   subject,
		RawIssuer:    issuer,
		SerialNumber: big.NewInt(0),
		Subject:      pkix.Name{CommonName: "device", Organization: []string{testTenant}, OrganizationalUnit: []string{"devices"}},
		Issuer:       pkix.Name{CommonName: testCAName, Organization: []string{testTenant}, OrganizationalUnit: []string{"identity"}},
	}
	info := NewConnectionInfo("mqtt.tcp.tls", &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf}}})
	require.NotNil(t, info.ClientCertificate)
	assert.Equal(t, "O=tenant,CN=device+OU=devices", info.ClientCertificate.Subject)
	assert.Equal(t, "O=tenant+OU=identity,CN=Device CA", info.ClientCertificate.Issuer)
	assert.Equal(t, "00", info.ClientCertificate.SerialNumber)
}

func TestConnectionInfoContext(t *testing.T) {
	_, ok := ConnectionInfoFrom(context.Background())
	assert.False(t, ok, "a context without connection info must report none")

	info := ConnectionInfo{Listener: "mqtt.websocket.tls", TLS: true}
	got, ok := ConnectionInfoFrom(WithConnectionInfo(context.Background(), info))
	require.True(t, ok)
	assert.Equal(t, info, got)
}
