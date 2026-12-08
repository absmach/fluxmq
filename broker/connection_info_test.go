// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/hex"
	"math/big"
	"testing"
	"time"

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

func TestConnectionInfoRendersEveryAttributeValue(t *testing.T) {
	custom := asn1.ObjectIdentifier{1, 2, 3, 4}
	commonName := asn1.ObjectIdentifier{2, 5, 4, 3}
	sequence := asn1.RawValue{Tag: asn1.TagSequence, IsCompound: true, Bytes: []byte{0x02, 0x01, 0x05}}

	cases := []struct {
		name string
		attr pkix.AttributeTypeAndValue
		want string
	}{
		{"custom/utf8-string", pkix.AttributeTypeAndValue{Type: custom, Value: "tenant-a"}, "1.2.3.4=tenant-a"},
		{"custom/bmp-string", pkix.AttributeTypeAndValue{Type: custom, Value: asn1.RawValue{Tag: asn1.TagBMPString, Bytes: []byte{0, 'h', 0, 'i'}}}, "1.2.3.4=hi"},
		{"custom/general-string", pkix.AttributeTypeAndValue{Type: custom, Value: asn1.RawValue{Tag: asn1.TagGeneralString, Bytes: []byte("gen")}}, "1.2.3.4=#1b0367656e"},
		{"custom/universal-string", pkix.AttributeTypeAndValue{Type: custom, Value: asn1.RawValue{Tag: 28, Bytes: []byte{0, 0, 0, 'u'}}}, "1.2.3.4=#1c0400000075"},
		{"custom/integer", pkix.AttributeTypeAndValue{Type: custom, Value: 42}, "1.2.3.4=#02012a"},
		{"custom/sequence", pkix.AttributeTypeAndValue{Type: custom, Value: sequence}, "1.2.3.4=#3003020105"},
		{"common-name/sequence", pkix.AttributeTypeAndValue{Type: commonName, Value: sequence}, "CN=#3003020105"},
		{"common-name/escaped", pkix.AttributeTypeAndValue{Type: commonName, Value: "a,b+c"}, `CN=a\,b\+c`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cert := selfSignedWithSubject(t, pkix.Name{Organization: []string{testTenant}, ExtraNames: []pkix.AttributeTypeAndValue{tc.attr}})
			info := NewConnectionInfo("mqtt.tcp.tls", &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}})
			require.NotNil(t, info.ClientCertificate)
			assert.Equal(t, tc.want+",O="+testTenant, info.ClientCertificate.Subject)
		})
	}
}

// selfSignedWithSubject round-trips a certificate through crypto/x509, so the
// name reaches NewConnectionInfo exactly as a TLS handshake would deliver it.
func selfSignedWithSubject(t *testing.T, subject pkix.Name) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      subject,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return cert
}

func TestConnectionInfoContext(t *testing.T) {
	_, ok := ConnectionInfoFrom(context.Background())
	assert.False(t, ok, "a context without connection info must report none")

	info := ConnectionInfo{Listener: "mqtt.websocket.tls", TLS: true}
	got, ok := ConnectionInfoFrom(WithConnectionInfo(context.Background(), info))
	require.True(t, ok)
	assert.Equal(t, info, got)
}
