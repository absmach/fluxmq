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
)

// ClientCertificate describes the leaf certificate of a client certificate
// chain that the TLS stack verified during the handshake.
type ClientCertificate struct {
	// CommonName is the subject common name.
	CommonName string
	// Subject is the subject distinguished name in RFC 2253 form.
	Subject string
	// Issuer is the issuer distinguished name in RFC 2253 form.
	Issuer string
	// SerialNumber is the certificate serial number as lowercase hexadecimal,
	// two digits per byte of its big-endian magnitude, with zero encoded as "00".
	SerialNumber string
	// SHA256Fingerprint is the lowercase hexadecimal SHA-256 digest of the
	// DER-encoded certificate.
	SHA256Fingerprint string
}

// ConnectionInfo describes how a client reached the broker. Transports record
// it on the connection context with WithConnectionInfo, and an Authenticator
// reads it with ConnectionInfoFrom to base its decision on the listener or the
// client certificate as well as the credentials.
type ConnectionInfo struct {
	// Listener names the listener that accepted the connection by its
	// configuration path below server, e.g. "mqtt.tcp.mtls".
	Listener string
	// TLS reports whether the connection is TLS.
	TLS bool
	// ClientCertificate is the verified client certificate, nil when the
	// client presented none or the listener does not verify client
	// certificates.
	ClientCertificate *ClientCertificate
}

type connectionInfoKey struct{}

// NewConnectionInfo builds the connection info for a connection accepted by
// listener. state is nil for a connection without TLS. Only the leaf of a
// verified chain is reported: a certificate the client merely presented proves
// nothing about who the client is.
func NewConnectionInfo(listener string, state *tls.ConnectionState) ConnectionInfo {
	info := ConnectionInfo{Listener: listener, TLS: state != nil}
	if state != nil && len(state.VerifiedChains) > 0 && len(state.VerifiedChains[0]) > 0 {
		info.ClientCertificate = newClientCertificate(state.VerifiedChains[0][0])
	}
	return info
}

func newClientCertificate(cert *x509.Certificate) *ClientCertificate {
	fingerprint := sha256.Sum256(cert.Raw)
	clientCert := &ClientCertificate{
		CommonName:        cert.Subject.CommonName,
		Subject:           formatCertificateName(cert.RawSubject, cert.Subject),
		Issuer:            formatCertificateName(cert.RawIssuer, cert.Issuer),
		SHA256Fingerprint: hex.EncodeToString(fingerprint[:]),
	}
	if cert.SerialNumber != nil {
		clientCert.SerialNumber = hex.EncodeToString(cert.SerialNumber.Bytes())
		if clientCert.SerialNumber == "" {
			clientCert.SerialNumber = "00"
		}
	}
	return clientCert
}

func formatCertificateName(raw []byte, name pkix.Name) string {
	// The parsed pkix.Name flattens multi-valued RDNs and loses their order.
	var rdns pkix.RDNSequence
	if rest, err := asn1.Unmarshal(raw, &rdns); err == nil && len(rest) == 0 {
		return rdns.String()
	}
	return name.String()
}

// WithConnectionInfo records on ctx how the client reached the broker.
func WithConnectionInfo(ctx context.Context, info ConnectionInfo) context.Context {
	return context.WithValue(ctx, connectionInfoKey{}, info)
}

// ConnectionInfoFrom returns the connection info recorded by
// WithConnectionInfo.
func ConnectionInfoFrom(ctx context.Context) (ConnectionInfo, bool) {
	info, ok := ctx.Value(connectionInfoKey{}).(ConnectionInfo)
	return info, ok
}
