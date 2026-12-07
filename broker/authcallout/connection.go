// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package authcallout

import (
	"context"

	"github.com/absmach/fluxmq/broker"
	authv1 "github.com/absmach/fluxmq/pkg/proto/auth/v1"
)

// connectionInfo is the HTTP callout encoding of authv1.ConnectionInfo.
type connectionInfo struct {
	Listener          string             `json:"listener"`
	TLS               bool               `json:"tls"`
	ClientCertificate *clientCertificate `json:"client_certificate,omitempty"`
}

// clientCertificate is the HTTP callout encoding of authv1.ClientCertificate.
type clientCertificate struct {
	CommonName        string `json:"common_name"`
	Subject           string `json:"subject"`
	Issuer            string `json:"issuer"`
	SerialNumber      string `json:"serial_number"`
	SHA256Fingerprint string `json:"sha256_fingerprint"`
}

// httpConnectionInfo returns the connection info the transport recorded on
// ctx, or nil when it recorded none.
func httpConnectionInfo(ctx context.Context) *connectionInfo {
	info, ok := broker.ConnectionInfoFrom(ctx)
	if !ok {
		return nil
	}
	out := &connectionInfo{Listener: info.Listener, TLS: info.TLS}
	if cert := info.ClientCertificate; cert != nil {
		out.ClientCertificate = &clientCertificate{
			CommonName:        cert.CommonName,
			Subject:           cert.Subject,
			Issuer:            cert.Issuer,
			SerialNumber:      cert.SerialNumber,
			SHA256Fingerprint: cert.SHA256Fingerprint,
		}
	}
	return out
}

// grpcConnectionInfo returns the connection info the transport recorded on
// ctx, or nil when it recorded none.
func grpcConnectionInfo(ctx context.Context) *authv1.ConnectionInfo {
	info, ok := broker.ConnectionInfoFrom(ctx)
	if !ok {
		return nil
	}
	out := &authv1.ConnectionInfo{Listener: info.Listener, Tls: info.TLS}
	if cert := info.ClientCertificate; cert != nil {
		out.ClientCertificate = &authv1.ClientCertificate{
			CommonName:        cert.CommonName,
			Subject:           cert.Subject,
			Issuer:            cert.Issuer,
			SerialNumber:      cert.SerialNumber,
			Sha256Fingerprint: cert.SHA256Fingerprint,
		}
	}
	return out
}
