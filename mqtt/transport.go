// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

// Transport names the network transport that carries an MQTT connection.
type Transport string

const (
	TransportTCP       Transport = "tcp"
	TransportWebSocket Transport = "websocket"
)

// TransportReporter is implemented by connections that do not run directly
// over TCP, and by wrappers that preserve the identity of the one they wrap.
type TransportReporter interface {
	Transport() Transport
}

// TransportOf returns the transport of conn. A connection that does not report
// one runs over TCP.
func TransportOf(conn Connection) Transport {
	if reporter, ok := conn.(TransportReporter); ok {
		return reporter.Transport()
	}
	return TransportTCP
}
