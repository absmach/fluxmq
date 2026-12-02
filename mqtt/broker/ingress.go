// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"sync/atomic"

	"github.com/absmach/fluxmq/message"
	core "github.com/absmach/fluxmq/mqtt"
)

// ingressSource identifies where an application publish entered this broker.
// The zero value is MQTT over TCP.
type ingressSource uint8

const (
	ingressMQTT ingressSource = iota
	ingressWebSocket
	ingressHTTP
	ingressCoAP
	ingressSourceCount
)

var ingressSourceNames = [ingressSourceCount]string{
	ingressMQTT:      "mqtt",
	ingressWebSocket: "websocket",
	ingressHTTP:      "http",
	ingressCoAP:      "coap",
}

type ingressCounter struct {
	publishes    atomic.Uint64
	payloadBytes atomic.Uint64
}

// IngressCounters counts incoming application publishes, excluding forwarded
// deliveries and MQTT control packets. Bytes count application payloads.
type IngressCounters struct {
	Publishes    uint64 `json:"publishes"`
	PayloadBytes uint64 `json:"payload_bytes"`
}

// IngressStats separates MQTT TCP, MQTT WebSocket and the publish-only bridges.
// These counters are a breakdown, not additional traffic to add to broker totals.
func (s *Stats) IngressStats() map[string]IngressCounters {
	out := make(map[string]IngressCounters, ingressSourceCount)
	for source, name := range ingressSourceNames {
		counter := &s.ingress[source]
		out[name] = IngressCounters{
			Publishes:    counter.publishes.Load(),
			PayloadBytes: counter.payloadBytes.Load(),
		}
	}
	return out
}

func (s *Stats) recordIngress(source ingressSource, payloadLen int) {
	s.ingress[source].publishes.Add(1)
	s.ingress[source].payloadBytes.Add(uint64(payloadLen))
}

// ingressSourceOf maps a client connection to its ingress counter. It is
// resolved once per connection so the publish path does no lookup for it.
func ingressSourceOf(conn core.Connection) ingressSource {
	if core.TransportOf(conn) == core.TransportWebSocket {
		return ingressWebSocket
	}
	return ingressMQTT
}

// publishFromClient publishes a QoS 0 or 1 message received from an MQTT client
// and counts it against the transport of the connection it arrived on. QoS 2 is
// counted when its PUBLISH is accepted. Like Publish, it takes ownership of msg.
func (b *Broker) publishFromClient(source ingressSource, msg *message.Envelope) error {
	b.telemetry.stats.recordIngress(source, len(msg.PayloadBytes()))
	return b.Publish(readLoopContext, msg)
}

// recordBridgeIngress counts publishes from the bridges that enter through
// Publish without an MQTT connection.
func (b *Broker) recordBridgeIngress(protocol message.Protocol, payloadLen int) {
	switch protocol {
	case message.ProtocolHTTP:
		b.telemetry.stats.recordIngress(ingressHTTP, payloadLen)
	case message.ProtocolCoAP:
		b.telemetry.stats.recordIngress(ingressCoAP, payloadLen)
	default:
		// MQTT publishes are counted as they arrive from the client; other protocol
		// brokers own their ingress counters.
	}
}
