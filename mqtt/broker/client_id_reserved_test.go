// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"testing"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
)

type reservedIDConnect struct {
	name     string
	connect  func(b *Broker, conn *mockConnection, clientID string) error
	code     func(t *testing.T, ack packets.ControlPacket) byte
	rejected byte
}

func reservedIDConnects() []reservedIDConnect {
	return []reservedIDConnect{
		{
			name: "v3",
			connect: func(b *Broker, conn *mockConnection, clientID string) error {
				return newV3Handler(b).HandleConnect(context.Background(), conn, &v3.Connect{
					FixedHeader:     packets.FixedHeader{PacketType: packets.ConnectType},
					ProtocolName:    protocolNameMQTT,
					ProtocolVersion: 4,
					ClientID:        clientID,
					CleanSession:    true,
					KeepAlive:       60,
				})
			},
			code: func(t *testing.T, ack packets.ControlPacket) byte {
				t.Helper()
				a, ok := ack.(*v3.ConnAck)
				if !ok {
					t.Fatalf("expected v3 CONNACK, got %T", ack)
				}
				return a.ReturnCode
			},
			rejected: v3.ConnAckIdentifierRejected,
		},
		{
			name: "v5",
			connect: func(b *Broker, conn *mockConnection, clientID string) error {
				return newV5Handler(b).HandleConnect(context.Background(), conn, &v5.Connect{
					FixedHeader:     packets.FixedHeader{PacketType: packets.ConnectType},
					ProtocolName:    protocolNameMQTT,
					ProtocolVersion: 5,
					ClientID:        clientID,
					CleanStart:      true,
					KeepAlive:       60,
				})
			},
			code: func(t *testing.T, ack packets.ControlPacket) byte {
				t.Helper()
				a, ok := ack.(*v5.ConnAck)
				if !ok {
					t.Fatalf("expected v5 CONNACK, got %T", ack)
				}
				return a.ReasonCode
			},
			rejected: v5.ConnAckInvalidClientID,
		},
	}
}

// The broker uses these prefixes to route messages to its AMQP and CoAP
// clients, so an MQTT client cannot connect under them: its messages would go
// to the other protocol.
func TestConnectRejectsReservedClientID(t *testing.T) {
	prefixes := []string{
		corebroker.AMQP1ClientPrefix,
		corebroker.AMQP091ClientPrefix,
		corebroker.CoAPObserverPrefix,
	}
	for _, tc := range reservedIDConnects() {
		for _, prefix := range prefixes {
			t.Run(tc.name+"/"+prefix, func(t *testing.T) {
				clientID := prefix + "sensor-01"
				b := NewBroker(nil, nil)
				t.Cleanup(func() { b.Close() })
				conn := &mockConnection{}

				err := tc.connect(b, conn, clientID)
				if !errors.Is(err, ErrClientIDRejected) {
					t.Fatalf("expected ErrClientIDRejected, got %v", err)
				}
				if len(conn.packets) != 1 {
					t.Fatalf("expected one CONNACK, got %d packets", len(conn.packets))
				}
				if got := tc.code(t, conn.packets[0]); got != tc.rejected {
					t.Fatalf("expected CONNACK code %#x, got %#x", tc.rejected, got)
				}
				if b.Get(clientID) != nil {
					t.Fatal("rejected client has a session")
				}
			})
		}
	}
}

// Only the exact prefixes are reserved.
func TestConnectAcceptsClientIDNearReservedPrefix(t *testing.T) {
	clientIDs := []string{"amqp", "amqp-sensor", "amqp091-sensor", "AMQP:sensor", "my-amqp:sensor", "coap:sensor"}
	for _, clientID := range clientIDs {
		if isReservedClientID(clientID) {
			t.Errorf("client ID %q is reserved", clientID)
		}
	}
}
