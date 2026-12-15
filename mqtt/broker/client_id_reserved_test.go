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

// The CoAP observation prefix is the broker's own: an MQTT client cannot
// connect under it, since its messages would be routed to CoAP.
func TestConnectRejectsCoAPObserverClientID(t *testing.T) {
	clientID := corebroker.CoAPObserverPrefix + "sensor-01"
	cases := []struct {
		name    string
		connect func(b *Broker, conn *mockConnection) error
		code    func(t *testing.T, ack packets.ControlPacket) byte
		want    byte
	}{
		{
			name: "v3",
			connect: func(b *Broker, conn *mockConnection) error {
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
			want: v3.ConnAckIdentifierRejected,
		},
		{
			name: "v5",
			connect: func(b *Broker, conn *mockConnection) error {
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
			want: v5.ConnAckInvalidClientID,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBroker(nil, nil)
			t.Cleanup(func() { b.Close() })
			conn := &mockConnection{}

			err := tc.connect(b, conn)
			if !errors.Is(err, ErrClientIDRejected) {
				t.Fatalf("expected ErrClientIDRejected, got %v", err)
			}
			if len(conn.packets) != 1 {
				t.Fatalf("expected one CONNACK, got %d packets", len(conn.packets))
			}
			if got := tc.code(t, conn.packets[0]); got != tc.want {
				t.Fatalf("expected CONNACK code %#x, got %#x", tc.want, got)
			}
			if b.Get(clientID) != nil {
				t.Fatal("rejected client has a session")
			}
		})
	}
}
