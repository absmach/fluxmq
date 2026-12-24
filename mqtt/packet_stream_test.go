// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"bytes"
	"net"
	"testing"
	"time"

	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// idleWait is the deadline the reader sets while waiting for a packet, as
	// the broker does between retry checks.
	idleWait = 20 * time.Millisecond
	// slowPause is a pause within a packet that outlasts idleWait.
	slowPause = 3 * idleWait
)

func publishBytes(t testing.TB, topic string, payload []byte) []byte {
	t.Helper()
	pkt := &v3.Publish{
		FixedHeader: packets.FixedHeader{PacketType: packets.PublishType},
		TopicName:   topic,
		Payload:     payload,
	}
	var wire bytes.Buffer
	require.NoError(t, pkt.Pack(&wire))
	return wire.Bytes()
}

// writeSlowly sends each part after a pause, ending with the connection open.
func writeSlowly(t *testing.T, conn net.Conn, parts ...[]byte) {
	t.Helper()
	go func() {
		for i, part := range parts {
			if i > 0 {
				time.Sleep(slowPause)
			}
			if _, err := conn.Write(part); err != nil {
				return
			}
		}
	}()
}

// newEstablishedStream returns a stream that has read its first packet, and the
// peer's end of the connection.
func newEstablishedStream(t *testing.T, stall time.Duration) (*PacketStream, net.Conn, net.Conn) {
	t.Helper()
	server, client := net.Pipe()
	t.Cleanup(func() { server.Close(); client.Close() })
	stream := NewPacketStream(server, ProtocolV3, 0)
	stream.stallTimeout = stall
	writeSlowly(t, client, publishBytes(t, "first", nil))
	_, err := stream.ReadPacket()
	require.NoError(t, err)
	return stream, server, client
}

func requireTimeout(t *testing.T, err error) {
	t.Helper()
	var netErr net.Error
	require.ErrorAs(t, err, &netErr)
	require.True(t, netErr.Timeout())
}

func TestPacketStreamResumesAfterIdleTimeout(t *testing.T) {
	stream, server, client := newEstablishedStream(t, time.Second)
	for range 2 {
		require.NoError(t, server.SetReadDeadline(time.Now().Add(idleWait)))
		_, err := stream.ReadPacket()
		requireTimeout(t, err)
	}

	writeSlowly(t, client, publishBytes(t, "a", []byte("payload")))
	require.NoError(t, server.SetReadDeadline(time.Now().Add(time.Second)))
	pkt, err := stream.ReadPacket()
	require.NoError(t, err)
	assert.Equal(t, "a", pkt.(*v3.Publish).TopicName)
}

// A peer on a slow link may take longer over a packet than the broker waits
// for one to begin. That must not lose the bytes already read.
func TestPacketStreamReadsSlowPacketWhole(t *testing.T) {
	wire := publishBytes(t, "topic", []byte("0123456789"))
	cases := map[string][][]byte{
		"pause after type byte": {wire[:1], wire[1:]},
		"pause after header":    {wire[:2], wire[2:]},
		"pauses within body":    {wire[:4], wire[4:8], wire[8:]},
	}
	for name, parts := range cases {
		t.Run(name, func(t *testing.T) {
			stream, server, client := newEstablishedStream(t, time.Second)
			writeSlowly(t, client, append(parts, publishBytes(t, "next", nil))...)

			require.NoError(t, server.SetReadDeadline(time.Now().Add(idleWait)))
			pkt, err := stream.ReadPacket()
			require.NoError(t, err)
			assert.Equal(t, []byte("0123456789"), pkt.(*v3.Publish).Payload)

			require.NoError(t, server.SetReadDeadline(time.Now().Add(time.Second)))
			pkt, err = stream.ReadPacket()
			require.NoError(t, err)
			assert.Equal(t, "next", pkt.(*v3.Publish).TopicName)
		})
	}
}

func TestPacketStreamReportsStalledPacket(t *testing.T) {
	stream, _, client := newEstablishedStream(t, idleWait)
	writeSlowly(t, client, publishBytes(t, "topic", []byte("0123456789"))[:5])

	_, err := stream.ReadPacket()
	require.ErrorIs(t, err, ErrPacketStalled)
	var netErr net.Error
	assert.NotErrorAs(t, err, &netErr, "a caller must not take this for an idle timeout and read on")
}

// The first packet comes from a peer nobody has authenticated, so sending it
// in small pieces must not extend the deadline.
func TestPacketStreamBoundsFirstPacket(t *testing.T) {
	server, client := net.Pipe()
	t.Cleanup(func() { server.Close(); client.Close() })
	stream := NewPacketStream(server, ProtocolV3, 0)
	wire := publishBytes(t, "topic", []byte("0123456789"))
	writeSlowly(t, client, wire[:3], wire[3:])

	require.NoError(t, server.SetReadDeadline(time.Now().Add(idleWait)))
	_, err := stream.ReadPacket()
	requireTimeout(t, err)
}

func TestPacketStreamReadsCoalescedPackets(t *testing.T) {
	stream, _, client := newEstablishedStream(t, time.Second)
	var wire []byte
	topics := []string{"a", "b", "c"}
	for _, topic := range topics {
		wire = append(wire, publishBytes(t, topic, bytes.Repeat([]byte("x"), 2*readBufferSize))...)
	}
	writeSlowly(t, client, wire)
	for _, topic := range topics {
		pkt, err := stream.ReadPacket()
		require.NoError(t, err)
		assert.Equal(t, topic, pkt.(*v3.Publish).TopicName)
		assert.Len(t, pkt.(*v3.Publish).Payload, 2*readBufferSize)
	}
}
