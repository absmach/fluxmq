// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"bufio"
	"errors"
	"io"
	"net"
	"time"

	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
)

const (
	// readBufferSize lets several small packets arrive in one read without
	// costing idle connections much. Larger packet bodies bypass the buffer.
	readBufferSize = 4 * 1024

	// packetStallTimeout is how long a peer may pause in the middle of a packet.
	packetStallTimeout = 30 * time.Second
)

// ErrPacketStalled reports a peer that sent part of a packet and then went
// silent. It is deliberately not a timeout: the stream cannot be resumed.
var ErrPacketStalled = errors.New("peer stalled in the middle of a packet")

// DeadlineReader is a byte stream whose reads can be bounded in time.
type DeadlineReader interface {
	io.Reader
	SetReadDeadline(t time.Time) error
}

// PacketStream decodes MQTT packets from a byte stream. It is not safe for
// concurrent use.
//
// The read deadline set on the source bounds the wait for a packet to begin,
// and the whole of the first packet. A read that times out before a packet
// begins consumes nothing, so ReadPacket may be called again. Once a later
// packet has begun, the source's deadline is instead extended as long as bytes
// keep arriving, so a slow packet is read to its end.
type PacketStream struct {
	source        DeadlineReader
	buffer        *bufio.Reader
	version       int
	maxPacketSize int
	stallTimeout  time.Duration
	established   bool // the first packet has been read
	inPacket      bool // a later packet has begun
}

// NewPacketStream creates a PacketStream over source. A version of ProtocolAuto
// detects the protocol from the first packet. A maxPacketSize of 0 leaves
// packets unbounded.
func NewPacketStream(source DeadlineReader, version, maxPacketSize int) *PacketStream {
	s := &PacketStream{
		source:        source,
		version:       version,
		maxPacketSize: maxPacketSize,
		stallTimeout:  packetStallTimeout,
	}
	s.buffer = bufio.NewReaderSize(streamSource{s}, readBufferSize)
	return s
}

// ReadPacket returns the next packet.
func (s *PacketStream) ReadPacket() (packets.ControlPacket, error) {
	if !s.established {
		pkt, err := s.readFirst()
		s.established = err == nil
		return pkt, err
	}

	if _, err := s.buffer.Peek(1); err != nil {
		return nil, err
	}
	s.inPacket = true
	pkt, err := s.decode(s.buffer)
	s.inPacket = false

	if err != nil {
		if isTimeout(err) {
			return nil, ErrPacketStalled
		}
		return nil, err
	}
	return pkt, nil
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func (s *PacketStream) readFirst() (packets.ControlPacket, error) {
	var reader io.Reader = s.buffer
	if s.version == ProtocolAuto {
		version, restored, err := packets.DetectProtocolVersion(reader)
		if err != nil {
			return nil, err
		}
		s.version, reader = version, restored
	}
	return s.decode(reader)
}

func (s *PacketStream) decode(r io.Reader) (packets.ControlPacket, error) {
	var pkt packets.ControlPacket
	var err error
	switch s.version {
	case ProtocolV5:
		pkt, _, _, err = v5.ReadPacketLimit(r, s.maxPacketSize)
	case 3, ProtocolV3:
		// v4 is MQTT 3.1.1, v3 is MQTT 3.1.
		pkt, err = v3.ReadPacketLimit(r, s.maxPacketSize)
	default:
		return nil, ErrUnsupportedProtocolVersion
	}
	if err != nil {
		return nil, err
	}
	return pkt, nil
}

// streamSource fills the stream's buffer, renewing the read deadline before
// each read of a packet that has begun.
type streamSource struct{ stream *PacketStream }

func (s streamSource) Read(p []byte) (int, error) {
	if s.stream.inPacket {
		if err := s.stream.source.SetReadDeadline(time.Now().Add(s.stream.stallTimeout)); err != nil {
			return 0, err
		}
	}
	return s.stream.source.Read(p)
}
