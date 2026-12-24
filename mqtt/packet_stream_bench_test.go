// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"bytes"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

// BenchmarkReadPacket reads small publishes arriving back to back on a TCP
// connection.
func BenchmarkReadPacket(b *testing.B) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(b, err)
	defer listener.Close()
	burst := bytes.Repeat(publishBytes(b, "sensor/1/temperature", make([]byte, 64)), 64)
	go func() {
		peer, err := listener.Accept()
		if err != nil {
			return
		}
		defer peer.Close()
		for {
			if _, err := peer.Write(burst); err != nil {
				return
			}
		}
	}()
	socket, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(b, err)
	conn := NewConnectionWithVersion(socket, 0, false, ProtocolV3)
	defer conn.Close()

	b.ReportAllocs()
	for b.Loop() {
		pkt, err := conn.ReadPacket()
		if err != nil {
			b.Fatal(err)
		}
		pkt.Release()
	}
}
