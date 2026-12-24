// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/absmach/fluxmq/amqp/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeToSilentClient starts a write to a client that never reads and returns
// the connection and the channel the write's result arrives on.
func writeToSilentClient(t *testing.T, timeout time.Duration) (*Connection, <-chan error) {
	t.Helper()
	_, server := newTestConn(t)
	c := newConnection(context.Background(), New(nil, nil), server, nil)
	c.writeTimeout = timeout
	result := make(chan error, 1)
	go func() {
		result <- c.writeFrame(&codec.Frame{Type: codec.FrameHeartbeat})
	}()
	return c, result
}

func requireResult(t *testing.T, result <-chan error, within time.Duration) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(within):
		t.Fatal("the write is still blocked")
		return nil
	}
}

func TestWriteToClientThatStopsReadingTimesOut(t *testing.T) {
	c, result := writeToSilentClient(t, 50*time.Millisecond)

	require.ErrorIs(t, requireResult(t, result, 5*time.Second), os.ErrDeadlineExceeded)
	_, err := c.conn.Write(nil)
	assert.Error(t, err, "the connection is closed, part of a frame may have been sent")
}

func TestDisconnectEndsBlockedWrite(t *testing.T) {
	c, result := writeToSilentClient(t, time.Hour)
	require.Eventually(t, func() bool {
		if c.writeMu.TryLock() {
			c.writeMu.Unlock()
			return false
		}
		return true
	}, time.Second, time.Millisecond, "the write has started")

	start := time.Now()
	c.disconnect(codec.AccessRefused, "revoked")

	require.Error(t, requireResult(t, result, 5*time.Second))
	assert.Less(t, time.Since(start), disconnectWriteTimeout+2*time.Second)
}
