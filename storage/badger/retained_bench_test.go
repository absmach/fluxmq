// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package badger

import (
	"fmt"
	"testing"

	"github.com/absmach/fluxmq/message"
	"github.com/stretchr/testify/require"
)

// BenchmarkRetainedMatch looks up retained messages the way a SUBSCRIBE does,
// in a store holding one message for each of 20,000 devices.
func BenchmarkRetainedMatch(b *testing.B) {
	const devices = 20_000
	store, err := New(Config{Dir: b.TempDir()})
	require.NoError(b, err)
	defer store.Close()
	for i := range devices {
		topic := fmt.Sprintf("dev/%d/state", i)
		msg := message.New(topic, make([]byte, 200))
		require.NoError(b, store.Retained().Set(ctx, topic, msg))
		message.Release(msg)
	}

	for _, bc := range []struct {
		name, filter string
		want         int
	}{
		{"exact", "dev/7/state", 1},
		{"one device", "dev/7/#", 1},
		{"every device", "dev/+/state", devices},
	} {
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				matched, err := store.Retained().Match(ctx, bc.filter)
				if err != nil || len(matched) != bc.want {
					b.Fatalf("matched %d, want %d: %v", len(matched), bc.want, err)
				}
				for _, msg := range matched {
					message.Release(msg)
				}
			}
		})
	}
}
