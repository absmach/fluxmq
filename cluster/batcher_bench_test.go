// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"testing"
	"time"
)

// BenchmarkNodeBatcherEnqueue measures publishers that wait for each batch, as
// QoS 1 and 2 do, against a peer that answers after a short round trip.
func BenchmarkNodeBatcherEnqueue(b *testing.B) {
	const roundTrip = 200 * time.Microsecond
	newBatcher := func(b *testing.B) *nodeBatcher[int] {
		stopCh := make(chan struct{})
		b.Cleanup(func() { close(stopCh) })
		return newNodeBatcher(256, 5*time.Millisecond, defaultRouteBatchFlushWorkers, stopCh, nil, "bench",
			func(context.Context, string, []int) error {
				time.Sleep(roundTrip)
				return nil
			})
	}
	b.Run("one publisher", func(b *testing.B) {
		batcher := newBatcher(b)
		b.ReportAllocs()
		for b.Loop() {
			if err := batcher.Enqueue(b.Context(), "node-a", []int{1}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("many publishers", func(b *testing.B) {
		batcher := newBatcher(b)
		b.ReportAllocs()
		b.SetParallelism(64)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := batcher.Enqueue(b.Context(), "node-a", []int{1}); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}
