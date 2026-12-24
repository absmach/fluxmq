// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gatedSender records batches and holds each until it is let through.
type gatedSender struct {
	started chan []int
	proceed chan struct{}
}

func newGatedSender() *gatedSender {
	return &gatedSender{started: make(chan []int, 16), proceed: make(chan struct{}, 16)}
}

func (g *gatedSender) send(ctx context.Context, _ string, items []int) error {
	g.started <- append([]int(nil), items...)
	select {
	case <-g.proceed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *gatedSender) requireBatch(t *testing.T, want ...int) {
	t.Helper()
	select {
	case got := <-g.started:
		require.Equal(t, want, got)
	case <-time.After(5 * time.Second):
		t.Fatalf("batch %v was not sent", want)
	}
}

func newGatedBatcher(t *testing.T, sender *gatedSender, maxSize, workers int, maxDelay time.Duration) *nodeBatcher[int] {
	t.Helper()
	stopCh := make(chan struct{})
	t.Cleanup(func() { close(stopCh) })
	return newNodeBatcher(maxSize, maxDelay, workers, stopCh, slog.New(slog.NewTextHandler(io.Discard, nil)), "test", sender.send)
}

func TestNodeBatcherSendsAtOnceWhenIdle(t *testing.T) {
	sender := newGatedSender()
	b := newGatedBatcher(t, sender, 10, 1, time.Hour)
	for i := range 3 {
		sender.proceed <- struct{}{}
		require.NoError(t, b.Enqueue(t.Context(), "node-a", []int{i}))
		sender.requireBatch(t, i)
	}
}

func TestNodeBatcherGathersWhileFlushing(t *testing.T) {
	sender := newGatedSender()
	b := newGatedBatcher(t, sender, 3, 1, time.Millisecond)
	require.NoError(t, b.EnqueueAsync(t.Context(), "node-a", []int{0}))
	sender.requireBatch(t, 0)

	for i := 1; i <= 5; i++ {
		require.NoError(t, b.EnqueueAsync(t.Context(), "node-a", []int{i}))
	}
	sender.proceed <- struct{}{}
	sender.requireBatch(t, 1, 2, 3)
	sender.proceed <- struct{}{}
	sender.requireBatch(t, 4, 5)
	sender.proceed <- struct{}{}
}

func TestNodeBatcherFlushesAlongsideSlowFlushAfterDelay(t *testing.T) {
	sender := newGatedSender()
	b := newGatedBatcher(t, sender, 10, 2, time.Millisecond)
	require.NoError(t, b.EnqueueAsync(t.Context(), "node-a", []int{1}))
	sender.requireBatch(t, 1)
	require.NoError(t, b.EnqueueAsync(t.Context(), "node-a", []int{2}))
	sender.requireBatch(t, 2)
	sender.proceed <- struct{}{}
	sender.proceed <- struct{}{}
}

// QoS 0 publishes do not wait for their flush, so nothing but the batcher keeps
// one publisher's messages in order.
func TestNodeBatcherDefaultKeepsOrder(t *testing.T) {
	const count = 200
	var (
		mu  sync.Mutex
		got []int
	)
	stopCh := make(chan struct{})
	defer close(stopCh)
	b := newNodeBatcher(4, time.Microsecond, defaultRouteBatchFlushWorkers, stopCh, nil, "test",
		func(_ context.Context, _ string, items []int) error {
			if items[0]%3 == 0 {
				time.Sleep(time.Millisecond) // an occasional slow call
			}
			mu.Lock()
			defer mu.Unlock()
			got = append(got, items...)
			return nil
		})
	for i := range count {
		require.NoError(t, b.EnqueueAsync(t.Context(), "node-a", []int{i}))
	}
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == count
	}, 5*time.Second, time.Millisecond)
	assert.IsIncreasing(t, got)
}

func TestNodeBatcherChunksOversizedFlush(t *testing.T) {
	stopCh := make(chan struct{})
	defer close(stopCh)

	var (
		mu    sync.Mutex
		calls [][]int
	)

	b := newNodeBatcher[int](
		3,
		100*time.Millisecond,
		1,
		stopCh,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		"test",
		func(_ context.Context, _ string, items []int) error {
			mu.Lock()
			defer mu.Unlock()
			cp := append([]int(nil), items...)
			calls = append(calls, cp)
			return nil
		},
	)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := b.Enqueue(ctx, "node-a", []int{1, 2, 3, 4, 5, 6, 7}); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 3 {
		t.Fatalf("expected 3 chunked flush calls, got %d", len(calls))
	}
	if len(calls[0]) != 3 || len(calls[1]) != 3 || len(calls[2]) != 1 {
		t.Fatalf("unexpected chunk sizes: %d, %d, %d", len(calls[0]), len(calls[1]), len(calls[2]))
	}
}

func TestNodeBatcherConcurrentFlush(t *testing.T) {
	stopCh := make(chan struct{})
	defer close(stopCh)

	const workers = 4
	var maxConcurrent atomic.Int32
	var current atomic.Int32

	b := newNodeBatcher[int](
		1,
		time.Millisecond,
		workers,
		stopCh,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		"test",
		func(_ context.Context, _ string, items []int) error {
			c := current.Add(1)
			for {
				old := maxConcurrent.Load()
				if c <= old || maxConcurrent.CompareAndSwap(old, c) {
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
			current.Add(-1)
			return nil
		},
	)

	var wg sync.WaitGroup
	for i := 0; i < workers*2; i++ {
		wg.Add(1)
		go func(v int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = b.Enqueue(ctx, "node-a", []int{v})
		}(i)
	}
	wg.Wait()

	mc := maxConcurrent.Load()
	if mc < 2 {
		t.Fatalf("expected at least 2 concurrent flushes, got %d", mc)
	}
	if mc > int32(workers) {
		t.Fatalf("expected at most %d concurrent flushes, got %d", workers, mc)
	}
}

func TestNodeBatcherDetachedResultWait(t *testing.T) {
	stopCh := make(chan struct{})
	defer close(stopCh)

	flushDelay := 100 * time.Millisecond
	b := newNodeBatcher[int](
		1,
		time.Millisecond,
		1,
		stopCh,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		"test",
		func(_ context.Context, _ string, items []int) error {
			time.Sleep(flushDelay)
			return nil
		},
	)

	// Caller context expires quickly, but flush completes within the detached timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	err := b.Enqueue(ctx, "node-a", []int{1})
	if err != nil {
		t.Fatalf("expected nil error with detached result-wait, got %v", err)
	}
}

// releaseCounter records how often the batcher ended its ownership of each item.
type releaseCounter struct {
	mu     sync.Mutex
	counts map[int]int
}

func (r *releaseCounter) release(item int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counts == nil {
		r.counts = make(map[int]int)
	}
	r.counts[item]++
}

func (r *releaseCounter) snapshot() map[int]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.counts)
}

func onceEach(items ...int) map[int]int {
	want := make(map[int]int, len(items))
	for _, item := range items {
		want[item] = 1
	}
	return want
}

func newOwningBatcher(t *testing.T, maxSize int, stopCh <-chan struct{}, released *releaseCounter,
	send func(context.Context, string, []int) error,
) *nodeBatcher[int] {
	t.Helper()
	return newNodeBatcher(maxSize, time.Millisecond, 1, stopCh,
		slog.New(slog.NewTextHandler(io.Discard, nil)), "test", send,
		withItemRelease(released.release))
}

func TestNodeBatcherOwnership(t *testing.T) {
	t.Run("flush/releases each item once", func(t *testing.T) {
		stopCh := make(chan struct{})
		t.Cleanup(func() { close(stopCh) })
		var released releaseCounter
		b := newOwningBatcher(t, 10, stopCh, &released, func(context.Context, string, []int) error { return nil })

		require.NoError(t, b.Enqueue(context.Background(), "node-a", []int{1, 2, 3}))
		assert.Equal(t, onceEach(1, 2, 3), released.snapshot())
	})

	t.Run("timeout/items stay owned until the flush ends", func(t *testing.T) {
		stopCh := make(chan struct{})
		t.Cleanup(func() { close(stopCh) })
		unblock := make(chan struct{})
		var released releaseCounter
		b := newOwningBatcher(t, 10, stopCh, &released, func(context.Context, string, []int) error {
			<-unblock
			return nil
		})
		b.resultTimeout = 20 * time.Millisecond

		err := b.Enqueue(context.Background(), "node-a", []int{1, 2})
		require.ErrorIs(t, err, ErrBatchOutcomeUnknown)
		assert.Empty(t, released.snapshot(), "a flush still reading the items must keep them")

		close(unblock)
		require.Eventually(t, func() bool { return maps.Equal(onceEach(1, 2), released.snapshot()) },
			time.Second, time.Millisecond)
	})

	t.Run("stop/queued requests are released", func(t *testing.T) {
		stopCh := make(chan struct{})
		unblock := make(chan struct{})
		started := make(chan struct{}, 1)
		var released releaseCounter
		b := newOwningBatcher(t, 1, stopCh, &released, func(context.Context, string, []int) error {
			select {
			case started <- struct{}{}:
			default:
			}
			<-unblock
			return nil
		})

		for item := range 5 {
			require.NoError(t, b.EnqueueAsync(context.Background(), "node-a", []int{item}))
		}
		<-started
		close(stopCh)
		close(unblock)
		require.Eventually(t, func() bool { return maps.Equal(onceEach(0, 1, 2, 3, 4), released.snapshot()) },
			time.Second, time.Millisecond)
	})

	t.Run("stopped/unadmitted items are released", func(t *testing.T) {
		stopCh := make(chan struct{})
		close(stopCh)
		var released releaseCounter
		b := newOwningBatcher(t, 10, stopCh, &released, func(context.Context, string, []int) error { return nil })

		require.Error(t, b.Enqueue(context.Background(), "node-a", []int{7}))
		require.Eventually(t, func() bool { return maps.Equal(onceEach(7), released.snapshot()) },
			time.Second, time.Millisecond)
	})
}

// Stopping while senders are between acquiring a worker and sending must not
// strand a request in a channel no worker will read again.
func TestNodeBatcherStopReleasesEveryItem(t *testing.T) {
	stopCh := make(chan struct{})
	var released releaseCounter
	b := newOwningBatcher(t, 4, stopCh, &released, func(context.Context, string, []int) error { return nil })

	const senders, perSender = 8, 50
	var wg sync.WaitGroup
	start := make(chan struct{})
	for s := range senders {
		wg.Go(func() {
			<-start
			for i := range perSender {
				_ = b.EnqueueAsync(context.Background(), "node-"+strconv.Itoa(i%3), []int{s*perSender + i})
			}
		})
	}
	close(start)
	close(stopCh)
	wg.Wait()

	want := make([]int, 0, senders*perSender)
	for i := range senders * perSender {
		want = append(want, i)
	}
	require.Eventually(t, func() bool { return maps.Equal(onceEach(want...), released.snapshot()) },
		5*time.Second, time.Millisecond, "every item is released exactly once")
}

func TestNodeBatcherRetiresIdleWorkers(t *testing.T) {
	stopCh := make(chan struct{})
	t.Cleanup(func() { close(stopCh) })
	var sent atomic.Int64
	var released releaseCounter
	b := newOwningBatcher(t, 4, stopCh, &released, func(_ context.Context, _ string, items []int) error {
		sent.Add(int64(len(items)))
		return nil
	})
	b.idleTimeout = time.Millisecond
	b.resultTimeout = 5 * time.Second

	workerCount := func() int {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.workers)
	}

	require.NoError(t, b.Enqueue(context.Background(), "departed", []int{0}))
	require.Eventually(t, func() bool { return workerCount() == 0 }, time.Second, time.Millisecond)

	// Workers retire and respawn underneath concurrent senders; a request
	// stranded in a retired worker's channel would surface as a timeout.
	const senders, perSender = 8, 50
	var wg sync.WaitGroup
	for s := range senders {
		wg.Go(func() {
			for i := range perSender {
				assert.NoError(t, b.Enqueue(context.Background(), "node-a", []int{s*perSender + i + 1}))
			}
		})
	}
	wg.Wait()
	assert.Equal(t, int64(senders*perSender+1), sent.Load())
}

// Enqueue's answer decides whether the delivery engine resends each item on
// its own. It may do so only when no item of the batch can have arrived.
func TestNodeBatcherMarksAmbiguousFlushOutcomes(t *testing.T) {
	errPeer := errors.New("peer rejected the batch")
	tests := []struct {
		name      string
		maxSize   int
		send      func(ctx context.Context, items []int) error
		ambiguous bool
	}{
		{
			name:    "send_deadline/peer may have the batch",
			maxSize: 10,
			send: func(ctx context.Context, _ []int) error {
				<-ctx.Done()
				return ctx.Err()
			},
			ambiguous: true,
		},
		{
			name:    "later_chunk_fails/earlier chunk was delivered",
			maxSize: 1,
			send: func(_ context.Context, items []int) error {
				if items[0] == 2 {
					return errPeer
				}
				return nil
			},
			ambiguous: true,
		},
		{
			name:      "first_chunk_fails/nothing was delivered",
			maxSize:   10,
			send:      func(context.Context, []int) error { return errPeer },
			ambiguous: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stopCh := make(chan struct{})
			t.Cleanup(func() { close(stopCh) })
			var released releaseCounter
			b := newOwningBatcher(t, tt.maxSize, stopCh, &released, func(ctx context.Context, _ string, items []int) error {
				return tt.send(ctx, items)
			})
			b.sendTimeout = 20 * time.Millisecond
			b.resultTimeout = 5 * time.Second

			err := b.Enqueue(context.Background(), "node-a", []int{1, 2})
			require.Error(t, err)
			assert.Equal(t, tt.ambiguous, errors.Is(err, ErrBatchOutcomeUnknown), "error: %v", err)
		})
	}
}
