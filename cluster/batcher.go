// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

var errBatcherStopped = errors.New("batcher stopped")

// ErrBatchOutcomeUnknown reports that a batch was handed to its node worker but
// whether its items arrived is not known: the wait timed out, the batcher
// stopped, a send ran out of time after the peer may already have taken it, or
// part of the batch went through before the rest failed. The items may have
// been delivered, so a caller must not resend them as if they had definitely
// failed.
var ErrBatchOutcomeUnknown = errors.New("batch outcome unknown")

const (
	flushSendTimeout   = 30 * time.Second
	flushResultTimeout = 35 * time.Second
	workerIdleTimeout  = 2 * time.Minute
)

type batchRequest[T any] struct {
	items  []T
	result chan error
}

type nodeWorker[T any] struct {
	ch chan batchRequest[T]
	// senders counts Enqueue calls holding ch that have not finished sending.
	// It is incremented under nodeBatcher.mu and decremented only after the
	// send, so a retire holding mu that sees zero and an empty ch knows no
	// request can still land in a channel nobody reads.
	senders atomic.Int32
}

// nodeBatcher batches items per remote node. Items for a node with no flush
// running are sent at once; while one is running, further items are gathered
// into the next batch. Batches therefore form only when there is enough traffic
// to fill them, and light traffic is not delayed.
//
// With one flush worker, items reach a node in the order they were enqueued.
// With more, a batch that has waited maxDelay is sent alongside a running
// flush, and may overtake it.
//
// Enqueue and EnqueueAsync take ownership of the items they are given. When a
// release function is configured, every item is passed to it exactly once,
// after nothing in the batcher reads it any more, whether the batch was sent,
// failed, or was dropped. The caller may therefore return, time out, or free
// its own copies at any point after the call.
type nodeBatcher[T any] struct {
	name          string
	maxSize       int
	maxDelay      time.Duration
	flushWorkers  int
	stopCh        <-chan struct{}
	logger        *slog.Logger
	sendFn        func(ctx context.Context, nodeID string, items []T) error
	releaseFn     func(T)
	idleTimeout   time.Duration
	sendTimeout   time.Duration
	resultTimeout time.Duration

	mu      sync.Mutex
	workers map[string]*nodeWorker[T]
}

type batcherOption[T any] func(*nodeBatcher[T])

// withItemRelease sets the function that ends the batcher's ownership of an item.
func withItemRelease[T any](release func(T)) batcherOption[T] {
	return func(b *nodeBatcher[T]) { b.releaseFn = release }
}

func newNodeBatcher[T any](
	maxSize int,
	maxDelay time.Duration,
	flushWorkers int,
	stopCh <-chan struct{},
	logger *slog.Logger,
	name string,
	sendFn func(ctx context.Context, nodeID string, items []T) error,
	opts ...batcherOption[T],
) *nodeBatcher[T] {
	if logger == nil {
		logger = slog.Default()
	}
	if flushWorkers < 1 {
		flushWorkers = 1
	}
	b := &nodeBatcher[T]{
		name:          name,
		maxSize:       maxSize,
		maxDelay:      maxDelay,
		flushWorkers:  flushWorkers,
		stopCh:        stopCh,
		logger:        logger,
		sendFn:        sendFn,
		idleTimeout:   workerIdleTimeout,
		sendTimeout:   flushSendTimeout,
		resultTimeout: flushResultTimeout,
		workers:       make(map[string]*nodeWorker[T]),
	}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

// Enqueue hands items to the node's worker and waits for the flush result.
// The caller's context bounds only admission; once admitted, the wait is
// detached from it so the caller learns the real outcome.
func (b *nodeBatcher[T]) Enqueue(ctx context.Context, nodeID string, items []T) error {
	if len(items) == 0 {
		return nil
	}

	req := batchRequest[T]{
		items:  items,
		result: make(chan error, 1),
	}
	if err := b.admit(ctx, nodeID, req); err != nil {
		return err
	}

	timer := time.NewTimer(b.resultTimeout)
	defer timer.Stop()
	select {
	case err := <-req.result:
		return err
	case <-timer.C:
		return errors.Join(ErrBatchOutcomeUnknown, context.DeadlineExceeded)
	case <-b.stopCh:
		return errors.Join(ErrBatchOutcomeUnknown, errBatcherStopped)
	}
}

// EnqueueAsync enqueues a batch request and returns once the worker accepts it.
// It does not wait for flush completion.
func (b *nodeBatcher[T]) EnqueueAsync(ctx context.Context, nodeID string, items []T) error {
	if len(items) == 0 {
		return nil
	}

	return b.admit(ctx, nodeID, batchRequest[T]{
		items:  items,
		result: make(chan error, 1),
	})
}

// admit sends req to the node's worker. Items of a request that is not
// admitted are released here, since no worker will ever see them.
func (b *nodeBatcher[T]) admit(ctx context.Context, nodeID string, req batchRequest[T]) error {
	worker := b.acquireWorker(nodeID)
	if worker == nil {
		b.releaseItems(req.items)
		return errBatcherStopped
	}
	defer b.releaseWorker(worker)

	select {
	case worker.ch <- req:
		return nil
	case <-ctx.Done():
		b.releaseItems(req.items)
		return ctx.Err()
	case <-b.stopCh:
		b.releaseItems(req.items)
		return errBatcherStopped
	}
}

// acquireWorker returns the node's worker, registered as held by one more
// sender, or nil once the batcher has stopped. Refusing under the lock is what
// lets a stopping worker know when no request can still arrive.
func (b *nodeBatcher[T]) acquireWorker(nodeID string) *nodeWorker[T] {
	b.mu.Lock()
	defer b.mu.Unlock()

	select {
	case <-b.stopCh:
		return nil
	default:
	}

	worker, ok := b.workers[nodeID]
	if !ok {
		queueCap := max(b.maxSize*64, 1024)
		worker = &nodeWorker[T]{ch: make(chan batchRequest[T], queueCap)}
		b.workers[nodeID] = worker
		go b.runWorker(nodeID, worker)
	}
	worker.senders.Add(1)
	return worker
}

func (b *nodeBatcher[T]) releaseWorker(worker *nodeWorker[T]) {
	worker.senders.Add(-1)
}

// retire removes an idle worker so that departed nodes do not keep one forever.
// It refuses while a sender holds the worker or a request is queued.
func (b *nodeBatcher[T]) retire(nodeID string, worker *nodeWorker[T]) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if worker.senders.Load() > 0 || len(worker.ch) > 0 || b.workers[nodeID] != worker {
		return false
	}
	delete(b.workers, nodeID)
	return true
}

func (b *nodeBatcher[T]) runWorker(nodeID string, worker *nodeWorker[T]) {
	sem := make(chan struct{}, b.flushWorkers)
	// flushed is signalled after a flush has given up its slot in sem.
	flushed := make(chan struct{}, 1)
	idle := time.NewTimer(b.idleTimeout)
	defer idle.Stop()

	for {
		select {
		case <-b.stopCh:
			b.drainUntilIdle(nodeID, worker)
			return
		case <-idle.C:
			if b.retire(nodeID, worker) {
				return
			}
			idle.Reset(b.idleTimeout)
		case first := <-worker.ch:
			idle.Stop()
			pending, items, stopped := b.collect(worker.ch, first, sem, flushed)
			if stopped {
				b.finish(pending, errBatcherStopped)
				b.drainUntilIdle(nodeID, worker)
				return
			}

			// Acquire a flush slot (blocks if all flushers are busy).
			select {
			case sem <- struct{}{}:
			case <-b.stopCh:
				b.finish(pending, errBatcherStopped)
				b.drainUntilIdle(nodeID, worker)
				return
			}

			go func(items []T, pending []batchRequest[T]) {
				b.finish(pending, b.flush(nodeID, items))
				<-sem
				select {
				case flushed <- struct{}{}:
				default:
				}
			}(items, pending)
			idle.Reset(b.idleTimeout)
		}
	}
}

// collect gathers the requests already queued behind first and, while a flush
// holds a slot in sem, those that arrive after it. It returns when no flush is
// running, when maxDelay has passed and a slot is free for another flush, or
// when the batch is full. It reports whether the batcher stopped meanwhile.
func (b *nodeBatcher[T]) collect(ch <-chan batchRequest[T], first batchRequest[T], sem, flushed <-chan struct{}) ([]batchRequest[T], []T, bool) {
	pending := []batchRequest[T]{first}
	items := append([]T(nil), first.items...)

	timer := time.NewTimer(b.maxDelay)
	defer timer.Stop()
	delayed := false
	for len(items) < b.maxSize {
		select {
		case req := <-ch:
			pending = append(pending, req)
			items = append(items, req.items...)
			continue
		default:
		}
		if running := len(sem); running == 0 || (delayed && running < cap(sem)) {
			return pending, items, false
		}
		select {
		case <-b.stopCh:
			return pending, items, true
		case <-timer.C:
			delayed = true
		case <-flushed:
		case req := <-ch:
			pending = append(pending, req)
			items = append(items, req.items...)
		}
	}
	return pending, items, false
}

// drainUntilIdle fails every request queued after the batcher stopped,
// including those from senders still between acquiring the worker and sending.
// No sender can acquire it once stopCh is closed, so the wait is bounded by
// the senders already in flight.
func (b *nodeBatcher[T]) drainUntilIdle(nodeID string, worker *nodeWorker[T]) {
	for {
		b.drain(worker.ch)

		b.mu.Lock()
		idle := worker.senders.Load() == 0 && len(worker.ch) == 0
		if idle && b.workers[nodeID] == worker {
			delete(b.workers, nodeID)
		}
		b.mu.Unlock()
		if idle {
			return
		}
		runtime.Gosched()
	}
}

// drain fails every request currently queued.
func (b *nodeBatcher[T]) drain(ch <-chan batchRequest[T]) {
	for {
		select {
		case req := <-ch:
			b.finish([]batchRequest[T]{req}, errBatcherStopped)
		default:
			return
		}
	}
}

func (b *nodeBatcher[T]) flush(nodeID string, items []T) error {
	if len(items) == 0 {
		return nil
	}

	sent := false
	for start := 0; start < len(items); start += b.maxSize {
		end := min(start+b.maxSize, len(items))

		sendCtx, cancel := context.WithTimeout(context.Background(), b.sendTimeout)
		err := b.sendFn(sendCtx, nodeID, items[start:end])
		timedOut := sendCtx.Err() != nil
		cancel()
		if err != nil {
			b.logger.Warn("batch flush failed",
				slog.String("node_id", nodeID),
				slog.String("batch", b.name),
				slog.Int("size", end-start),
				slog.String("error", err.Error()))
			// The result goes to every request in the batch. A send cut off
			// by its deadline may have reached the peer with only the answer
			// lost, and after an earlier chunk went through some of the items
			// certainly did: resending any of them would deliver them twice.
			if timedOut || sent {
				return errors.Join(ErrBatchOutcomeUnknown, err)
			}
			return err
		}
		sent = true
	}

	return nil
}

// finish ends the batcher's ownership of reqs and reports err to their callers.
func (b *nodeBatcher[T]) finish(reqs []batchRequest[T], err error) {
	for _, req := range reqs {
		b.releaseItems(req.items)
		select {
		case req.result <- err:
		default:
		}
	}
}

func (b *nodeBatcher[T]) releaseItems(items []T) {
	if b.releaseFn == nil {
		return
	}
	for _, item := range items {
		b.releaseFn(item)
	}
}
