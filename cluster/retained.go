// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/absmach/fluxmq/internal/keylock"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/topics"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"
)

const (
	retainedEntryPrefix  = "/mqtt/retained-"              // Covers both kinds of entry below
	retainedDataPrefix   = retainedEntryPrefix + "data/"  // For small messages (<1KB) with full payload
	retainedIndexPrefix  = retainedEntryPrefix + "index/" // For large messages (≥1KB) metadata only
	defaultSizeThreshold = 1024                           // 1KB threshold for replication vs fetch-on-demand

	// retainedMatchConcurrency bounds parallel payload fetches during Match so a
	// wildcard subscribe over many large (remote) retained messages resolves in
	// roughly one round-trip instead of N sequential ones.
	retainedMatchConcurrency = 16
)

// RetainedMetadata contains metadata about a retained message stored in etcd.
type RetainedMetadata struct {
	NodeID     string    `json:"node_id"`
	Topic      string    `json:"topic"`
	QoS        byte      `json:"qos"`
	Size       int       `json:"size"`
	Replicated bool      `json:"replicated"` // true = small message replicated, false = large message fetch-on-demand
	Timestamp  time.Time `json:"timestamp"`

	// revision is the etcd revision that wrote this entry.
	revision int64
}

// RetainedDataEntry contains both metadata and payload for small replicated messages.
type RetainedDataEntry struct {
	Metadata   RetainedMetadata  `json:"metadata"`
	Payload    string            `json:"payload"` // base64 encoded
	Properties map[string]string `json:"properties"`
}

// retainedRef pairs a matched topic with the metadata pointer observed during
// Match, so pruning can skip entries that changed concurrently.
type retainedRef struct {
	topic string
	meta  *RetainedMetadata
}

// RetainedStore implements storage.RetainedStore using hybrid storage strategy:
// - Small messages (<1KB): Replicated to all nodes via etcd
// - Large messages (≥1KB): Stored on owner node, fetched on-demand via gRPC.
type RetainedStore struct {
	nodeID        string
	localStore    storage.RetainedStore // BadgerDB for local payload storage
	etcdClient    *clientv3.Client
	transport     *Transport
	sizeThreshold int

	// topicLocks serializes the changes to one topic's local payload and
	// metadata: local writes, watch events and copies of remote payloads.
	topicLocks keylock.Sharded

	// Metadata cache (synced from etcd). loadedRev is the etcd revision the
	// cache was loaded at; the watch resumes from it so no event is missed
	// between load and watch registration. fetched records, for a payload copied
	// from its owner into the local store, which metadata that copy belongs to.
	metadataCache   map[string]*RetainedMetadata // key: topic
	fetched         map[string]*RetainedMetadata // key: topic
	loadedRev       int64
	metadataCacheMu sync.RWMutex

	logger *slog.Logger
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewRetainedStore creates a new hybrid retained message store.
func NewRetainedStore(
	nodeID string,
	localStore storage.RetainedStore,
	etcdClient *clientv3.Client,
	transport *Transport,
	sizeThreshold int,
	logger *slog.Logger,
) *RetainedStore {
	if sizeThreshold <= 0 {
		sizeThreshold = defaultSizeThreshold
	}

	h := &RetainedStore{
		nodeID:        nodeID,
		localStore:    localStore,
		etcdClient:    etcdClient,
		transport:     transport,
		sizeThreshold: sizeThreshold,
		metadataCache: make(map[string]*RetainedMetadata),
		fetched:       make(map[string]*RetainedMetadata),
		logger:        logger,
		stopCh:        make(chan struct{}),
	}

	// Load existing metadata before watching so restarts see retained
	// messages set while this node was down.
	if err := h.loadMetadataCache(); err != nil {
		logger.Warn("failed to load retained metadata cache", slog.String("error", err.Error()))
	}

	// Start background watchers for etcd updates
	h.wg.Add(1)
	go h.watchRetainedData()

	return h
}

// loadMetadataCache brings the metadata cache up to date with etcd and records
// the revision the watch must resume from.
func (h *RetainedStore) loadMetadataCache() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := h.etcdClient.Get(ctx, retainedEntryPrefix, clientv3.WithPrefix())
	if err != nil {
		return fmt.Errorf("failed to load retained entries: %w", err)
	}

	present := make(map[string]struct{}, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		topic, replicated := retainedKeyTopic(kv.Key)
		present[topic] = struct{}{}
		h.applyPut(ctx, topic, replicated, kv)
	}

	// Whatever the snapshot no longer has was deleted while nobody watched.
	h.metadataCacheMu.RLock()
	var gone []string
	for topic, meta := range h.metadataCache {
		if _, ok := present[topic]; !ok && meta.revision <= resp.Header.Revision {
			gone = append(gone, topic)
		}
	}
	h.metadataCacheMu.RUnlock()
	for _, topic := range gone {
		h.dropDeleted(ctx, topic, resp.Header.Revision)
	}

	h.metadataCacheMu.Lock()
	h.loadedRev = resp.Header.Revision
	count := len(h.metadataCache)
	h.metadataCacheMu.Unlock()

	h.logger.Info("loaded retained metadata into cache", slog.Int("count", count))
	return nil
}

func retainedKeyTopic(key []byte) (topic string, replicated bool) {
	if topic, ok := strings.CutPrefix(string(key), retainedDataPrefix); ok {
		return topic, true
	}
	return strings.TrimPrefix(string(key), retainedIndexPrefix), false
}

// setMetadata records what the topic now holds. The caller holds its topic lock.
func (h *RetainedStore) setMetadata(topic string, metadata *RetainedMetadata) {
	h.metadataCacheMu.Lock()
	defer h.metadataCacheMu.Unlock()
	h.metadataCache[topic] = metadata
	delete(h.fetched, topic)
}

func (h *RetainedStore) metadata(topic string) *RetainedMetadata {
	h.metadataCacheMu.RLock()
	defer h.metadataCacheMu.RUnlock()
	return h.metadataCache[topic]
}

// Set stores a retained message using the hybrid strategy.
func (h *RetainedStore) Set(ctx context.Context, topic string, msg *message.Envelope) error {
	payload := msg.PayloadBytes()

	// Empty payload = delete
	if len(payload) == 0 {
		return h.Delete(ctx, topic)
	}

	// Create metadata
	metadata := &RetainedMetadata{
		NodeID:     h.nodeID,
		Topic:      topic,
		QoS:        msg.BrokerMeta.Delivery.QoS,
		Size:       len(payload),
		Replicated: len(payload) < h.sizeThreshold,
		Timestamp:  time.Now(),
	}

	value, err := encodeRetainedEntry(msg, metadata)
	if err != nil {
		return err
	}
	key, otherKey := retainedIndexPrefix+topic, retainedDataPrefix+topic
	if metadata.Replicated {
		key, otherKey = otherKey, key
	} else if err := h.localStore.Set(ctx, topic, msg); err != nil {
		// Other nodes fetch the payload from here as soon as they see the
		// metadata, so it has to be in place first.
		return fmt.Errorf("failed to write to local store: %w", err)
	}

	// The topic may hold an entry of the other kind, which would otherwise
	// outlive this one and be mistaken for the current message after a reload.
	resp, err := h.etcdClient.Txn(ctx).Then(clientv3.OpPut(key, value), clientv3.OpDelete(otherKey)).Commit()
	if err != nil {
		return fmt.Errorf("failed to publish to etcd: %w", err)
	}
	metadata.revision = resp.Header.Revision

	lock := h.topicLocks.Key(topic)
	lock.Lock()
	defer lock.Unlock()
	if !h.supersedes(topic, metadata.revision) {
		return nil
	}
	// A watch event for an earlier change may have replaced the payload since
	// it was written above, so write it again now that the order is known.
	if err := h.localStore.Set(ctx, topic, msg); err != nil {
		return fmt.Errorf("failed to write to local store: %w", err)
	}
	h.setMetadata(topic, metadata)

	return nil
}

// Get retrieves a retained message, fetching from remote nodes if necessary.
func (h *RetainedStore) Get(ctx context.Context, topic string) (*message.Envelope, error) {
	h.metadataCacheMu.RLock()
	metadata, exists := h.metadataCache[topic]
	copied := exists && h.fetched[topic] == metadata
	h.metadataCacheMu.RUnlock()
	if !exists {
		return nil, storage.ErrNotFound
	}

	// The local store is authoritative for this node's own messages and for
	// replicated ones. For any other it may hold an earlier message.
	if metadata.Replicated || metadata.NodeID == h.nodeID || copied {
		return h.localStore.Get(ctx, topic)
	}
	return h.fetchRemoteRetained(ctx, topic, metadata)
}

// Delete removes a retained message.
func (h *RetainedStore) Delete(ctx context.Context, topic string) error {
	resp, err := h.etcdClient.Txn(ctx).Then(
		clientv3.OpDelete(retainedDataPrefix+topic),
		clientv3.OpDelete(retainedIndexPrefix+topic),
	).Commit()
	if err != nil {
		return fmt.Errorf("failed to delete from etcd: %w", err)
	}
	return h.applyDelete(ctx, topic, resp.Header.Revision)
}

func (h *RetainedStore) removeMetadata(topic string) {
	h.metadataCacheMu.Lock()
	defer h.metadataCacheMu.Unlock()
	delete(h.metadataCache, topic)
	delete(h.fetched, topic)
}

// Match returns all retained messages matching the given topic filter.
//
// Matching topics are resolved in sorted order and their payloads are fetched
// concurrently: sequential per-topic remote fetches could exceed the caller's
// deadline and return a different partial subset on every call. Fetching in
// parallel keeps the wall-clock cost close to a single round-trip so the full
// set resolves within budget and in a stable order.
func (h *RetainedStore) Match(ctx context.Context, filter string) ([]*message.Envelope, error) {
	// Snapshot matching topics (with their metadata pointer) from the cache.
	h.metadataCacheMu.RLock()
	refs := make([]retainedRef, 0, len(h.metadataCache))
	for topic, meta := range h.metadataCache {
		if topics.TopicMatch(filter, topic) {
			refs = append(refs, retainedRef{topic: topic, meta: meta})
		}
	}
	h.metadataCacheMu.RUnlock()

	if len(refs) == 0 {
		return nil, nil
	}

	// Stable order so repeated calls deliver the same set identically.
	slices.SortFunc(refs, func(a, b retainedRef) int {
		return cmp.Compare(a.topic, b.topic)
	})

	// Resolve payloads concurrently, preserving the sorted order by index.
	results := make([]*message.Envelope, len(refs))
	fetchErrs := make([]error, len(refs))
	missing := make([]bool, len(refs))

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(retainedMatchConcurrency)
	for i := range refs {
		g.Go(func() error {
			msg, err := h.Get(gctx, refs[i].topic)
			switch {
			case err == nil:
				results[i] = msg
			case errors.Is(err, storage.ErrNotFound):
				// Payload is genuinely gone (owner lost it, e.g. wiped on
				// restart). Mark for pruning so it stops matching.
				missing[i] = true
			default:
				fetchErrs[i] = fmt.Errorf("topic %s: %w", refs[i].topic, err)
			}
			return nil
		})
	}
	_ = g.Wait() // per-topic outcomes are recorded above; no worker returns an error

	messages := make([]*message.Envelope, 0, len(refs))
	var errs []error
	var prune []retainedRef
	for i := range refs {
		switch {
		case results[i] != nil:
			messages = append(messages, results[i])
		case missing[i]:
			prune = append(prune, refs[i])
		case fetchErrs[i] != nil:
			errs = append(errs, fetchErrs[i])
		}
	}

	if len(prune) > 0 {
		h.pruneMissingMetadata(prune...)
	}

	// Preserve the original contract: only fail hard when nothing resolved and
	// the reason was a real fetch error (not merely missing/pruned entries).
	if len(errs) > 0 && len(messages) == 0 {
		return nil, fmt.Errorf("failed to fetch retained messages: %w", errors.Join(errs...))
	}

	// Partial transient failures: deliver what resolved, but log loudly so the
	// gap is visible rather than a silent, per-call-random drop.
	if len(errs) > 0 {
		h.logger.Warn("some retained messages failed to fetch",
			slog.Int("failed", len(errs)),
			slog.Int("succeeded", len(messages)))
	}

	return messages, nil
}

// pruneMissingMetadata drops metadata-cache entries whose payload could not be
// found anywhere (the owner lost it, e.g. on a restart with ephemeral storage).
// An entry is removed only if its cached pointer is unchanged since Match
// observed it, so a concurrent Set for the same topic is never clobbered. This
// is in-memory only; durable removal happens when the message is properly
// deleted via an empty retained publish.
func (h *RetainedStore) pruneMissingMetadata(refs ...retainedRef) {
	h.metadataCacheMu.Lock()
	pruned := 0
	for _, ref := range refs {
		if h.metadataCache[ref.topic] == ref.meta {
			delete(h.metadataCache, ref.topic)
			delete(h.fetched, ref.topic)
			pruned++
		}
	}
	h.metadataCacheMu.Unlock()

	if pruned > 0 {
		h.logger.Warn("pruned stale retained metadata (payload unavailable)",
			slog.Int("count", pruned))
	}
}

// Close stops the hybrid store and cleans up resources.
func (h *RetainedStore) Close() error {
	close(h.stopCh)
	h.wg.Wait()
	return nil
}

// encodeRetainedEntry returns the etcd value for a message: metadata and
// payload when it is replicated, metadata alone otherwise.
func encodeRetainedEntry(msg *message.Envelope, metadata *RetainedMetadata) (string, error) {
	var entry any = metadata
	if metadata.Replicated {
		entry = &RetainedDataEntry{
			Metadata:   *metadata,
			Payload:    base64.StdEncoding.EncodeToString(msg.PayloadBytes()),
			Properties: message.ProjectProperties(msg, message.TrustedServiceProjection),
		}
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return "", fmt.Errorf("failed to marshal retained entry: %w", err)
	}
	return string(data), nil
}

// fetchRemoteRetained fetches a large retained message from a remote node via gRPC.
func (h *RetainedStore) fetchRemoteRetained(ctx context.Context, topic string, metadata *RetainedMetadata) (*message.Envelope, error) {
	nodeID := metadata.NodeID
	if h.transport == nil {
		return nil, fmt.Errorf("no transport configured, cannot fetch from node %s", nodeID)
	}

	h.logger.Debug("fetching retained message from remote node",
		slog.String("topic", topic),
		slog.String("node_id", nodeID))

	grpcMsg, err := h.transport.SendFetchRetained(ctx, nodeID, topic)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch from node %s: %w", nodeID, err)
	}

	if grpcMsg == nil {
		return nil, storage.ErrNotFound
	}

	// The envelope carries PublishedAt at full precision. RetainedMessage.timestamp
	// is a second-resolution copy for readers that do not decode, so it must not
	// overwrite what the envelope already says.
	msg, err := decodeEnvelope(grpcMsg.Envelope)
	if err != nil {
		return nil, err
	}

	h.keepFetched(ctx, topic, metadata, msg)
	return msg, nil
}

// keepFetched stores a payload fetched from its owner for later reads, unless
// the topic has changed since the fetch began.
func (h *RetainedStore) keepFetched(ctx context.Context, topic string, metadata *RetainedMetadata, msg *message.Envelope) {
	lock := h.topicLocks.Key(topic)
	lock.Lock()
	defer lock.Unlock()

	if h.metadata(topic) != metadata {
		return
	}
	if err := h.localStore.Set(ctx, topic, msg); err != nil {
		h.logger.Warn("failed to cache fetched retained message locally",
			slog.String("topic", topic),
			slog.String("error", err.Error()))
		return
	}

	h.metadataCacheMu.Lock()
	defer h.metadataCacheMu.Unlock()
	if h.metadataCache[topic] == metadata {
		h.fetched[topic] = metadata
	}
}

// watchRetainedData watches etcd for retained message updates and updates
// local cache/store. The watch resumes from the cache-load revision; a channel
// close or watch error triggers a cache reload and a re-watch so no event is
// lost across the interruption.
func (h *RetainedStore) watchRetainedData() {
	defer h.wg.Done()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for {
		h.metadataCacheMu.RLock()
		loadedRev := h.loadedRev
		h.metadataCacheMu.RUnlock()

		// Per-iteration context: an abandoned watch must not accumulate on the
		// etcd server across restarts.
		iterCtx, iterCancel := context.WithCancel(ctx)
		alive := h.consumeWatchEvents(h.etcdClient.Watch(iterCtx, retainedEntryPrefix, prefixWatchOpts(loadedRev)...))
		iterCancel()
		if !alive {
			return
		}

		if err := h.loadMetadataCache(); err != nil {
			h.logger.Error("failed to reload retained metadata cache",
				slog.String("error", err.Error()))
		}
		select {
		case <-h.stopCh:
			return
		case <-time.After(time.Second):
		}
	}
}

// consumeWatchEvents processes the watch stream until it breaks. Returns false
// when the store is shutting down, true when the watch must be re-established.
func (h *RetainedStore) consumeWatchEvents(events clientv3.WatchChan) bool {
	for {
		select {
		case <-h.stopCh:
			return false
		case resp, ok := <-events:
			if !ok {
				h.logger.Warn("retained watch channel closed, reloading cache and re-watching")
				return true
			}
			if err := resp.Err(); err != nil {
				h.logger.Error("retained watch error, reloading cache and re-watching",
					slog.String("error", err.Error()))
				return true
			}
			h.handleWatchEvents(resp.Events)
		}
	}
}

func (h *RetainedStore) handleWatchEvents(events []*clientv3.Event) {
	ctx := context.Background()
	for _, ev := range events {
		topic, replicated := retainedKeyTopic(ev.Kv.Key)
		if ev.Type == clientv3.EventTypeDelete {
			h.dropDeleted(ctx, topic, ev.Kv.ModRevision)
			continue
		}
		h.applyPut(ctx, topic, replicated, ev.Kv)
	}
}

// supersedes reports whether an etcd change at revision is newer than what the
// topic holds. An older one is an echo of a change this node has moved past,
// such as its own previous write, and must not undo the newer.
func (h *RetainedStore) supersedes(topic string, revision int64) bool {
	current := h.metadata(topic)
	return current == nil || revision > current.revision
}

// applyPut takes over a retained entry read from etcd.
func (h *RetainedStore) applyPut(ctx context.Context, topic string, replicated bool, kv *mvccpb.KeyValue) {
	var entry RetainedDataEntry
	var err error
	if replicated {
		err = json.Unmarshal(kv.Value, &entry)
	} else {
		err = json.Unmarshal(kv.Value, &entry.Metadata)
	}
	if err != nil {
		h.logger.Warn("failed to unmarshal retained entry",
			slog.String("topic", topic),
			slog.String("error", err.Error()))
		return
	}
	entry.Metadata.revision = kv.ModRevision

	lock := h.topicLocks.Key(topic)
	lock.Lock()
	defer lock.Unlock()
	if !h.supersedes(topic, kv.ModRevision) {
		return
	}
	// The payload goes first: once the metadata says the message is replicated,
	// readers expect to find it locally.
	h.storeReplicatedEntry(ctx, topic, &entry)
	h.setMetadata(topic, &entry.Metadata)
}

// applyDelete drops a topic deleted from etcd at revision, unless this node
// already holds something newer.
func (h *RetainedStore) applyDelete(ctx context.Context, topic string, revision int64) error {
	lock := h.topicLocks.Key(topic)
	lock.Lock()
	defer lock.Unlock()
	if !h.supersedes(topic, revision) {
		return nil
	}
	h.removeMetadata(topic)
	if err := h.localStore.Delete(ctx, topic); err != nil && !errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("failed to delete from local store: %w", err)
	}
	return nil
}

// dropDeleted is applyDelete for changes read from etcd, which have no caller
// to report a failure to.
func (h *RetainedStore) dropDeleted(ctx context.Context, topic string, revision int64) {
	if err := h.applyDelete(ctx, topic, revision); err != nil {
		h.logger.Warn("failed to apply retained message deletion",
			slog.String("topic", topic),
			slog.String("error", err.Error()))
	}
}

// storeReplicatedEntry persists the payload of a small replicated message
// into the local store.
func (h *RetainedStore) storeReplicatedEntry(ctx context.Context, topic string, entry *RetainedDataEntry) {
	if !entry.Metadata.Replicated {
		return
	}

	payload, err := base64.StdEncoding.DecodeString(entry.Payload)
	if err != nil {
		h.logger.Warn("failed to decode payload",
			slog.String("topic", topic),
			slog.String("error", err.Error()))
		return
	}

	msg := message.New(topic, payload)
	msg.BrokerMeta.Delivery.QoS = entry.Metadata.QoS
	msg.BrokerMeta.Delivery.Retain = true
	msg.BrokerMeta.Delivery.PublishedAt = entry.Metadata.Timestamp
	if err := message.ApplyTrustedProperties(msg, entry.Properties); err != nil {
		h.logger.Warn("replicated retained message has malformed properties",
			slog.String("topic", topic),
			slog.String("error", err.Error()))
	}

	if err := h.localStore.Set(ctx, topic, msg); err != nil {
		h.logger.Warn("failed to store replicated message locally",
			slog.String("topic", topic),
			slog.String("error", err.Error()))
	}
}
