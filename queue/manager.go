// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/message"
	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/absmach/fluxmq/queue/consumer"
	"github.com/absmach/fluxmq/queue/raft"
	"github.com/absmach/fluxmq/queue/storage"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/absmach/fluxmq/topics"
)

const defaultDLQTopicPrefix = "$dlq/"

var (
	// ErrQueueNotStream is returned when an exact stream publish targets a
	// queue that exists but is not configured as a stream.
	ErrQueueNotStream = errors.New("queue is not a stream")
	// ErrQueueNotDurable is returned when an exact durable publish targets an
	// ephemeral queue.
	ErrQueueNotDurable = errors.New("queue is not durable")
	// ErrQueueNotReserved is returned when an exact internal publish targets a
	// queue that is no longer protected as a statically reserved queue.
	ErrQueueNotReserved = errors.New("queue is not reserved")
	// ErrQueueMessageTooLarge is returned before append when an exact stream
	// publish exceeds the target queue's configured maximum message size.
	ErrQueueMessageTooLarge = errors.New("message exceeds queue maximum size")
	// ErrQueueNotProtected is returned when the exact durable stream publish
	// path is used for a queue without a registered immutable contract.
	ErrQueueNotProtected = errors.New("queue has no protected contract")
	// ErrCaptureStillRunning is returned by Stop when a capture worker is still
	// inside the queue store after the drain timeout. The manager's resources —
	// the queue store especially — must not be released while that is true.
	ErrCaptureStillRunning = errors.New("capture workers did not finish; queue resources left open")
	// ErrProtectedQueueMutation is returned when a create, update, or delete
	// would violate a registered queue contract.
	ErrProtectedQueueMutation = errors.New("protected queue mutation rejected")
	// ErrProtectedQueueContractDrift is returned when a protected queue's
	// persisted configuration no longer matches its registered contract.
	ErrProtectedQueueContractDrift = errors.New("protected queue contract drift")
	// ErrConfiguredQueueDeletion is returned when a runtime delete targets a
	// replicated queue declared in this node's configuration. Any node that
	// declares it re-records the queue when it starts or takes over the queue's
	// Raft group, so the delete would not hold.
	ErrConfiguredQueueDeletion = errors.New("configured replicated queue cannot be deleted at runtime")
	// ErrDurableSyncUnsupported is returned before append when the configured
	// queue store cannot establish a per-queue durability barrier.
	ErrDurableSyncUnsupported = errors.New("queue store does not support durable sync")
	// ErrDurableReplicatedStreamUnsupported prevents a false durability ACK in
	// clustered mode until the same barrier is carried through leader forwarding.
	ErrDurableReplicatedStreamUnsupported = errors.New("durable exact stream publish does not support replication")
	// ErrFsyncReplicatedQueueUnsupported prevents the ordinary Raft append path
	// from claiming the local queue log was fsynced. Raft's synchronous mode
	// waits for apply; it does not use DurableQueueStore.AppendAndSync.
	ErrFsyncReplicatedQueueUnsupported = errors.New("fsync acknowledgement durability does not support replicated queues")
	// ErrAtomicBatchReplicationUnsupported prevents QueueService.AppendBatch
	// from claiming atomic offsets through a replication path that only exposes
	// single-record apply.
	ErrAtomicBatchReplicationUnsupported = errors.New("atomic batch append does not support replicated queues")
	// ErrAtomicBatchDurabilityUnsupported prevents QueueService.AppendBatch from
	// acknowledging fsync durability when the store has no atomic batch barrier.
	ErrAtomicBatchDurabilityUnsupported = errors.New("atomic batch append does not support fsync acknowledgement durability")
	// ErrDLQDisabled leaves the source delivery pending instead of dropping it.
	ErrDLQDisabled = errors.New("dead-letter queue is disabled")

	// ErrReplicationUnavailable prevents a replicated queue from degrading to a
	// local-only write when its Raft group or leader cannot be used.
	ErrReplicationUnavailable = errors.New("queue replication unavailable")
	// ErrReplicationWritePolicy rejects local and unknown policies for queues
	// whose contract promises replicated writes.
	ErrReplicationWritePolicy = errors.New("invalid write policy for replicated queue")
	// ErrReplicationPlacementImmutable rejects an update that would enable or
	// disable replication for a queue or move it to another Raft group. Its
	// records and consumer state live in the current placement; moving them is
	// a migration, not a configuration update.
	ErrReplicationPlacementImmutable = errors.New("queue replication placement is fixed at creation")
)

type queueReplicationValidator interface {
	ValidateQueueReplication(ctx context.Context, cfg types.QueueConfig) error
}

type queueCluster interface {
	cluster.QueueConsumerDirectory
	cluster.QueueForwarder
	Nodes() []cluster.NodeInfo
}

type queueRaftCoordinator interface {
	raft.CoordinatorLifecycle
	raft.ReplicationInfo
	raft.QueueMapping
	raft.QueueLogReplicator
	raft.QueueConfigRecorder
}

// Manager is the queue-based queue manager.
// It uses append-only logs with cursor-based consumer groups, NATS JetQueue-style.
type Manager struct {
	queueStore        storage.QueueStore
	groupStore        storage.ConsumerGroupStore
	raftGroupStore    *raftGroupStore
	consumerManager   *consumer.Manager
	stateMachine      *stateMachine
	deliveryTarget    Deliverer
	logger            *slog.Logger
	config            Config
	ackDurability     AckDurability
	storeSupportsSync bool
	writePolicy       WritePolicy
	distributionMode  DistributionMode

	// Queue policy and mutable registries are peer components shared with the
	// record core. The core never points back to this facade.
	queueControl *queueControl
	protected    *protectedQueueRegistry
	replication  *replicationRuntime

	// Group-state replicator for forwarded group operations.
	groupReplicator raft.GroupStateReplicator

	// Legacy access to the underlying single-group raft manager.
	// Kept for compatibility with existing call sites/tests.
	raftManager *raft.Manager

	// Cluster support for cross-node message routing
	cluster     queueCluster
	localNodeID string

	// Lightweight heartbeat index keyed by client/queue/group.
	// Stores only metadata needed to route heartbeat updates.
	subscriptionsMu sync.RWMutex
	subscriptions   map[string]map[string]*subscriptionRef // clientID -> refKey -> ref

	stopCh chan struct{}

	// backgroundCancel cancels the context the background workers run under. It
	// is owned here rather than deferred inside a worker, so Stop can reach a
	// worker that is blocked in a store or a Raft apply instead of waiting for
	// it to come back to its own select.
	backgroundCancel context.CancelFunc
	stopOnce         sync.Once
	wg               sync.WaitGroup

	delivery *DeliveryEngine

	// records owns record semantics; see recordCore.
	records *recordCore

	// capture writes topic captures off the publish path.
	capture *captureDispatcher

	// shutdownComplete records that Stop finished with no capture worker left
	// inside the queue store, which is what makes the manager's resources safe
	// to release. See ShutdownComplete.
	shutdownComplete atomic.Bool

	// Metrics
	metrics *consumer.Metrics
}

var _ corebroker.ExistingQueueSubscriber = (*Manager)(nil)

// Config holds configuration for the queue-based queue manager.
type Config struct {
	// Consumer configuration
	VisibilityTimeout  time.Duration
	MaxDeliveryCount   int
	ClaimBatchSize     int
	AutoCommitInterval time.Duration

	// Delivery configuration
	DeliveryInterval  time.Duration
	DeliveryBatchSize int
	HeartbeatInterval time.Duration
	ConsumerTimeout   time.Duration

	// DLQ configuration
	DLQTopicPrefix string

	// DLQRetryBackoff is the minimum interval between dead-letter transfer
	// attempts for one pending entry, so a persistently failing transfer cannot
	// consume a steal slot on every cycle. Zero selects the consumer default.
	DLQRetryBackoff time.Duration

	// Work stealing configuration
	StealInterval time.Duration
	StealEnabled  bool

	// PEL configuration
	MaxPELSize int

	// Retention configuration
	RetentionCheckInterval time.Duration

	// ConfiguredQueueRetryInterval and ConfiguredQueueRetryMaxInterval bound
	// the backoff between attempts to record a configured replicated queue's
	// settings in its Raft log, while this node is not its leader or the
	// write fails. Zero selects the default.
	ConfiguredQueueRetryInterval    time.Duration
	ConfiguredQueueRetryMaxInterval time.Duration

	// Capture dispatcher configuration. Topic capture runs off the publish
	// path so a stalled queue store cannot delay subscribers; these bound how
	// much unwritten capture is held and how long shutdown waits for it.
	CaptureWorkers      int
	CaptureQueueDepth   int
	CaptureDrainTimeout time.Duration

	// AckDurability decides what an acknowledged publish to a durable queue
	// guarantees. Fsync makes the append survive a crash before the publisher
	// is told it succeeded; buffered acknowledges from the page cache and loses
	// up to the store's sync interval.
	AckDurability AckDurability

	// Replication/distribution configuration
	WritePolicy      WritePolicy
	DistributionMode DistributionMode

	// Queue configurations from main config
	QueueConfigs []types.QueueConfig

	// ProtectedQueueContracts are immutable runtime contracts for queues used
	// by exact internal publishers. Only explicitly listed queues are protected;
	// Reserved alone does not make a queue immutable.
	ProtectedQueueContracts []types.QueueConfig

	// OnConsumerRemoved is called when stale consumers are removed during
	// heartbeat cleanup. The callback receives the queue name, group ID,
	// and the list of removed consumer IDs (prefixed client IDs).
	// Must be non-blocking.
	OnConsumerRemoved func(queueName, groupID string, consumerIDs []string)
}

// DefaultConfig returns default configuration.
func DefaultConfig() Config {
	return Config{
		VisibilityTimeout:      30 * time.Second,
		MaxDeliveryCount:       5,
		ClaimBatchSize:         10,
		AutoCommitInterval:     5 * time.Second,
		DeliveryInterval:       10 * time.Millisecond,
		DeliveryBatchSize:      100,
		HeartbeatInterval:      10 * time.Second,
		ConsumerTimeout:        2 * time.Minute,
		MaxPELSize:             100_000,
		DLQTopicPrefix:         defaultDLQTopicPrefix,
		DLQRetryBackoff:        30 * time.Second,
		StealInterval:          5 * time.Second,
		StealEnabled:           true,
		RetentionCheckInterval: 5 * time.Minute,
		AckDurability:          AckDurabilityBuffered,
		WritePolicy:            WritePolicyLocal,
		DistributionMode:       DistributionForward,
		CaptureWorkers:         defaultCaptureWorkers,
		CaptureQueueDepth:      defaultCaptureQueueDepth,
		CaptureDrainTimeout:    defaultCaptureDrainTimeout,

		ConfiguredQueueRetryInterval:    defaultConfiguredQueueRetryInterval,
		ConfiguredQueueRetryMaxInterval: defaultConfiguredQueueRetryMaxInterval,
	}
}

// NewManager creates a new queue-based queue manager.
// The cluster parameter is optional (nil for single-node mode).
func NewManager(queueStore storage.QueueStore, groupStore storage.ConsumerGroupStore, dt Deliverer, config Config, logger *slog.Logger, cl cluster.Cluster) *Manager {
	if logger == nil {
		logger = slog.Default()
	}

	metrics := consumer.NewMetrics()

	// A store that cannot make one append durable cannot honour fsync. In
	// production the queue log always can, and cmd refuses to start when it
	// cannot, so reaching this is an in-memory store in a test — say so rather
	// than failing every durable publish.
	storeSupportsSync := storeSupportsDurableSync(queueStore)
	ackDurability := NormalizeAckDurability(config.AckDurability)
	if ackDurability == AckDurabilityFsync && !storeSupportsSync {
		logger.Warn("queue store does not support durable sync; acknowledging durable queue publishes from the page cache",
			slog.String("ack_durability", string(AckDurabilityBuffered)))
		ackDurability = AckDurabilityBuffered
	}

	protectedQueueContracts, protectedQueueConfigErr := buildProtectedQueueContracts(config.ProtectedQueueContracts)

	raftGroupStore := newRaftGroupStore(groupStore)
	if logger != nil {
		raftGroupStore.SetLogger(logger)
	}
	if cl != nil {
		raftGroupStore.SetForwarder(cl)
	}

	var localNodeID string
	var remote RemoteRouter
	if cl != nil {
		localNodeID = cl.NodeID()
		remote = cl
	}
	distMode := normalizeDistributionMode(config.DistributionMode)

	// The wake-up channel between appending and delivering. Owned by neither,
	// so the core can hold it before the engine that drains it exists.
	schedule := newDeliveryQueue(deliveryScheduleDepth, logger)
	protected := &protectedQueueRegistry{
		contracts: protectedQueueContracts,
		configErr: protectedQueueConfigErr,
	}
	replication := &replicationRuntime{}
	control := &queueControl{
		queueStore:           queueStore,
		delivery:             schedule,
		logger:               logger,
		protected:            protected,
		replication:          replication,
		writePolicy:          normalizeWritePolicy(config.WritePolicy),
		defaultAckDurability: config.AckDurability,
		configuredReplicated: configuredReplicatedQueues(config.QueueConfigs),
	}

	// The facade and record core aggregate the same independent policy and
	// scheduling peers. Neither core component needs the facade to exist while
	// it is being constructed.
	mgr := &Manager{
		queueStore:     queueStore,
		groupStore:     raftGroupStore,
		raftGroupStore: raftGroupStore,
		deliveryTarget: dt,

		logger:            logger,
		config:            config,
		ackDurability:     ackDurability,
		storeSupportsSync: storeSupportsSync,
		writePolicy:       control.writePolicy,
		distributionMode:  distMode,
		queueControl:      control,
		protected:         protected,
		replication:       replication,
		cluster:           cl,
		localNodeID:       localNodeID,
		subscriptions:     make(map[string]map[string]*subscriptionRef),
		stopCh:            make(chan struct{}),
		metrics:           metrics,
	}

	records := newRecordCore(queueStore, raftGroupStore, config, metrics, logger,
		schedule, control, ackDurability, storeSupportsSync)

	dlqPrefix := config.DLQTopicPrefix
	if dlqPrefix == "" {
		dlqPrefix = defaultDLQTopicPrefix
	}

	consumerCfg := consumer.Config{
		VisibilityTimeout:  config.VisibilityTimeout,
		MaxDeliveryCount:   config.MaxDeliveryCount,
		ClaimBatchSize:     config.ClaimBatchSize,
		StealBatchSize:     5,
		AutoCommitInterval: config.AutoCommitInterval,
		MaxPELSize:         config.MaxPELSize,
		OnDLQ: func(ctx context.Context, queueName, groupID string, msg *message.Envelope, offset uint64, deliveryCount int, reason string) error {
			return records.moveToDLQ(ctx, queueName, groupID, msg, offset, deliveryCount, reason, dlqPrefix)
		},
		// A queue with dead-lettering switched off has no destination, so its
		// poison messages keep being redelivered rather than holding a pending
		// slot for a transfer that can never happen. Every other failure is
		// transient and worth retrying.
		DLQUnavailable:  func(err error) bool { return errors.Is(err, ErrDLQDisabled) },
		DLQRetryBackoff: config.DLQRetryBackoff,
		Metrics:         metrics,
		Logger:          logger,
	}

	consumerMgr := consumer.NewManager(queueStore, raftGroupStore, consumerCfg)

	machine := newStateMachine(records, queueStore, raftGroupStore, consumerMgr)

	engine := NewDeliveryEngine(
		machine,
		schedule,
		queueStore, raftGroupStore, consumerMgr,
		dt,
		remote,
		localNodeID,
		distMode,
		config.DeliveryBatchSize,
		logger,
	)
	engine.setConsumerRemovedCallback(mgr.handleConsumersRemoved)
	engine.onConsumersJoined = mgr.clearEphemeralDisconnect

	// The facade takes ownership of what it aggregates. The core above is
	// already complete and is not touched again.
	mgr.consumerManager = consumerMgr
	mgr.records = records
	mgr.stateMachine = machine
	mgr.delivery = engine

	mgr.capture = newCaptureDispatcher(
		config.CaptureWorkers,
		config.CaptureQueueDepth,
		config.CaptureDrainTimeout,
		metrics,
		logger,
		mgr.applyCaptureJob,
	)

	return mgr
}

// applyCaptureJob performs one dispatched capture off the publish path. A job
// with no target is the per-publish cluster forward.
func (m *Manager) applyCaptureJob(ctx context.Context, job captureJob) {
	// The job owns its envelope; running it is one of the paths that ends its
	// life. The core clones what it stores, so releasing here is safe even
	// after a successful append.
	defer message.Release(job.envelope)

	if job.target == nil {
		if m.cluster != nil {
			m.forwardToRemoteNodes(ctx, job.envelope)
		}
		return
	}

	// Capture is best effort: one target failing must not affect the others,
	// and they are separate jobs precisely so it cannot.
	if err := m.writeToTargets(ctx, job.envelope, []queuePublishTarget{*job.target}, fanoutBestEffort); err != nil {
		m.metrics.RecordCaptureFailure()
		m.logger.Warn("capture append failed",
			slog.String("queue", job.target.name),
			slog.String("topic", job.envelope.Topic),
			slog.String("error", err.Error()))
	}
}

// Start starts background workers.
func (m *Manager) Start(ctx context.Context) error {
	if m.distributionMode == DistributionReplicate && (m.coordinator() == nil || !m.coordinator().IsEnabled()) {
		return fmt.Errorf("%w: distribution_mode=replicate requires raft", ErrReplicationUnavailable)
	}

	if err := m.syncQueueReplicationAssignments(ctx); err != nil {
		return fmt.Errorf("failed to sync queue replication assignments: %w", err)
	}

	// Ensure reserved queues exist
	unrecordedQueues, err := m.ensureReservedQueues(ctx)
	if err != nil {
		return fmt.Errorf("failed to create reserved queues: %w", err)
	}
	if err := m.ValidateProtectedQueueContracts(ctx); err != nil {
		return fmt.Errorf("invalid protected queue contract: %w", err)
	}

	// Cleanup ephemeral queues that expired while broker was down
	m.cleanupEphemeralQueues(ctx)

	// Prime delivery for existing queues at startup.
	m.delivery.ScheduleAll(ctx)

	// Start delivery engine
	m.delivery.Start(ctx)

	// Start capture workers. Uses a context detached from the caller's so a
	// cancelled start context cannot silently stop capture in a running broker;
	// Stop is what ends them.
	m.capture.Start(context.WithoutCancel(ctx))

	// Detached from the caller's context for the same reason capture is, but
	// cancellable by Stop, which is what lets shutdown interrupt a dead-letter
	// transfer rather than wait for its destination.
	backgroundCtx, cancelBackground := context.WithCancel(context.WithoutCancel(ctx))
	m.backgroundCancel = cancelBackground

	// Dead-lettering must not be optional. This loop is started unconditionally
	// even though StealEnabled once gated it: work stealing itself happens
	// inside ClaimBatch and never consulted that flag, so all the flag ever
	// gated was a loop that did nothing. Gating the poison sweep on it would
	// mean a deployment with stealing disabled never dead-letters, and its
	// poison entries accumulate until MaxPELSize stalls the group.
	m.wg.Add(1)
	go m.runPoisonSweepLoop(backgroundCtx)

	if len(unrecordedQueues) > 0 {
		m.wg.Add(1)
		go m.runConfiguredQueueRecorder(backgroundCtx, unrecordedQueues)
	}

	// Start consumer cleanup
	m.wg.Add(1)
	go m.runCleanupLoop() //nolint:contextcheck // goroutine manages its own context lifecycle

	// Start retention
	m.wg.Add(1)
	go m.runRetentionLoop() //nolint:contextcheck // goroutine manages its own context lifecycle

	// Start ephemeral queue cleanup
	m.wg.Add(1)
	go m.runEphemeralCleanupLoop() //nolint:contextcheck // goroutine manages its own context lifecycle

	m.logger.Info("queue-based queue manager started")
	return nil
}

func (m *Manager) syncQueueReplicationAssignments(ctx context.Context) error {
	queues, err := m.queueStore.ListQueues(ctx)
	if err != nil {
		return err
	}

	for _, queueCfg := range queues {
		if err := m.validateQueueReplication(ctx, queueCfg); err != nil {
			return err
		}
	}

	return nil
}

func (m *Manager) validateQueueReplication(ctx context.Context, queueCfg types.QueueConfig) error {
	return m.queueControl.validateQueueReplication(ctx, queueCfg)
}

func (m *Manager) replicationWriteReadiness(queueName string) error {
	return m.queueControl.replicationWriteReadiness(queueName)
}

// ensureReservedQueues creates queues from config or the default mqtt queue if
// no config provided. It returns the replicated ones whose settings could not
// yet be recorded in their Raft log, for the recorder to retry.
func (m *Manager) ensureReservedQueues(ctx context.Context) ([]types.QueueConfig, error) {
	// If no queue configs provided, use the default mqtt queue
	configs := m.config.QueueConfigs
	if len(configs) == 0 {
		configs = []types.QueueConfig{types.MQTTQueueConfig()}
	}

	var unrecorded []types.QueueConfig
	for _, cfg := range configs {
		if err := m.validateQueueReplication(ctx, cfg); err != nil {
			return nil, err
		}
		if cfg.Replication.Enabled && !m.tryRecordConfiguredQueue(ctx, cfg, 1) {
			unrecorded = append(unrecorded, cfg)
		}
		if err := m.queueStore.CreateQueue(ctx, cfg); err != nil {
			if !errors.Is(err, storage.ErrQueueAlreadyExists) {
				return nil, err
			}
		}
		if m.coordinator() != nil && !cfg.Replication.Enabled {
			if err := m.coordinator().EnsureQueue(ctx, cfg); err != nil {
				return nil, err
			}
		}

		m.logger.Info("queue ready",
			slog.String("queue", cfg.Name),
			slog.Any("topics", cfg.Topics),
			slog.Bool("reserved", cfg.Reserved))
	}

	return unrecorded, nil
}

// Stop stops the manager and all workers.
// Stop shuts the manager down and reports whether that completed cleanly.
//
// Capture drains first. Its workers append through the queue store, schedule
// delivery, and on replicated queues call the Raft coordinator, so those have to
// outlive the drain rather than the other way round.
//
// A returned ErrCaptureStillRunning means a capture worker is still inside the
// queue store and could not be interrupted. Everything it touches — the store
// above all — must then be left alone: closing it underneath an in-flight append
// is a use-after-close, and leaking the handle into process exit is the cheaper
// outcome.
func (m *Manager) Stop() error {
	// Bounded: a stalled store delays shutdown by at most the drain timeout.
	quiesced := m.capture.Stop()

	m.delivery.Stop()

	m.stopOnce.Do(func() {
		close(m.stopCh)
		if m.backgroundCancel != nil {
			// Cancel before waiting. A worker blocked inside a dead-letter
			// transfer never reaches its select, so closing stopCh alone leaves
			// Stop waiting for as long as the destination takes.
			m.backgroundCancel()
		}
	})

	m.wg.Wait()

	if !quiesced {
		// Deliberately skip the Raft coordinator too: a worker still running may
		// be mid-append on a replicated queue and would then be using it.
		m.logger.Error("queue manager stopped with capture still running; its resources were left open",
			slog.String("reason", "a queue store did not return within the capture drain timeout"))
		return ErrCaptureStillRunning
	}

	// Stop Raft manager if enabled
	if m.coordinator() != nil {
		if err := m.coordinator().Stop(); err != nil {
			m.logger.Error("failed to stop raft manager", slog.String("error", err.Error()))
		}
	}

	m.shutdownComplete.Store(true)
	m.logger.Info("queue-based queue manager stopped")
	return nil
}

// ShutdownComplete reports whether Stop finished with every capture worker out
// of the queue store.
//
// It gates releasing anything the manager shares with those workers, the queue
// store above all. An append already in flight cannot be cancelled — the store
// takes no context — so Stop bounds its wait rather than hanging, and a worker
// may outlive it. Closing the store then would be a use-after-close on a segment
// that worker still holds. Callers that own such a resource must consult this
// and leak the handle instead; the process is exiting either way.
func (m *Manager) ShutdownComplete() bool {
	return m.shutdownComplete.Load()
}

// SetRaftManager sets the Raft replication manager.
func (m *Manager) SetRaftManager(rm *raft.Manager) {
	coordinator := raft.NewLogicalGroupCoordinator(rm, m.logger)
	m.replication.set(coordinator)
	m.groupReplicator = coordinator
	if m.raftGroupStore != nil {
		m.raftGroupStore.SetCoordinator(coordinator)
	}
	m.raftManager = rm
}

// SetRaftCoordinator sets queue-aware Raft coordinator.
func (m *Manager) SetRaftCoordinator(rc raft.QueueCoordinator) {
	m.replication.set(rc)
	m.groupReplicator = rc
	if m.raftGroupStore != nil {
		m.raftGroupStore.SetCoordinator(rc)
	}
}

// GetRaftManager returns the Raft replication manager.
func (m *Manager) GetRaftManager() *raft.Manager {
	return m.raftManager
}

// QueueStore returns the queue store used by the manager.
func (m *Manager) QueueStore() storage.QueueStore {
	return m.queueStore
}

// ProtectedQueueContracts returns a snapshot of the currently registered
// immutable queue contracts.
func (m *Manager) ProtectedQueueContracts() []types.QueueConfig {
	m.protected.mu.RLock()
	defer m.protected.mu.RUnlock()

	contracts := make([]types.QueueConfig, 0, len(m.protected.contracts))
	for _, contract := range m.protected.contracts {
		contracts = append(contracts, cloneQueueConfig(contract))
	}
	return contracts
}

// ReplaceProtectedQueueContracts validates and atomically replaces the
// immutable queue-contract registry. Queue mutations and exact publishes are
// blocked for the duration, so no operation can enter between persisted-state
// validation and the registry swap.
func (m *Manager) ReplaceProtectedQueueContracts(ctx context.Context, contracts []types.QueueConfig) error {
	next, err := buildProtectedQueueContracts(contracts)
	if err != nil {
		return err
	}

	m.protected.mu.Lock()
	defer m.protected.mu.Unlock()
	if err := m.validateProtectedQueueContractsLocked(ctx, next); err != nil {
		return err
	}
	m.protected.contracts = next
	m.protected.configErr = nil
	return nil
}

// NarrowProtectedQueueContracts replaces the registry with an exact subset of
// the already-installed contracts without reading queue storage. It is used to
// remove stale contracts after another subsystem has atomically committed its
// new authorization snapshot; unlike ReplaceProtectedQueueContracts, this
// finalization step cannot fail because of storage I/O.
func (m *Manager) NarrowProtectedQueueContracts(contracts []types.QueueConfig) error {
	next, err := buildProtectedQueueContracts(contracts)
	if err != nil {
		return err
	}

	m.protected.mu.Lock()
	defer m.protected.mu.Unlock()
	for name, contract := range next {
		installed, ok := m.protected.contracts[name]
		if !ok {
			return fmt.Errorf("protected queue contract %q is not installed", name)
		}
		if err := protectedQueueContractMismatch(installed, contract); err != nil {
			return fmt.Errorf("protected queue contract %q differs from installed contract: %w", name, err)
		}
	}
	m.protected.contracts = next
	m.protected.configErr = nil
	return nil
}

// ValidateProtectedQueueContracts verifies every registered contract against
// the persisted queue configuration.
func (m *Manager) ValidateProtectedQueueContracts(ctx context.Context) error {
	m.protected.mu.RLock()
	defer m.protected.mu.RUnlock()
	if m.protected.configErr != nil {
		return m.protected.configErr
	}
	return m.validateProtectedQueueContractsLocked(ctx, m.protected.contracts)
}

func buildProtectedQueueContracts(contracts []types.QueueConfig) (map[string]types.QueueConfig, error) {
	protected := make(map[string]types.QueueConfig, len(contracts))
	for _, contract := range contracts {
		if contract.Name == "" {
			return nil, fmt.Errorf("protected queue contract name cannot be empty")
		}
		if _, exists := protected[contract.Name]; exists {
			return nil, fmt.Errorf("protected queue contract %q is duplicated", contract.Name)
		}
		if err := protectedQueueContractMismatch(contract, contract); err != nil {
			return nil, fmt.Errorf("invalid protected queue contract %q: %w", contract.Name, err)
		}
		protected[contract.Name] = cloneQueueConfig(contract)
	}
	return protected, nil
}

func (m *Manager) validateProtectedQueueContractsLocked(ctx context.Context, contracts map[string]types.QueueConfig) error {
	if len(contracts) > 0 {
		if _, err := m.records.durableStore(); err != nil {
			return err
		}
	}

	names := make([]string, 0, len(contracts))
	for name := range contracts {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		persisted, err := m.queueStore.GetQueue(ctx, name)
		if err != nil {
			return fmt.Errorf("%w: load queue %q: %v", ErrProtectedQueueContractDrift, name, err)
		}
		if persisted == nil {
			return fmt.Errorf("%w: load queue %q: %v", ErrProtectedQueueContractDrift, name, storage.ErrQueueNotFound)
		}
		if err := protectedQueueContractMismatch(contracts[name], *persisted); err != nil {
			return fmt.Errorf("%w: %v", ErrProtectedQueueContractDrift, err)
		}
	}
	return nil
}

func (m *Manager) coordinator() queueRaftCoordinator { return m.replication.get() }

// storeSupportsDurableSync reports whether one append can be made durable on
// its own, which is the barrier the fsync acknowledgement policy depends on.
func storeSupportsDurableSync(queueStore storage.QueueStore) bool {
	durableStore, ok := queueStore.(storage.DurableQueueStore)
	return ok && durableStore.SupportsDurableSync()
}

// ValidateProtectedQueueContract compares the persisted fields that define an
// exact internal publisher's safety and replay guarantees. MaxDepth is
// deliberately excluded because stream depth is not currently enforced.
func ValidateProtectedQueueContract(expected, persisted types.QueueConfig) error {
	if err := protectedQueueContractMismatch(expected, persisted); err != nil {
		return fmt.Errorf("%w: %v", ErrProtectedQueueContractDrift, err)
	}
	return nil
}

func protectedQueueContractMismatch(expected, persisted types.QueueConfig) error {
	target := expected.Name
	switch {
	case expected.Type != types.QueueTypeStream:
		return fmt.Errorf("protected queue %q must be configured as a stream, got %q", target, expected.Type)
	case !expected.Durable:
		return fmt.Errorf("protected queue %q must be configured as durable", target)
	case !expected.Reserved:
		return fmt.Errorf("protected queue %q must be configured as reserved", target)
	case expected.Replication.Enabled:
		return fmt.Errorf("protected queue %q must not configure replication", target)
	case expected.MaxMessageSize <= 0:
		return fmt.Errorf("protected queue %q must configure a positive limits.max_message_size", target)
	case persisted.Name != expected.Name:
		return protectedQueueFieldMismatch(target, "name", persisted.Name, expected.Name)
	case !slices.Equal(persisted.Topics, expected.Topics):
		return protectedQueueFieldMismatch(target, "topics", persisted.Topics, expected.Topics)
	case persisted.Type != types.QueueTypeStream:
		return fmt.Errorf("protected queue %q must be a stream, got %q", target, persisted.Type)
	case !persisted.Durable:
		return fmt.Errorf("protected queue %q must be durable", target)
	case !persisted.Reserved:
		return fmt.Errorf("protected queue %q must be reserved", target)
	case persisted.Replication.Enabled:
		return fmt.Errorf("protected queue %q must not enable replication", target)
	case persisted.Type != expected.Type:
		return protectedQueueFieldMismatch(target, "type", persisted.Type, expected.Type)
	case persisted.Durable != expected.Durable:
		return protectedQueueFieldMismatch(target, "durable", persisted.Durable, expected.Durable)
	case persisted.Reserved != expected.Reserved:
		return protectedQueueFieldMismatch(target, "reserved", persisted.Reserved, expected.Reserved)
	case persisted.Replication.Enabled != expected.Replication.Enabled:
		return protectedQueueFieldMismatch(target, "replication.enabled", persisted.Replication.Enabled, expected.Replication.Enabled)
	case persisted.Retention.RetentionTime != expected.Retention.RetentionTime:
		return protectedQueueFieldMismatch(target, "retention.max_age", persisted.Retention.RetentionTime, expected.Retention.RetentionTime)
	case persisted.Retention.RetentionBytes != expected.Retention.RetentionBytes:
		return protectedQueueFieldMismatch(target, "retention.max_length_bytes", persisted.Retention.RetentionBytes, expected.Retention.RetentionBytes)
	case persisted.Retention.RetentionMessages != expected.Retention.RetentionMessages:
		return protectedQueueFieldMismatch(target, "retention.max_length_messages", persisted.Retention.RetentionMessages, expected.Retention.RetentionMessages)
	case persisted.MaxMessageSize != expected.MaxMessageSize:
		return protectedQueueFieldMismatch(target, "limits.max_message_size", persisted.MaxMessageSize, expected.MaxMessageSize)
	case persisted.MessageTTL != expected.MessageTTL:
		return protectedQueueFieldMismatch(target, "limits.message_ttl", persisted.MessageTTL, expected.MessageTTL)
	default:
		return nil
	}
}

func protectedQueueFieldMismatch(target, field string, got, want any) error {
	return fmt.Errorf("protected queue %q field %s is %v, want %v", target, field, got, want)
}

func cloneQueueConfig(config types.QueueConfig) types.QueueConfig {
	config.Topics = append([]string(nil), config.Topics...)
	return config
}

// GroupStore returns the consumer group store used by the manager.
func (m *Manager) GroupStore() storage.ConsumerGroupStore {
	return m.groupStore
}

// --- Queue Operations ---

// CreateQueue creates a new queue.
func (m *Manager) CreateQueue(ctx context.Context, config types.QueueConfig) error {
	return m.queueControl.CreateQueue(ctx, config)
}

// UpdateQueue updates an existing queue.
func (m *Manager) UpdateQueue(ctx context.Context, config types.QueueConfig) error {
	// An update can introduce a filter that never matches just as a creation
	// can, silently unbinding a queue that was working.
	if err := types.ValidateTopicFilters(config.Topics); err != nil {
		return err
	}
	if err := m.validateQueueAckDurability(config); err != nil {
		return err
	}
	m.protected.mu.RLock()
	defer m.protected.mu.RUnlock()
	if err := m.protected.validateMutationLocked(config); err != nil {
		return err
	}

	// Placement is checked before replication validation, which records the
	// queue's group with the coordinator: a refused move must not have
	// reassigned the queue already.
	current, err := m.queueStore.GetQueue(ctx, config.Name)
	if err != nil {
		return err
	}
	if replicationPlacement(*current) != replicationPlacement(config) {
		return fmt.Errorf("%w: queue %q", ErrReplicationPlacementImmutable, config.Name)
	}
	if err := m.validateQueueReplication(ctx, config); err != nil {
		return err
	}

	replicatedNow := current.Replication.Enabled
	replicatedNext := config.Replication.Enabled

	if replicatedNow && (m.coordinator() == nil || !m.coordinator().IsEnabled()) {
		return fmt.Errorf("%w: cannot update replicated queue %q", ErrReplicationUnavailable, config.Name)
	}
	shouldReplicate := replicatedNow || replicatedNext
	if shouldReplicate {
		if err := m.coordinator().ApplyUpdateQueue(ctx, config); err != nil {
			return err
		}
		// Keep local view in sync immediately.
		if err := m.queueStore.UpdateQueue(ctx, config); err != nil && !errors.Is(err, storage.ErrQueueNotFound) {
			return err
		}
	} else {
		if err := m.queueStore.UpdateQueue(ctx, config); err != nil {
			return err
		}
	}

	// Keep the coordinator's view of the queue's settings current. Its group
	// cannot change here; placement was checked above.
	if m.coordinator() != nil {
		if err := m.coordinator().UpdateQueue(ctx, config); err != nil {
			return err
		}
	}

	return nil
}

// replicationPlacement names where a queue's records live: locally, or in one
// Raft group, with an unnamed group meaning the default one.
func replicationPlacement(config types.QueueConfig) string {
	if !config.Replication.Enabled {
		return ""
	}
	if group := strings.TrimSpace(config.Replication.Group); group != "" {
		return group
	}
	return raft.DefaultGroupID
}

// GetOrCreateQueue gets or creates a queue with default configuration.
func (m *Manager) GetOrCreateQueue(ctx context.Context, queueName string, topics ...string) (*types.QueueConfig, error) {
	// Try to get existing
	config, err := m.queueStore.GetQueue(ctx, queueName)
	if err == nil {
		return config, nil
	}

	if !errors.Is(err, storage.ErrQueueNotFound) {
		return nil, err
	}

	// Create with ephemeral config (auto-created queues are ephemeral)
	defaultConfig := types.DefaultEphemeralQueueConfig(queueName, topics...)
	if err := m.CreateQueue(ctx, defaultConfig); err != nil {
		if !errors.Is(err, storage.ErrQueueAlreadyExists) {
			return nil, err
		}
	}

	return m.queueStore.GetQueue(ctx, queueName)
}

// DeleteQueue deletes a queue.
func (m *Manager) DeleteQueue(ctx context.Context, queueName string) error {
	m.protected.mu.RLock()
	defer m.protected.mu.RUnlock()
	if _, protected := m.protected.contracts[queueName]; protected {
		return fmt.Errorf("%w: queue %q cannot be deleted", ErrProtectedQueueMutation, queueName)
	}
	if _, configured := m.queueControl.configuredReplicated[queueName]; configured {
		return fmt.Errorf("%w: remove queue %q from the configuration instead", ErrConfiguredQueueDeletion, queueName)
	}

	queueCfg, err := m.queueStore.GetQueue(ctx, queueName)
	if err != nil {
		return err
	}

	if queueCfg.Replication.Enabled {
		if err := m.replicationWriteReadiness(queueName); err != nil {
			return err
		}
		if !m.coordinator().IsLeaderForQueue(queueName) {
			return fmt.Errorf("%w: queue %q deletion must run on its raft leader", ErrReplicationUnavailable, queueName)
		}
		if err := m.coordinator().ApplyDeleteQueue(ctx, queueName); err != nil {
			return err
		}
		// Ensure local deletion even with async apply/mocks.
		if err := m.queueStore.DeleteQueue(ctx, queueName); err != nil && !errors.Is(err, storage.ErrQueueNotFound) {
			return err
		}
	} else {
		if err := m.queueStore.DeleteQueue(ctx, queueName); err != nil {
			return err
		}
	}

	if m.coordinator() != nil {
		if err := m.coordinator().DeleteQueue(ctx, queueName); err != nil {
			return err
		}
	}
	m.delivery.Unschedule(queueName)
	return nil
}

// GetQueue returns the configuration for a queue.
func (m *Manager) GetQueue(ctx context.Context, queueName string) (*types.QueueConfig, error) {
	return m.queueStore.GetQueue(ctx, queueName)
}

// ListQueues returns all queue configurations.
func (m *Manager) ListQueues(ctx context.Context) ([]types.QueueConfig, error) {
	return m.queueStore.ListQueues(ctx)
}

// --- Publish Operations ---

// Publish adds a message to all queues whose topic patterns match the topic.
// This is the NATS JetQueue-style "multi-queue" routing.
// The delivery engine routes appended records to remote consumers when needed.
// It borrows msg for the duration of the call: the core clones it into the
// record each matching queue stores.
func (m *Manager) Publish(ctx context.Context, msg *message.Envelope) error {
	return m.PublishCommand(ctx, QueuePublishCommand{Envelope: msg})
}

// PublishCommand is Publish with the routing controls a peer supplies. It
// borrows cmd.Envelope.
func (m *Manager) PublishCommand(ctx context.Context, cmd QueuePublishCommand) error {
	if err := validateEnvelope(cmd.Envelope); err != nil {
		return err
	}

	switch cmd.Mode {
	case types.PublishLocal, types.PublishForwarded:
		return m.publishLocal(ctx, cmd)
	}

	targets, err := m.resolvePublishTargets(ctx, cmd)
	if err != nil {
		return err
	}
	if len(targets) == 0 {
		m.logger.Debug("no queues match topic", slog.String("topic", cmd.Envelope.Topic))
		return nil
	}

	return m.publishToTargets(ctx, cmd.Envelope, targets, fanoutStrict)
}

// PublishToMatchingQueues captures an ordinary pub/sub publish in existing
// queues whose configured topic patterns match it. Unlike Publish, it never
// auto-creates a queue when no pattern matches.
//
// It resolves the matching queues on the caller's goroutine — that is an
// in-memory index lookup — and then hands the storage work to the capture
// dispatcher. Enqueueing never blocks, so a queue whose store stalls can no
// longer delay the subscribers of a matching topic or the publisher's
// acknowledgement.
//
// The returned error therefore reports only what is known before the append is
// attempted: that the matching queues could not be resolved. An append that
// fails or is dropped afterwards is reported through queues.capture_failures
// and queues.capture_dropped, which is the only signal capture has.
func (m *Manager) PublishToMatchingQueues(ctx context.Context, msg *message.Envelope) error {
	if err := validateEnvelope(msg); err != nil {
		return err
	}
	// A target dropped during resolution loses a message as surely as a failed
	// append, and each lost queue counts. A resolution error is the one coarse
	// case: the set of queues that would have matched is unknown, so it counts
	// once.
	targets, unresolved, err := m.resolveMatchingPublishTargets(ctx, msg.Topic)
	if err != nil {
		m.metrics.RecordCaptureFailure()
		return err
	}
	for range unresolved {
		m.metrics.RecordCaptureFailure()
	}
	if len(targets) == 0 {
		return nil
	}

	// Protocol brokers release or reuse their buffers after this call and the
	// dispatcher runs long after it returns, so each job takes an envelope of
	// its own. Clone shares the payload buffer by reference and retains it, so
	// N jobs hold one copy of the payload between them rather than N — which is
	// what the flattened request this replaced had to deep-copy field by field.
	//
	// The dispatcher owns every envelope it is handed and releases it on each
	// path out: applied, drained at shutdown, or dropped.
	//
	// One job per target, so each queue is ordered by its own lane and a
	// stalled queue cannot hold up captures into the others.
	for i := range targets {
		m.capture.enqueue(captureJob{envelope: msg.Clone(), target: &targets[i]})
	}
	if m.cluster != nil {
		m.capture.enqueue(captureJob{envelope: msg.Clone()})
	}

	return nil
}

// fanoutPolicy decides what a failing target means for the targets beside it.
type fanoutPolicy uint8

const (
	// fanoutStrict abandons the publish at the first target that cannot be
	// written. It is what an addressed publish needs: a write policy that
	// rejects a publication promises nothing was written, so the caller can
	// retry against the leader without duplicating a record this node already
	// appended. A leader rejection is therefore reported before any append runs.
	fanoutStrict fanoutPolicy = iota
	// fanoutBestEffort attempts every target and joins the failures. It is what
	// topic capture needs: the fanout is broker policy applied to whichever
	// queues happen to match, not something the publisher asked for, so one
	// unavailable queue must not suppress capture into unrelated healthy ones.
	// Nothing retries a capture, so a partial write is the best available
	// outcome rather than a duplicate risk.
	fanoutBestEffort
)

// writeToTargets routes one publish to every queue whose pattern matched it,
// without any cluster forwarding.
func (m *Manager) writeToTargets(
	ctx context.Context,
	msg *message.Envelope,
	targets []queuePublishTarget,
	policy fanoutPolicy,
) error {
	localTargets := make([]queuePublishTarget, 0, len(targets))
	forwardTargets := make(map[string][]string)
	errs := make([]error, 0)
	for _, target := range targets {
		replicated := target.config != nil && target.config.Replication.Enabled

		if !replicated {
			localTargets = append(localTargets, target)
			continue
		}
		if err := m.replicationWriteReadiness(target.name); err != nil {
			errs = append(errs, err)
			continue
		}

		if m.coordinator().IsLeaderForQueue(target.name) {
			localTargets = append(localTargets, target)
			continue
		}

		switch m.writePolicy {
		case WritePolicyReject:
			if leaderAddr := m.coordinator().LeaderForQueue(target.name); leaderAddr != "" {
				errs = append(errs, fmt.Errorf("queue %q: raft leader is at %s", target.name, leaderAddr))
				continue
			}
			errs = append(errs, fmt.Errorf("queue %q: raft leader unavailable", target.name))
		case WritePolicyForward:
			leaderID := m.coordinator().LeaderIDForQueue(target.name)
			if leaderID == "" {
				errs = append(errs, fmt.Errorf("queue %q: raft leader unavailable", target.name))
				continue
			}
			forwardTargets[leaderID] = append(forwardTargets[leaderID], target.name)
		case WritePolicyLocal:
			errs = append(errs, fmt.Errorf("%w: queue %q uses local", ErrReplicationWritePolicy, target.name))
		default:
			errs = append(errs, fmt.Errorf("%w: queue %q uses %q", ErrReplicationWritePolicy, target.name, m.writePolicy))
		}
	}

	// A classification failure is reported before anything is written, so a
	// strict caller that rejects a publication really did reject it.
	if policy == fanoutStrict && len(errs) > 0 {
		return errors.Join(errs...)
	}

	// Store locally in queues handled by this node. publishLocalToTargets
	// already attempts every target and joins their errors.
	if err := m.publishLocalToTargets(ctx, msg, localTargets); err != nil {
		errs = append(errs, err)
		if policy == fanoutStrict {
			return errors.Join(errs...)
		}
	}

	// Forward leader-owned queue targets to appropriate remote leaders.
	for leaderID, targetQueues := range forwardTargets {
		if err := m.forwardPublishToLeader(ctx, msg, leaderID, targetQueues); err != nil {
			errs = append(errs, err)
			if policy == fanoutStrict {
				return errors.Join(errs...)
			}
		}
	}

	return errors.Join(errs...)
}

// publishToTargets writes the targets and then forwards the publish to nodes
// holding queues this node does not know. The two halves are separable because
// the forward is per publish rather than per target: capture dispatches them as
// independent jobs so a queue can be ordered by name.
func (m *Manager) publishToTargets(
	ctx context.Context,
	msg *message.Envelope,
	targets []queuePublishTarget,
	policy fanoutPolicy,
) error {
	err := m.writeToTargets(ctx, msg, targets, policy)

	// Preserve legacy forwarding for queues known only by remote nodes.
	if m.cluster != nil {
		m.forwardToRemoteNodes(ctx, msg)
	}

	return err
}

// PublishToDurableStream appends to exactly queueName and establishes a
// per-queue durability barrier before returning success. The target must be a
// reserved, durable, non-replicated stream. This method never performs topic
// fanout and never auto-creates a queue.
//
// The contract snapshot is copied out of the registry before any storage work
// starts. Holding the protected registry lock across the append would let one fsync block
// every contract reload, and a reload waiting for the write lock would in turn
// stall every subsequent publish.
// PublishToDurableStream is the facade a protocol adapter depends on for an
// exact, durable append to a reserved stream.
//
// It stays exported while the plain append wrappers do not: adapters speak this
// vocabulary, and pushing them onto AppendCommand would spread the core's
// command surface into every protocol package. It carries no state logic of its
// own — it builds one command and hands it to the core.
func (m *Manager) PublishToDurableStream(ctx context.Context, queueName string, msg *message.Envelope) error {
	_, err := m.stateMachine.Append(ctx, AppendCommand{
		QueueName:               queueName,
		Envelopes:               []*message.Envelope{msg},
		RequireProtectedDurable: true,
	})
	return err
}

// HandleQueuePublish implements cluster.QueueHandler.HandleQueuePublish. The
// cluster package cannot name QueuePublishCommand — queue imports cluster, not
// the other way round — so the command's fields cross that boundary
// individually and are reassembled here.
func (m *Manager) HandleQueuePublish(
	ctx context.Context, msg *message.Envelope, mode types.PublishMode, forcedTargets []string,
) error {
	return m.PublishCommand(ctx, QueuePublishCommand{
		Envelope:      msg,
		Mode:          mode,
		ForcedTargets: forcedTargets,
	})
}

func (m *Manager) publishLocal(ctx context.Context, cmd QueuePublishCommand) error {
	targets, err := m.resolvePublishTargets(ctx, cmd)
	if err != nil {
		return err
	}
	return m.publishLocalToTargets(ctx, cmd.Envelope, targets)
}

type queuePublishTarget struct {
	name   string
	config *types.QueueConfig
}

func (m *Manager) resolvePublishTargets(ctx context.Context, cmd QueuePublishCommand) ([]queuePublishTarget, error) {
	topic := cmd.Envelope.Topic
	forcedTargets := cmd.ForcedTargets
	if len(forcedTargets) > 0 {
		targets := make([]queuePublishTarget, 0, len(forcedTargets))
		for _, queueName := range forcedTargets {
			queueConfig, err := m.queueStore.GetQueue(ctx, queueName)
			if err != nil {
				m.logger.Warn("failed to resolve forced queue target",
					slog.String("queue", queueName),
					slog.String("error", err.Error()))
				continue
			}
			targets = append(targets, queuePublishTarget{
				name:   queueName,
				config: queueConfig,
			})
		}
		return targets, nil
	}

	targets, _, err := m.resolveMatchingPublishTargets(ctx, topic)
	if err != nil {
		return nil, err
	}

	if len(targets) == 0 {
		m.logger.Debug("no queues match topic, creating new queue", slog.String("topic", topic))
		queueName, queuePattern := autoQueueFromTopic(topic)
		if _, err := m.GetOrCreateQueue(ctx, queueName, queuePattern); err != nil {
			m.logger.Error("failed to create ephemeral queue", slog.String("topic", topic), slog.String("error", err.Error()))
			return nil, err
		}
		created, _, err := m.resolveMatchingPublishTargets(ctx, topic)
		return created, err
	}

	return targets, nil
}

// resolveMatchingPublishTargets returns the queues whose patterns match the
// topic. It also reports how many matched but could not be resolved: their
// configuration was unreadable, so the publish will not reach them. Dropping
// those silently is what made a capture loss invisible, so the count is returned
// rather than only logged.
func (m *Manager) resolveMatchingPublishTargets(ctx context.Context, topic string) ([]queuePublishTarget, int, error) {
	queues, err := m.queueStore.FindMatchingQueues(ctx, topic)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to find matching queues: %w", err)
	}

	unresolved := 0
	targets := make([]queuePublishTarget, 0, len(queues))
	for _, queueName := range queues {
		queueConfig, err := m.queueStore.GetQueue(ctx, queueName)
		if err != nil {
			m.logger.Warn("failed to get queue config", slog.String("queue", queueName), slog.String("error", err.Error()))
			unresolved++
			continue
		}
		targets = append(targets, queuePublishTarget{
			name:   queueName,
			config: queueConfig,
		})
	}

	return targets, unresolved, nil
}

func (m *Manager) publishLocalToTargets(ctx context.Context, msg *message.Envelope, targets []queuePublishTarget) error {
	errs := make([]error, 0)
	for _, target := range targets {
		if err := m.appendLocalTarget(ctx, msg, target); err != nil {
			errs = append(errs, err)
			continue
		}
		m.delivery.Schedule(target.name)
	}

	return errors.Join(errs...)
}

func (m *Manager) appendLocalTarget(ctx context.Context, msg *message.Envelope, target queuePublishTarget) error {
	queueName := target.name
	queueConfig := target.config
	if queueConfig == nil {
		return fmt.Errorf("append to queue %q: missing queue configuration", queueName)
	}
	_, err := m.records.appendResolved(ctx, queueName, msg, *queueConfig)
	return err
}

func (m *Manager) validateQueueAckDurability(queueConfig types.QueueConfig) error {
	return m.queueControl.validateQueueAckDurability(queueConfig)
}

func autoQueueFromTopic(topic string) (queueName, pattern string) {
	if strings.HasPrefix(topic, "$queue/") {
		rest := strings.TrimPrefix(topic, "$queue/")
		if rest != "" {
			parts := strings.SplitN(rest, "/", 2)
			if parts[0] != "" {
				queueName = parts[0]
				return queueName, "$queue/" + queueName + "/#"
			}
		}
	}

	return topic, topic
}

// forwardToRemoteNodes forwards a publish to nodes holding consumers for a
// queue this node does not know.
//
// A queue known here already has exactly one delivery path: the delivery engine
// routes non-replicated records to remote consumers, and Raft makes replicated
// records available on the consumer's node. Forwarding such a publish as well
// would append a second copy remotely, so only unknown queues are forwarded.
func (m *Manager) forwardToRemoteNodes(ctx context.Context, msg *message.Envelope) {
	// Get all consumers from the cluster
	consumers, err := m.cluster.ListAllQueueConsumers(ctx)
	if err != nil {
		m.logger.Debug("failed to list cluster consumers for forwarding",
			slog.String("error", err.Error()))
		return
	}

	queueExistsCache := make(map[string]bool)
	queueExists := func(queueName string) bool {
		if exists, ok := queueExistsCache[queueName]; ok {
			return exists
		}

		_, err := m.queueStore.GetQueue(ctx, queueName)
		if err == nil {
			queueExistsCache[queueName] = true
			return true
		}
		if !errors.Is(err, storage.ErrQueueNotFound) {
			m.logger.Warn("failed to check queue existence for forwarding",
				slog.String("queue", queueName),
				slog.String("error", err.Error()))
		}

		queueExistsCache[queueName] = false
		return false
	}

	nodesByQueue := make(map[string][]string)
	for _, c := range consumers {
		if c.ProxyNodeID == m.localNodeID || queueExists(c.QueueName) {
			continue
		}
		if matchesTopic("$queue/"+c.QueueName+"/#", msg.Topic) {
			nodesByQueue[c.QueueName] = append(nodesByQueue[c.QueueName], c.ProxyNodeID)
		}
	}

	if m.distributionMode == DistributionReplicate {
		m.forwardToEachNode(ctx, msg, nodesByQueue)
		return
	}
	for queueName, nodes := range nodesByQueue {
		m.forwardToOneNode(ctx, msg, queueName, nodes)
	}
}

// forwardToOneNode stores the message on one node that has the queue, which
// delivers it to the consumers of every node. A second node would store and
// deliver a second copy, so it is used only when the first cannot take it. The
// order is fixed to keep the messages of a queue in one log.
func (m *Manager) forwardToOneNode(ctx context.Context, msg *message.Envelope, queueName string, nodes []string) {
	slices.Sort(nodes)
	for _, nodeID := range slices.Compact(nodes) {
		if m.forwardToNode(ctx, msg, nodeID, []string{queueName}) {
			return
		}
	}
}

// forwardToEachNode stores the message on every node with a consumer. In
// replicate mode a node delivers only what its own log holds.
func (m *Manager) forwardToEachNode(ctx context.Context, msg *message.Envelope, nodesByQueue map[string][]string) {
	forwarded := make(map[string]bool)
	for _, nodes := range nodesByQueue {
		for _, nodeID := range nodes {
			if !forwarded[nodeID] {
				forwarded[nodeID] = true
				m.forwardToNode(ctx, msg, nodeID, nil)
			}
		}
	}
}

func (m *Manager) forwardToNode(ctx context.Context, msg *message.Envelope, nodeID string, targetQueues []string) bool {
	if err := m.cluster.ForwardQueuePublish(ctx, nodeID, msg, targetQueues, false); err != nil {
		m.logger.Warn("failed to forward publish to remote node",
			slog.String("node", nodeID),
			slog.String("topic", msg.Topic),
			slog.String("error", err.Error()))
		return false
	}
	m.logger.Debug("forwarded publish to remote node",
		slog.String("node", nodeID),
		slog.String("topic", msg.Topic))
	return true
}

// matchesTopic checks if a filter pattern matches a topic using MQTT wildcard rules.
func matchesTopic(filter, topic string) bool {
	return topics.TopicMatch(filter, topic)
}

// --- Subscribe Operations ---

// SubscribeWithCursor adds a consumer with explicit cursor positioning.
func (m *Manager) SubscribeWithCursor(ctx context.Context, queueName, pattern string, clientID, groupID, proxyNodeID string, cursor *types.CursorOption) error {
	return m.subscribeWithCursor(ctx, queueName, pattern, clientID, groupID, proxyNodeID, cursor, true)
}

// SubscribeExistingWithCursor adds a consumer to an existing queue without
// creating the queue or changing its configured type.
func (m *Manager) SubscribeExistingWithCursor(ctx context.Context, queueName, pattern string, clientID, groupID, proxyNodeID string, cursor *types.CursorOption) error {
	return m.subscribeWithCursor(ctx, queueName, pattern, clientID, groupID, proxyNodeID, cursor, false)
}

func (m *Manager) subscribeWithCursor(ctx context.Context, queueName, pattern string, clientID, groupID, proxyNodeID string, cursor *types.CursorOption, allowQueueMutation bool) error {
	if proxyNodeID == "" && m.localNodeID != "" {
		proxyNodeID = m.localNodeID
	}

	mode := types.GroupModeQueue
	if cursor != nil && cursor.Mode != "" {
		mode = cursor.Mode
	}
	if cursor == nil || cursor.Position == types.CursorDefault {
		if mode != types.GroupModeStream {
			return m.subscribe(ctx, queueName, pattern, clientID, groupID, proxyNodeID, allowQueueMutation)
		}
		cursor = &types.CursorOption{Position: types.CursorDefault, Mode: mode}
	}

	var (
		queueCfg *types.QueueConfig
		err      error
	)
	if allowQueueMutation {
		queueTopicPattern := "$queue/" + queueName + "/#"
		queueCfg, err = m.GetOrCreateQueue(ctx, queueName, queueTopicPattern)
	} else {
		queueCfg, err = m.GetQueue(ctx, queueName)
	}
	if err != nil {
		return fmt.Errorf("failed to resolve queue for subscription: %w", err)
	}
	if queueCfg == nil {
		return fmt.Errorf("failed to resolve queue for subscription: %w", storage.ErrQueueNotFound)
	}
	if mode == types.GroupModeStream && queueCfg.Type != types.QueueTypeStream {
		if !allowQueueMutation {
			return fmt.Errorf("%w: %q has type %q", ErrQueueNotStream, queueName, queueCfg.Type)
		}
		queueCfg.Type = types.QueueTypeStream
		if err := m.UpdateQueue(ctx, *queueCfg); err != nil {
			m.logger.Warn("failed to update stream queue config",
				slog.String("queue", queueName),
				slog.String("error", err.Error()))
		}
	}

	if groupID == "" {
		if mode == types.GroupModeStream {
			groupID = clientID
		} else {
			groupID = consumer.DefaultConsumerGroupID(clientID)
		}
	}

	patternGroupID := corebroker.EffectiveConsumerGroupID(groupID, pattern)

	autoCommit := true
	if cursor != nil && cursor.AutoCommit != nil {
		autoCommit = *cursor.AutoCommit
	}

	configureAutoCommit := cursor != nil && cursor.AutoCommit != nil
	group, created, err := m.consumerManager.GetOrCreateConfiguredGroup(ctx, queueName, patternGroupID, pattern, mode, autoCommit, configureAutoCommit)
	if err != nil {
		return err
	}

	// Cursor and committed move together because a seek names the group's whole
	// position: leaving committed behind a forward seek pins retention on a
	// range the group has decided to skip and reports it as unsettled forever,
	// and leaving it ahead of a replay claims records the group is about to
	// deliver again are already settled.
	//
	// Two targeted writes rather than one UpdateConsumerGroup: cursor placement
	// is replicated as its own operation, and a whole-group write would carry
	// PEL and membership a subscribe has no business republishing.
	seek := func(offset uint64) error {
		if err := m.groupStore.UpdateCursor(ctx, queueName, group.ID, offset); err != nil {
			return err
		}
		return m.groupStore.UpdateCommitted(ctx, queueName, group.ID, offset)
	}

	// first and last are creation policies, not reconnect-time seek commands: an
	// existing durable group resumes its stored cursor. An explicit offset or
	// timestamp is a seek and is applied every time it is asked for.
	switch cursor.Position {
	case types.CursorEarliest:
		if created {
			head, err := m.queueStore.Head(ctx, queueName)
			if err == nil {
				if err := seek(head); err != nil {
					return err
				}
			}
		}
	case types.CursorLatest:
		if created {
			tail, err := m.queueStore.Tail(ctx, queueName)
			if err == nil {
				if err := seek(tail); err != nil {
					return err
				}
			}
		}
	case types.CursorOffset:
		head, _ := m.queueStore.Head(ctx, queueName)
		tail, _ := m.queueStore.Tail(ctx, queueName)
		offset := cursor.Offset
		if offset < head {
			offset = head
		}
		if offset > tail {
			offset = tail
		}
		if err := seek(offset); err != nil {
			return err
		}
	case types.CursorTimestamp:
		if !cursor.Timestamp.IsZero() {
			if offset, err := m.offsetByTime(ctx, queueName, cursor.Timestamp); err == nil {
				if err := seek(offset); err != nil {
					return err
				}
			}
		}
	}

	if err := m.consumerManager.RegisterConsumer(ctx, queueName, group.ID, clientID, clientID, proxyNodeID); err != nil {
		return err
	}

	// Clear ephemeral disconnect timestamp since we now have a consumer
	m.clearEphemeralDisconnect(ctx, queueName)

	if m.cluster != nil {
		info := &cluster.QueueConsumerInfo{
			QueueName:    queueName,
			GroupID:      patternGroupID,
			ConsumerID:   clientID,
			ClientID:     clientID,
			Pattern:      pattern,
			Mode:         string(mode),
			ProxyNodeID:  proxyNodeID,
			RegisteredAt: time.Now(),
		}
		if err := m.cluster.RegisterQueueConsumer(ctx, info); err != nil {
			m.logger.Warn("failed to register consumer in cluster",
				slog.String("error", err.Error()),
				slog.String("client", clientID))
		}
	}

	m.trackSubscription(clientID, queueName, patternGroupID)

	m.logger.Info("consumer subscribed with cursor",
		slog.String("queue", queueName),
		slog.String("group", patternGroupID),
		slog.String("client", clientID),
		slog.String("cursor", fmt.Sprintf("%d", cursor.Position)),
		slog.String("mode", string(mode)))

	m.delivery.Schedule(queueName)

	return nil
}

// Subscribe adds a consumer to a stream with optional pattern matching.
func (m *Manager) Subscribe(ctx context.Context, queueName, pattern string, clientID, groupID, proxyNodeID string) error {
	return m.subscribe(ctx, queueName, pattern, clientID, groupID, proxyNodeID, true)
}

// SubscribeExisting adds a consumer to an existing queue without creating it.
func (m *Manager) SubscribeExisting(ctx context.Context, queueName, pattern string, clientID, groupID, proxyNodeID string) error {
	return m.subscribe(ctx, queueName, pattern, clientID, groupID, proxyNodeID, false)
}

func (m *Manager) subscribe(ctx context.Context, queueName, pattern string, clientID, groupID, proxyNodeID string, allowQueueCreation bool) error {
	if proxyNodeID == "" && m.localNodeID != "" {
		proxyNodeID = m.localNodeID
	}

	var (
		queueCfg *types.QueueConfig
		err      error
	)
	if allowQueueCreation {
		// Use $queue/<name>/# as the topic pattern so messages published to
		// $queue/<name>/... are captured.
		queueTopicPattern := "$queue/" + queueName + "/#"
		queueCfg, err = m.GetOrCreateQueue(ctx, queueName, queueTopicPattern)
	} else {
		queueCfg, err = m.GetQueue(ctx, queueName)
	}
	if err != nil {
		return fmt.Errorf("failed to resolve queue for subscription: %w", err)
	}
	if queueCfg == nil {
		return fmt.Errorf("failed to resolve queue for subscription: %w", storage.ErrQueueNotFound)
	}

	// Default group ID to client prefix
	if groupID == "" {
		groupID = consumer.DefaultConsumerGroupID(clientID)
	}

	// Create unique group ID that includes the pattern
	patternGroupID := corebroker.EffectiveConsumerGroupID(groupID, pattern)

	// Get or create consumer group (queue mode always auto-commits)
	group, err := m.consumerManager.GetOrCreateGroup(ctx, queueName, patternGroupID, pattern, types.GroupModeQueue, true)
	if err != nil {
		return err
	}

	// Register consumer locally
	if err := m.consumerManager.RegisterConsumer(ctx, queueName, group.ID, clientID, clientID, proxyNodeID); err != nil {
		return err
	}

	// Clear ephemeral disconnect timestamp since we now have a consumer
	m.clearEphemeralDisconnect(ctx, queueName)

	// Register consumer in cluster for cross-node visibility
	if m.cluster != nil {
		info := &cluster.QueueConsumerInfo{
			QueueName:    queueName,
			GroupID:      patternGroupID,
			ConsumerID:   clientID,
			ClientID:     clientID,
			Pattern:      pattern,
			Mode:         string(types.GroupModeQueue),
			ProxyNodeID:  proxyNodeID,
			RegisteredAt: time.Now(),
		}
		if err := m.cluster.RegisterQueueConsumer(ctx, info); err != nil {
			m.logger.Warn("failed to register consumer in cluster",
				slog.String("error", err.Error()),
				slog.String("client", clientID))
		}
	}

	// Track subscription
	m.trackSubscription(clientID, queueName, patternGroupID)

	m.logger.Info("consumer subscribed",
		slog.String("queue", queueName),
		slog.String("group", patternGroupID),
		slog.String("client", clientID),
		slog.String("pattern", pattern))

	m.delivery.Schedule(queueName)

	return nil
}

// Unsubscribe removes a consumer from a stream.
func (m *Manager) Unsubscribe(ctx context.Context, queueName, pattern string, clientID, groupID string) error {
	if groupID == "" {
		groupID = consumer.DefaultConsumerGroupID(clientID)
	}

	patternGroupID := corebroker.EffectiveConsumerGroupID(groupID, pattern)

	// Unregister consumer locally
	if err := m.consumerManager.UnregisterConsumer(ctx, queueName, patternGroupID, clientID); err != nil {
		m.logger.Warn("failed to unregister consumer, may become phantom",
			slog.String("error", err.Error()),
			slog.String("queue", queueName),
			slog.String("group", patternGroupID),
			slog.String("client", clientID))
	}

	// Unregister consumer from cluster
	if m.cluster != nil {
		if err := m.cluster.UnregisterQueueConsumer(ctx, queueName, patternGroupID, clientID); err != nil {
			m.logger.Warn("failed to unregister consumer from cluster",
				slog.String("error", err.Error()),
				slog.String("client", clientID))
		}
	}

	// Untrack subscription
	m.untrackSubscription(clientID, queueName, patternGroupID)

	// Track last consumer disconnect for ephemeral queues
	m.checkEphemeralDisconnect(ctx, queueName)

	m.logger.Info("consumer unsubscribed",
		slog.String("queue", queueName),
		slog.String("group", patternGroupID),
		slog.String("client", clientID))

	m.delivery.Schedule(queueName)

	return nil
}

// --- Ack Operations ---

// Ack acknowledges a message.
func (m *Manager) Ack(ctx context.Context, queueName, groupID string, offset uint64) error {
	offset, done, err := m.settleAtOrigin(ctx, clusterv1.QueueSettlement_QUEUE_SETTLEMENT_ACK, queueName, groupID, offset, "")
	if done {
		return err
	}
	_, err = m.stateMachine.Ack(ctx, AckCommand{
		QueueName: queueName,
		GroupID:   groupID,
		Offsets:   []uint64{offset},
	})
	return err
}

// Nack negatively acknowledges a record.
func (m *Manager) Nack(ctx context.Context, queueName, groupID string, offset uint64) error {
	offset, done, err := m.settleAtOrigin(ctx, clusterv1.QueueSettlement_QUEUE_SETTLEMENT_NACK, queueName, groupID, offset, "")
	if done {
		return err
	}
	_, err = m.stateMachine.Nack(ctx, NackCommand{
		QueueName: queueName,
		GroupID:   groupID,
		Offsets:   []uint64{offset},
	})
	return err
}

// Reject rejects a record and moves it to the DLQ.
func (m *Manager) Reject(ctx context.Context, queueName, groupID string, offset uint64, reason string) error {
	offset, done, err := m.settleAtOrigin(ctx, clusterv1.QueueSettlement_QUEUE_SETTLEMENT_REJECT, queueName, groupID, offset, reason)
	if done {
		return err
	}
	_, err = m.stateMachine.Reject(ctx, RejectCommand{
		QueueName: queueName,
		GroupID:   groupID,
		Offsets:   []uint64{offset},
		Reason:    reason,
	})
	return err
}

// --- Heartbeat ---

// UpdateHeartbeat updates the heartbeat for a consumer.
func (m *Manager) UpdateHeartbeat(ctx context.Context, clientID string) error {
	targets := m.getSubscriptionTargets(clientID)
	if len(targets) == 0 {
		return nil
	}

	now := time.Now()
	var staleKeys []string
	for _, target := range targets {
		err := m.consumerManager.UpdateHeartbeat(ctx, target.queueName, target.groupID, clientID)
		if err == nil {
			m.touchSubscription(clientID, target.key, now)
			continue
		}
		if errors.Is(err, storage.ErrConsumerNotFound) || errors.Is(err, consumer.ErrConsumerNotFound) {
			staleKeys = append(staleKeys, target.key)
		}
	}

	if len(staleKeys) > 0 {
		m.removeSubscriptionKeys(clientID, staleKeys)
	}

	return nil
}

// UpdateConsumerHeartbeat updates heartbeat for a specific consumer membership.
func (m *Manager) UpdateConsumerHeartbeat(ctx context.Context, queueName, groupID, consumerID string) error {
	if err := m.consumerManager.UpdateHeartbeat(ctx, queueName, groupID, consumerID); err != nil {
		return err
	}

	m.touchSubscription(consumerID, m.subscriptionRefKey(queueName, groupID), time.Now())
	return nil
}

// --- Background Workers ---

// deliverMessages is a thin forwarding method for test/bench compatibility.
func (m *Manager) deliverMessages() {
	m.delivery.DeliverAll(context.Background())
}

// deliverQueue is a thin forwarding method for test/bench compatibility.
func (m *Manager) deliverQueue(ctx context.Context, queueName string) bool {
	return m.delivery.DeliverQueue(ctx, queueName)
}

func (m *Manager) forwardPublishToLeader(ctx context.Context, msg *message.Envelope, leaderID string, targetQueues []string) error {
	if m.cluster == nil {
		return fmt.Errorf("cluster not configured for leader forward")
	}

	if m.coordinator() == nil {
		return fmt.Errorf("raft coordinator unavailable")
	}

	if leaderID == "" {
		return fmt.Errorf("raft leader unavailable")
	}

	// targetQueues travels beside the envelope as a typed routing control. It
	// used to be joined into a user property, where a publisher could set it.
	return m.cluster.ForwardQueuePublish(ctx, leaderID, msg, targetQueues, true)
}

// runPoisonSweepLoop performs the dead-letter transfers the claim path defers.
//
// The transfer reaches storage and, for a replicated dead-letter queue, a full
// Raft round trip. Doing that inside a claim meant holding one consumer group's
// lock for the destination's latency, once per poison entry in the batch, so it
// runs here instead.
func (m *Manager) runPoisonSweepLoop(ctx context.Context) {
	defer m.wg.Done()

	ticker := time.NewTicker(m.config.StealInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.consumerManager.SweepPoison(ctx)
		}
	}
}

func (m *Manager) runCleanupLoop() {
	defer m.wg.Done()

	ticker := time.NewTicker(m.config.ConsumerTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.cleanupStaleConsumers()
			m.pruneStaleSubscriptions()
		}
	}
}

func (m *Manager) cleanupStaleConsumers() {
	ctx := context.Background()

	queues, err := m.queueStore.ListQueues(ctx)
	if err != nil {
		return
	}

	for _, queueConfig := range queues {
		groups, err := m.groupStore.ListConsumerGroups(ctx, queueConfig.Name)
		if err != nil {
			continue
		}

		for _, group := range groups {
			removed, err := m.consumerManager.CleanupStaleConsumers(ctx, queueConfig.Name, group.ID, m.config.ConsumerTimeout)
			if err == nil && len(removed) > 0 {
				m.logger.Info("cleaned up stale consumers",
					slog.Int("count", len(removed)),
					slog.String("queue", queueConfig.Name),
					slog.String("group", group.ID))
				m.handleConsumersRemoved(ctx, queueConfig.Name, group.ID, removed)
			}
		}
	}
}

func (m *Manager) handleConsumersRemoved(ctx context.Context, queueName, groupID string, consumerIDs []string) {
	if len(consumerIDs) == 0 {
		return
	}
	for _, consumerID := range consumerIDs {
		m.untrackSubscription(consumerID, queueName, groupID)
	}
	if m.config.OnConsumerRemoved != nil {
		m.config.OnConsumerRemoved(queueName, groupID, append([]string(nil), consumerIDs...))
	}
	m.checkEphemeralDisconnect(ctx, queueName)
}

func (m *Manager) runRetentionLoop() {
	defer m.wg.Done()

	ticker := time.NewTicker(m.config.RetentionCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.processRetention()
		}
	}
}

func (m *Manager) processRetention() {
	ctx := context.Background()

	queues, err := m.queueStore.ListQueues(ctx)
	if err != nil {
		return
	}

	for _, queueConfig := range queues {
		// Get minimum committed offset across queue-mode groups
		minCommitted, err := m.consumerManager.GetMinCommittedOffsetByMode(ctx, queueConfig.Name, types.GroupModeQueue)
		if err != nil {
			continue
		}

		truncateOffset := minCommitted
		if retentionOffset, hasRetention := m.computeRetentionOffset(ctx, &queueConfig); hasRetention {
			if retentionOffset < truncateOffset {
				truncateOffset = retentionOffset
			}
		}

		// Truncate log up to the safe offset.
		var truncateErr error
		if queueConfig.Replication.Enabled {
			if readyErr := m.replicationWriteReadiness(queueConfig.Name); readyErr != nil {
				truncateErr = readyErr
			} else if !m.coordinator().IsLeaderForQueue(queueConfig.Name) {
				truncateErr = fmt.Errorf("%w: queue %q truncation must run on its raft leader", ErrReplicationUnavailable, queueConfig.Name)
			} else {
				truncateErr = m.coordinator().ApplyTruncate(ctx, queueConfig.Name, truncateOffset)
			}
		} else {
			truncateErr = m.queueStore.Truncate(ctx, queueConfig.Name, truncateOffset)
		}
		if truncateErr != nil {
			m.logger.Debug("truncation error",
				slog.String("error", truncateErr.Error()),
				slog.String("queue", queueConfig.Name))
		}
	}
}

// --- Ephemeral Queue Lifecycle ---

// checkEphemeralDisconnect checks if an ephemeral queue has zero consumers and marks the disconnect time.
func (m *Manager) checkEphemeralDisconnect(ctx context.Context, queueName string) {
	config, err := m.queueStore.GetQueue(ctx, queueName)
	if err != nil || config.Durable || config.Reserved {
		return
	}

	if m.queueHasConsumers(ctx, queueName) {
		return
	}

	config.LastConsumerDisconnect = time.Now()
	if err := m.UpdateQueue(ctx, *config); err != nil {
		m.logger.Warn("failed to update ephemeral queue disconnect time",
			slog.String("queue", queueName),
			slog.String("error", err.Error()))
	}
}

// clearEphemeralDisconnect clears the disconnect timestamp on an ephemeral queue.
func (m *Manager) clearEphemeralDisconnect(ctx context.Context, queueName string) {
	config, err := m.queueStore.GetQueue(ctx, queueName)
	if err != nil || config.Durable {
		return
	}

	if config.LastConsumerDisconnect.IsZero() {
		return
	}

	config.LastConsumerDisconnect = time.Time{}
	if err := m.UpdateQueue(ctx, *config); err != nil {
		m.logger.Warn("failed to clear ephemeral queue disconnect time",
			slog.String("queue", queueName),
			slog.String("error", err.Error()))
	}
}

// queueHasConsumers returns true if any consumer group for the queue has active consumers.
func (m *Manager) queueHasConsumers(ctx context.Context, queueName string) bool {
	groups, err := m.groupStore.ListConsumerGroups(ctx, queueName)
	if err != nil {
		return false
	}

	for _, group := range groups {
		if group.ConsumerCount() > 0 {
			return true
		}
	}
	return false
}

// cleanupEphemeralQueues deletes expired ephemeral queues.
func (m *Manager) cleanupEphemeralQueues(ctx context.Context) {
	queues, err := m.queueStore.ListQueues(ctx)
	if err != nil {
		return
	}

	for _, q := range queues {
		if q.Durable || q.Reserved {
			continue
		}

		if q.LastConsumerDisconnect.IsZero() {
			continue
		}

		if time.Since(q.LastConsumerDisconnect) < q.ExpiresAfter {
			continue
		}

		// Delete consumer groups first
		groups, err := m.groupStore.ListConsumerGroups(ctx, q.Name)
		if err == nil {
			for _, g := range groups {
				m.groupStore.DeleteConsumerGroup(ctx, q.Name, g.ID) //nolint:errcheck // best-effort cleanup before queue deletion
			}
		}

		if err := m.DeleteQueue(ctx, q.Name); err != nil {
			m.logger.Warn("failed to delete expired ephemeral queue",
				slog.String("queue", q.Name),
				slog.String("error", err.Error()))
			continue
		}

		m.logger.Info("deleted expired ephemeral queue",
			slog.String("queue", q.Name),
			slog.Duration("expired_after", q.ExpiresAfter))
	}
}

func (m *Manager) runEphemeralCleanupLoop() {
	defer m.wg.Done()

	ticker := time.NewTicker(m.config.ConsumerTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.cleanupEphemeralQueues(context.Background()) //nolint:contextcheck // background goroutine; no request-scoped context available
		}
	}
}

// --- Metrics ---

// GetMetrics returns the current metrics snapshot.
func (m *Manager) GetMetrics() consumer.Metrics {
	return m.metrics.Snapshot()
}

// GetLag returns the lag for a consumer group.
func (m *Manager) GetLag(ctx context.Context, queueName, groupID string) (uint64, error) {
	return m.consumerManager.GetLag(ctx, queueName, groupID)
}

// CommitOffset explicitly commits an offset for a stream consumer group.
// Use when AutoCommit is disabled for manual commit control.
func (m *Manager) CommitOffset(ctx context.Context, queueName, groupID string, offset uint64) error {
	// Through the optional capability rather than CommandProcessor, which is
	// frozen. The concrete state machine implements it; a replacement that does
	// not is refused rather than silently doing nothing.
	committer, ok := any(m.stateMachine).(OffsetCommitter)
	if !ok {
		return fmt.Errorf("%w: command processor cannot commit offsets", ErrInvalidCommand)
	}

	return committer.CommitOffset(ctx, CommitOffsetCommand{
		QueueName: queueName,
		GroupID:   groupID,
		Offset:    offset,
	})
}

// --- Cluster QueueHandler Implementation ---

// EnqueueLocal implements cluster.QueueHandler.EnqueueLocal.
//
// It routes by topic pattern and so may append to several queues, which is why
// it reports no offset: there is no single record to name. Callers that need an
// exact offset use the append path instead.
// It borrows msg for the duration of the call.
func (m *Manager) EnqueueLocal(ctx context.Context, topic string, msg *message.Envelope) error {
	if msg == nil {
		return fmt.Errorf("%w: an envelope is required", ErrInvalidCommand)
	}
	// The caller's topic names the route; the envelope only carries it.
	routed := msg.Clone()
	defer message.Release(routed)
	routed.Topic = topic
	return m.Publish(ctx, routed)
}

// DeliverQueueMessage implements cluster.QueueHandler.DeliverQueueMessage.
func (m *Manager) DeliverQueueMessage(ctx context.Context, clientID string, msg *message.Envelope) error {
	if msg == nil {
		return fmt.Errorf("queue message is nil")
	}
	if m.deliveryTarget == nil {
		message.Release(msg)
		return fmt.Errorf("no delivery function configured")
	}

	if err := msg.Validate(); err != nil {
		message.Release(msg)
		return err
	}
	return m.deliveryTarget.Deliver(ctx, clientID, msg)
}

// HandleForwardedGroupOp implements cluster.QueueHandler.HandleForwardedGroupOp.
// It decodes a raft.Operation and applies it through the local coordinator.
func (m *Manager) HandleForwardedGroupOp(ctx context.Context, queueName string, wire *clusterv1.GroupOperation) error {
	if m.groupReplicator == nil {
		return fmt.Errorf("raft coordinator not available")
	}

	op, err := decodeGroupOperation(wire)
	if err != nil {
		return fmt.Errorf("failed to decode forwarded group op: %w", err)
	}

	if op.QueueName != queueName {
		return fmt.Errorf("queue name mismatch: request=%q op=%q", queueName, op.QueueName)
	}

	return m.applyGroupOp(ctx, op)
}

func (m *Manager) applyGroupOp(ctx context.Context, op *raft.Operation) error {
	switch op.Type {
	case raft.OpCreateGroup:
		return m.groupReplicator.ApplyCreateGroup(ctx, op.QueueName, op.GroupState)
	case raft.OpUpdateGroup:
		return m.groupReplicator.ApplyUpdateGroup(ctx, op.QueueName, op.GroupState)
	case raft.OpDeleteGroup:
		return m.groupReplicator.ApplyDeleteGroup(ctx, op.QueueName, op.GroupID)
	case raft.OpUpdateCursor:
		return m.groupReplicator.ApplyUpdateCursor(ctx, op.QueueName, op.GroupID, op.Cursor)
	case raft.OpUpdateCommitted:
		return m.groupReplicator.ApplyUpdateCommitted(ctx, op.QueueName, op.GroupID, op.Committed)
	case raft.OpAddPending:
		return m.groupReplicator.ApplyAddPending(ctx, op.QueueName, op.GroupID, op.PendingEntry)
	case raft.OpRemovePending:
		return m.groupReplicator.ApplyRemovePending(ctx, op.QueueName, op.GroupID, op.ConsumerID, op.Offset)
	case raft.OpTransferPending:
		return m.groupReplicator.ApplyTransferPending(ctx, op.QueueName, op.GroupID, op.Offset, op.FromConsumer, op.ToConsumer)
	case raft.OpRegisterConsumer:
		return m.groupReplicator.ApplyRegisterConsumer(ctx, op.QueueName, op.GroupID, op.ConsumerInfo)
	case raft.OpUnregisterConsumer:
		return m.groupReplicator.ApplyUnregisterConsumer(ctx, op.QueueName, op.GroupID, op.ConsumerID)
	case raft.OpRequeuePending:
		return m.groupReplicator.ApplyRequeuePending(ctx, op.QueueName, op.GroupID, op.ConsumerID, op.Offset, op.Timestamp)
	default:
		return fmt.Errorf("unsupported forwarded group op type: %d", op.Type)
	}
}
