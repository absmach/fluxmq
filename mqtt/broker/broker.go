// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/broker/router"
	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/config"
	"github.com/absmach/fluxmq/internal/keylock"
	"github.com/absmach/fluxmq/mqtt/session"
	"github.com/absmach/fluxmq/server/otel"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/storage/memory"
	"go.opentelemetry.io/otel/trace"
)

const (
	inflightPrefix = "/inflight/"
	queuePrefix    = "/queue/"
)

// Reasons carried by a client-disconnected event.
const (
	disconnectReasonNormal = "normal"
	disconnectReasonError  = "error"
)

type queueManager interface {
	broker.QueueLifecycle
	broker.QueuePublisher
	broker.QueueSubscriber
	broker.QueueAcknowledger
	broker.QueueAdminRead
}

// brokerStores groups all storage backends.
type brokerStores struct {
	messages      storage.MessageStore
	sessions      storage.SessionStore
	subscriptions storage.SubscriptionStore
	retained      storage.RetainedStore
	wills         storage.WillStore
}

// brokerTelemetry groups observability dependencies.
type brokerTelemetry struct {
	logger   *slog.Logger
	stats    *Stats
	webhooks broker.Notifier // nil if webhooks disabled
	metrics  *otel.Metrics   // nil if metrics disabled
	tracer   trace.Tracer    // nil if tracing disabled
}

// brokerConfig groups tunable broker settings.
type brokerConfig struct {
	maxQoS              atomic.Uint32                        // accessed atomically for hot-reload safety
	sessionCfg          atomic.Pointer[config.SessionConfig] // accessed atomically for hot-reload safety
	maxMessageSize      int
	routePublishTimeout time.Duration
	asyncFanOut         bool
}

// Option configures the broker.
type Option func(*Broker)

// WithLogger sets the logger. Defaults to slog.Default().
func WithLogger(l *slog.Logger) Option {
	return func(b *Broker) { b.telemetry.logger = l }
}

// WithStats sets the stats collector. Defaults to NewStats().
func WithStats(s *Stats) Option {
	return func(b *Broker) { b.telemetry.stats = s }
}

// WithWebhooks sets the webhook notifier.
func WithWebhooks(n broker.Notifier) Option {
	return func(b *Broker) { b.telemetry.webhooks = n }
}

// WithMetrics sets the OTel metrics instance.
func WithMetrics(m *otel.Metrics) Option {
	return func(b *Broker) { b.telemetry.metrics = m }
}

// WithTracer sets the OTel tracer.
func WithTracer(t trace.Tracer) Option {
	return func(b *Broker) { b.telemetry.tracer = t }
}

// WithSessionConfig sets session-related settings.
func WithSessionConfig(c config.SessionConfig) Option {
	return func(b *Broker) { b.cfg.sessionCfg.Store(&c) }
}

// SetSessionConfig atomically replaces session-level settings. Safe to call
// concurrently with active connections — new sessions pick up the new config.
func (b *Broker) SetSessionConfig(c config.SessionConfig) {
	b.cfg.sessionCfg.Store(&c)
}

// WithTransportConfig sets transport-related settings.
func WithTransportConfig(c config.TransportConfig) Option {
	return func(b *Broker) { b.cfg.routePublishTimeout = c.RoutePublishTimeout }
}

// WithBrokerConfig sets broker-level settings (fan-out, message size, etc).
func WithBrokerConfig(c config.BrokerConfig) Option {
	return func(b *Broker) {
		b.cfg.asyncFanOut = c.AsyncFanOut
		b.cfg.maxMessageSize = c.MaxMessageSize
		if c.AsyncFanOut {
			b.fanOutPool = newFanOutPool(c.FanOutWorkers)
		}
	}
}

// MaxMessageSize returns the maximum accepted payload in bytes, or 0 when
// payloads are unbounded. The transports separately cap the whole packet; this
// is the limit on the application payload the configuration documents.
func (b *Broker) MaxMessageSize() int {
	return b.cfg.maxMessageSize
}

// Broker is the core MQTT broker with clean domain methods.
type Broker struct {
	stores    brokerStores
	telemetry brokerTelemetry
	cfg       brokerConfig

	sessionLocks  keylock.Sharded
	globalMu      sync.Mutex // protects lifecycle (Close, transferActiveSessions, expireSessions)
	wg            sync.WaitGroup
	sessionsMap   session.Cache
	router        Router
	cluster       cluster.Cluster         // nil for single-node mode
	queueManager  queueManager            // nil if queue functionality disabled
	crossDeliver  broker.CrossDeliverFunc // nil if cross-protocol local pub/sub disabled
	routeResolver *broker.RoutingResolver // shared routing policy
	auth          *broker.AuthEngine
	hooks         *broker.BlockingHookEngine
	rateLimiter   broker.RateLimiter // nil if rate limiting disabled
	eventHook     broker.EventHook   // nil if no event hooks configured
	stopCh        chan struct{}
	shuttingDown  atomic.Bool
	closed        atomic.Bool
	sharedSubs    *SharedSubscriptionManager
	fanOutPool    *fanOutPool // non-nil only when AsyncFanOut is true

	// Throttles the unroutable-forward warning (unix nanos of last log).
	lastUnroutableWarn atomic.Int64
}

// NewBroker creates a new broker instance.
// store and cl are required dependencies (nil store falls back to in-memory).
// All other settings are supplied via functional options.
func NewBroker(store storage.Store, cl cluster.Cluster, opts ...Option) *Broker {
	if store == nil {
		store = memory.New()
	}

	b := &Broker{
		sessionsMap:   session.NewShardedCache(),
		router:        router.NewRouter(),
		routeResolver: broker.NewRoutingResolver(),
		stores: brokerStores{
			messages:      store.Messages(),
			sessions:      store.Sessions(),
			subscriptions: store.Subscriptions(),
			retained:      store.Retained(),
			wills:         store.Wills(),
		},
		telemetry: brokerTelemetry{
			logger: slog.Default(),
			stats:  NewStats(),
		},
		cluster:    cl,
		stopCh:     make(chan struct{}),
		sharedSubs: NewSharedSubscriptionManager(),
	}
	b.cfg.maxQoS.Store(2)

	for _, opt := range opts {
		opt(b)
	}

	b.wg.Add(2)
	go b.expiryLoop()
	go b.statsLoop()

	return b
}

// SetQueueManager sets the queue manager for the broker.
// Must be called before the broker starts accepting connections.
func (b *Broker) SetQueueManager(qm broker.QueueManager) error {
	b.queueManager = qm
	if qm != nil {
		return qm.Start(context.Background())
	}
	return nil
}

// SetRouter sets the topic router used for local pub/sub matching.
// Must be called before the broker starts accepting connections.
func (b *Broker) SetRouter(r Router) {
	if r == nil {
		return
	}
	b.router = r
}

// SetCrossDeliver sets the local cross-protocol pub/sub delivery callback.
// Must be called before the broker starts accepting connections.
func (b *Broker) SetCrossDeliver(fn broker.CrossDeliverFunc) {
	b.crossDeliver = fn
}

// SetBlockingHooks sets the optional blocking hook engine.
func (b *Broker) SetBlockingHooks(h *broker.BlockingHookEngine) {
	b.hooks = h
}

// GetQueueManager returns the queue manager.
func (b *Broker) GetQueueManager() broker.QueueManager {
	qm, _ := b.queueManager.(broker.QueueManager)
	return qm
}

// Get returns a session by client ID.
func (b *Broker) Get(clientID string) *session.Session {
	return b.sessionsMap.Get(clientID)
}

// IsClientConnected reports whether the MQTT client has a live session.
func (b *Broker) IsClientConnected(clientID string) bool {
	s := b.Get(clientID)
	return s != nil && s.IsConnected()
}

// Stats returns the broker statistics.
func (b *Broker) Stats() *Stats {
	return b.telemetry.stats
}

// SessionCount returns the total number of sessions (connected + disconnected).
func (b *Broker) SessionCount() int {
	return b.sessionsMap.Count()
}

// SetAuthEngine sets the authentication and authorization engine.
func (b *Broker) SetAuthEngine(auth *broker.AuthEngine) {
	b.auth = auth
}

// Authenticate validates credentials using the configured auth engine.
// Returns true when auth is not configured. The second return value is the
// resolved external identity (empty when no authenticator is configured or
// when the authenticator did not return one).
func (b *Broker) Authenticate(ctx context.Context, clientID, username, password string) (bool, string, error) {
	if b.auth == nil {
		return true, "", nil
	}
	return b.auth.Authenticate(ctx, clientID, username, password)
}

// ValidateCredentials validates credentials without changing the client-ID
// identity cache. MQTT mTLS uses it while certificate binding is still pending.
func (b *Broker) ValidateCredentials(ctx context.Context, clientID, username, password string) (bool, string, error) {
	if b.auth == nil {
		return true, "", nil
	}
	return b.auth.ValidateCredentials(ctx, clientID, username, password)
}

// BindExternalID commits the resolved identity after CONNECT authentication
// and certificate binding have both succeeded.
func (b *Broker) BindExternalID(clientID, externalID string) {
	if b.auth != nil {
		b.auth.SetExternalID(clientID, externalID)
	}
}

// CanPublish checks publish authorization for a client/topic pair.
// Returns true when authz is not configured.
func (b *Broker) CanPublish(ctx context.Context, clientID, topic string) bool {
	if b.auth == nil {
		return true
	}
	return b.auth.CanPublish(ctx, clientID, topic)
}

// CanPublishForProtocol checks publish authorization for a request that a
// bridge accepted over protocol, one of the HookProtocol constants, and
// publishes through this broker. Returns true when authz is not configured.
func (b *Broker) CanPublishForProtocol(ctx context.Context, clientID, topic, protocol string) bool {
	if b.auth == nil {
		return true
	}
	return b.auth.CanPublishForProtocol(ctx, clientID, topic, protocol)
}

// CanSubscribe checks subscribe authorization for a client/filter pair.
// Returns true when authz is not configured.
func (b *Broker) CanSubscribe(ctx context.Context, clientID, filter string) bool {
	if b.auth == nil {
		return true
	}
	return b.auth.CanSubscribe(ctx, clientID, filter)
}

// CanPublishIdentity checks publish authorization for an immutable session
// identity rather than resolving it through the client-ID cache.
func (b *Broker) CanPublishIdentity(ctx context.Context, externalID, topic string) bool {
	if b.auth == nil {
		return true
	}
	return b.auth.CanPublishIdentity(ctx, externalID, topic)
}

// CanSubscribeIdentity checks subscribe authorization for an immutable
// session identity rather than resolving it through the client-ID cache.
func (b *Broker) CanSubscribeIdentity(ctx context.Context, externalID, filter string) bool {
	if b.auth == nil {
		return true
	}
	return b.auth.CanSubscribeIdentity(ctx, externalID, filter)
}

// ApplyRegisterHooks runs the optional auth_on_register hook.
func (b *Broker) ApplyRegisterHooks(ctx context.Context, clientID, externalID, username, password, protocol string) (string, bool) {
	req, ok := b.applyBlockingHook(ctx, broker.BlockingHookRequest{
		Hook:       broker.HookAuthOnRegister,
		ClientID:   clientID,
		ExternalID: externalID,
		Protocol:   protocol,
		Username:   username,
		Password:   password,
	})
	if b.auth != nil {
		if !ok {
			b.auth.Forget(clientID)
		} else {
			b.auth.SetExternalID(clientID, req.ExternalID)
		}
	}
	return req.ExternalID, ok
}

// ApplyPublishHooks runs the optional auth_on_publish hook.
func (b *Broker) ApplyPublishHooks(ctx context.Context, req broker.BlockingHookRequest) (broker.BlockingHookRequest, bool) {
	req.Hook = broker.HookAuthOnPublish
	return b.applyBlockingHook(ctx, req)
}

// ApplySubscribeHooks runs the optional auth_on_subscribe hook.
func (b *Broker) ApplySubscribeHooks(ctx context.Context, clientID, externalID, protocol, filter string, qos byte) (string, byte, bool) {
	req, ok := b.applyBlockingHook(ctx, broker.BlockingHookRequest{
		Hook:       broker.HookAuthOnSubscribe,
		ClientID:   clientID,
		ExternalID: externalID,
		Protocol:   protocol,
		Topic:      filter,
		QoS:        qos,
	})
	return req.Topic, req.QoS, ok
}

// ApplyUnsubscribeHooks runs the optional auth_on_unsubscribe hook.
func (b *Broker) ApplyUnsubscribeHooks(ctx context.Context, clientID, externalID, protocol, filter string) (string, bool) {
	req, ok := b.applyBlockingHook(ctx, broker.BlockingHookRequest{
		Hook:       broker.HookAuthOnUnsubscribe,
		ClientID:   clientID,
		ExternalID: externalID,
		Protocol:   protocol,
		Topic:      filter,
	})
	return req.Topic, ok
}

func (b *Broker) applyBlockingHook(ctx context.Context, req broker.BlockingHookRequest) (broker.BlockingHookRequest, bool) {
	if b.hooks == nil {
		return req, true
	}
	return b.hooks.Handle(ctx, req)
}

// ExternalID returns the authenticated external identity for a client.
func (b *Broker) ExternalID(clientID string) string {
	if b.auth == nil {
		return ""
	}
	return b.auth.ExternalID(clientID)
}

// SetClientRateLimiter sets the client rate limiter for publish/subscribe rate limiting.
func (b *Broker) SetClientRateLimiter(rl broker.RateLimiter) {
	b.rateLimiter = rl
}

// SetEventHook sets the event hook for lifecycle notifications.
func (b *Broker) SetEventHook(h broker.EventHook) {
	b.eventHook = h
}

// SetMaxQoS sets the maximum QoS level supported by this broker.
// Valid values are 0, 1, or 2. Default is 2. Safe to call concurrently.
func (b *Broker) SetMaxQoS(qos byte) {
	if qos > 2 {
		qos = 2
	}
	b.cfg.maxQoS.Store(uint32(qos))
}

// MaxQoS returns the maximum QoS level supported by this broker.
// Safe to call concurrently.
func (b *Broker) MaxQoS() byte {
	return byte(b.cfg.maxQoS.Load())
}

// NotifyConnect fires the event hook for a successful client connection.
// Should be called by protocol handlers after CONNACK is sent.
func (b *Broker) NotifyConnect(ctx context.Context, clientID, username, protocol string) {
	if b.eventHook != nil {
		if err := b.eventHook.OnConnect(ctx, clientID, username, protocol); err != nil {
			b.logError("event_hook_connect", err, slog.String("client_id", clientID))
		}
	}
}

func (b *Broker) logOp(op string, attrs ...any) {
	b.telemetry.logger.Debug(op, attrs...)
}

func (b *Broker) logError(op string, err error, attrs ...any) {
	if err != nil {
		allAttrs := append([]any{slog.String("error", err.Error())}, attrs...)
		b.telemetry.logger.Error(op, allAttrs...)
	}
}
