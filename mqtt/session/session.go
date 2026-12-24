// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/absmach/fluxmq/config"
	"github.com/absmach/fluxmq/message"
	core "github.com/absmach/fluxmq/mqtt"
	"github.com/absmach/fluxmq/mqtt/packets"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/storage/messages"
)

// pendingItem holds a message that overflowed the inflight window and is
// waiting for an inflight slot to open before being sent on the wire.
type pendingItem struct {
	msg    *message.Envelope
	onSent func()
}

// State represents the session state.
type State int

const (
	StateNew State = iota
	StateConnecting
	StateConnected
	StateDisconnecting
	StateDisconnected
)

func (s State) String() string {
	switch s {
	case StateNew:
		return "new"
	case StateConnecting:
		return "connecting"
	case StateConnected:
		return "connected"
	case StateDisconnecting:
		return "disconnecting"
	case StateDisconnected:
		return "disconnected"
	default:
		return "unknown"
	}
}

// Session represents an MQTT client session with full state management.
type Session struct {
	mu             sync.RWMutex
	connectedAt    time.Time
	disconnectedAt time.Time

	ID                  string
	ExternalID          string
	authMethod          string
	authState           any
	conn                core.Connection
	msgHandler          *msgHandler
	Will                *storage.WillMessage
	subscriptions       map[string]storage.SubscribeOptions
	subscriptionAliases map[string]string
	subscriptionIDs     map[string][]uint32
	onDisconnect        func(s *Session, cause DisconnectCause, epoch uint64)
	KeepAlive           time.Duration
	state               State
	// epoch is bumped on every attach and explicit detachment. It identifies the
	// current connection generation so a stale runSession goroutine (from a
	// superseded connection) can detect that the session has moved on and avoid
	// tearing down the new connection. Guarded by mu.
	epoch          uint64
	ExpiryInterval uint32
	// connectExpiryInterval is the Session Expiry Interval the CONNECT carried,
	// before any server-side substitution. A DISCONNECT may only shorten or
	// extend an interval the client itself asked for, so the Protocol Error
	// check in [MQTT-3.14.2.2.2] has to read this rather than ExpiryInterval,
	// which may hold a server default. Guarded by mu.
	connectExpiryInterval uint32
	MaxPacketSize         uint32
	ReceiveMaximum        uint16
	TopicAliasMax         uint16
	Version               byte
	maxQoS                byte
	CleanStart            bool
	requestResponseInfo   bool
	requestProblemInfo    bool
	retainAvailable       bool
	wildcardSubAvailable  bool
	sharedSubAvailable    bool

	// sendWindow is the outbound QoS 1/2 send quota (Receive Maximum), bounded
	// by serverMaxInflight. Independent of the bidirectional inflight store.
	sendWindow *sendWindow

	// serverMaxInflight is the configured upper bound on the send quota; the
	// negotiated Receive Maximum is clamped to it on every (re)connect.
	serverMaxInflight int

	// pending buffers messages that exceeded the send quota: in queue mode,
	// and in backpressure mode for deliveries that must not wait. Drained into
	// inflight as ACKs arrive; spilled to offline on disconnect.
	pending *pendingQueue

	// resumeResend names the outbound messages already in flight when the
	// current connection was attached, oldest first: everything a previous
	// connection, a restore, or a takeover left unacknowledged, and nothing
	// the current connection has sent. ResendUnacknowledgedTo takes it.
	resumeResend []uint16

	// deliverStop is closed when the session disconnects to unblock goroutines
	// waiting on the send window.
	deliverStop chan struct{}

	// lastHeartbeatUpdate tracks the last queue heartbeat update emitted
	// from PINGREQ handling. Accessed atomically to avoid lock contention.
	lastHeartbeatUpdate int64
}

// Options holds options for creating a new session.
type Options struct {
	ExternalID     string
	KeepAlive      time.Duration
	Will           *storage.WillMessage
	ExpiryInterval uint32
	MaxPacketSize  uint32
	ReceiveMaximum uint16
	TopicAliasMax  uint16
	CleanStart     bool
}

// DefaultOptions returns default session options.
func DefaultOptions() Options {
	return Options{
		CleanStart:     true,
		ExpiryInterval: 0,
		ReceiveMaximum: 65535,
		MaxPacketSize:  0, // Unlimited
		TopicAliasMax:  0,
		KeepAlive:      60,
	}
}

// clampServerMaxInflight normalises a configured MaxInflightMessages value:
// values <= 0 fall back to the shared default, and the result is capped at the
// 16-bit packet-ID space.
func clampServerMaxInflight(maxInflight int) int {
	if maxInflight <= 0 {
		maxInflight = config.DefaultMaxInflightMessages
	}
	if maxInflight > 65535 {
		maxInflight = 65535
	}
	return maxInflight
}

// New creates a new session with injected dependencies.
// The inflight tracker and offline queue should be created and restored by the Manager.
func New(clientID string, version byte, opts Options, inflight messages.Inflight, offlineQueue messages.Queue, sessionCfg config.SessionConfig) *Session {
	receiveMax := opts.ReceiveMaximum
	if receiveMax == 0 {
		receiveMax = 65535
	}

	msgHandler := newMessageHandler(inflight, offlineQueue, version)

	s := &Session{
		ID:                   clientID,
		ExternalID:           opts.ExternalID,
		Version:              version,
		state:                StateNew,
		msgHandler:           msgHandler,
		CleanStart:           opts.CleanStart,
		ExpiryInterval:       opts.ExpiryInterval,
		ReceiveMaximum:       receiveMax,
		MaxPacketSize:        opts.MaxPacketSize,
		TopicAliasMax:        opts.TopicAliasMax,
		KeepAlive:            opts.KeepAlive,
		Will:                 opts.Will,
		subscriptions:        make(map[string]storage.SubscribeOptions),
		subscriptionAliases:  make(map[string]string),
		subscriptionIDs:      make(map[string][]uint32),
		retainAvailable:      true,
		wildcardSubAvailable: true,
		sharedSubAvailable:   true,
		maxQoS:               2,
		requestProblemInfo:   true,
		deliverStop:          make(chan struct{}),
	}

	// serverMaxInflight is the configured cap the send quota is clamped to. The
	// negotiated receiveMax is already clamped to it by the broker, but the
	// session re-clamps on reconnect. Uses the same default as the broker so the
	// clamp is consistent across the first CONNECT.
	s.serverMaxInflight = clampServerMaxInflight(sessionCfg.MaxInflightMessages)

	backpressure := sessionCfg.InflightOverflow == config.InflightOverflowBackpressure
	// gen 0: no connection yet. attach sets the generation to the connection
	// epoch on (re)connect.
	s.sendWindow = newSendWindow(int(receiveMax), 0, backpressure)

	// Queue mode overflows into the pending queue. Backpressure mode uses it
	// too, for deliveries that must not wait: a delivery made on a
	// connection's read loop would stop that loop from reading the
	// acknowledgements that free the quota.
	pendingCap := sessionCfg.PendingQueueSize
	if pendingCap <= 0 {
		pendingCap = 1000
	}
	s.pending = newPendingQueue(pendingCap)

	return s
}

// IdentityAllows reports whether a CONNECT resolving to incoming may use a
// session already bound to bound. A connection whose identity is bound to a
// verified certificate requires an exact non-empty match. Other listeners may
// adopt a legacy unbound session, but may not transfer a bound persistent
// session to a different principal.
//
// This is the single definition of that rule. The live session, the persisted
// session record, and the state captured by a cross-node takeover all decide
// with it, so the three cannot drift apart.
func IdentityAllows(bound, incoming string, requireBound bool) bool {
	if requireBound {
		return incoming != "" && bound == incoming
	}
	return bound == "" || bound == incoming
}

// CanUseExternalIdentity reports whether a CONNECT resolving to externalID may
// use this session, without binding it. The node that currently owns a session
// answers a remote takeover request with it, where nothing is bound locally.
func (s *Session) CanUseExternalIdentity(externalID string, requireBound bool) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return IdentityAllows(s.ExternalID, externalID, requireBound)
}

// BindExternalIdentity binds the session to a CONNECT identity and reports
// whether that identity may use the session.
//
// The comparison and the write happen under one lock. Two concurrent CONNECTs
// for the same client ID therefore cannot both observe an unbound session and
// then interleave their writes, which would leave the session authorizing one
// principal's connection under another principal's identity.
func (s *Session) BindExternalIdentity(externalID string, requireBound bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !IdentityAllows(s.ExternalID, externalID, requireBound) {
		return false
	}
	s.ExternalID = externalID

	return true
}

// MarkOffline stamps the disconnect time of a session that is registered
// without ever having held a connection, so session expiry runs from now.
// A takeover that the connecting client turned out not to be authorized to use
// is kept for the principal it belongs to, and must not look infinitely old to
// the expiry sweep.
func (s *Session) MarkOffline() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.disconnectedAt.IsZero() {
		s.disconnectedAt = time.Now()
	}
}

// ExternalIdentity returns the session's authenticated external principal.
func (s *Session) ExternalIdentity() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ExternalID
}

// AuthorizationIdentity returns the external principal when one was resolved,
// otherwise the MQTT client ID for backward-compatible unauthenticated paths.
func (s *Session) AuthorizationIdentity() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.ExternalID != "" {
		return s.ExternalID
	}
	return s.ID
}

// DisconnectCause classifies how a network connection ended. How the end is
// reported and what happens to the Will are separate questions: a client may
// end the connection itself and still ask for its Will to be published.
type DisconnectCause uint8

const (
	// DisconnectClean is a DISCONNECT with Reason Code 0x00, on which
	// [MQTT-3.1.2-8] discards the Will without publishing it.
	DisconnectClean DisconnectCause = iota
	// DisconnectCleanWithWill is a DISCONNECT with Reason Code 0x04, the
	// orderly end that [MQTT-3.14.2.2] defines as asking for the Will.
	DisconnectCleanWithWill
	// DisconnectAbnormal is a dropped connection, a server-side close, or a
	// DISCONNECT carrying any other Reason Code. The Will is owed.
	DisconnectAbnormal
)

// Orderly reports whether the connection ended the way the protocol intends,
// which is what the disconnect is reported as to event consumers.
func (c DisconnectCause) Orderly() bool { return c != DisconnectAbnormal }

// DiscardsWill reports whether this end of the connection deletes the Will
// without publishing it.
func (c DisconnectCause) DiscardsWill() bool { return c == DisconnectClean }

func causeFor(graceful bool) DisconnectCause {
	if graceful {
		return DisconnectClean
	}
	return DisconnectAbnormal
}

// ConnectOptions carries the per-connection settings negotiated by a CONNECT.
// They are applied to the session on (re)connect so a persistent session does
// not retain the previous connection's protocol version, keep-alive, Will,
// Receive Maximum, or topic-alias maximum. [MQTT-3.1.0-2]
//
// Session expiry is applied separately (see SetExpiryInterval): zero is a valid
// value that must replace a previous positive one, which a struct field with an
// "apply when non-zero" rule cannot express.
type ConnectOptions struct {
	Version        byte
	KeepAlive      time.Duration
	Will           *storage.WillMessage
	ReceiveMaximum uint16
	TopicAliasMax  uint16
	// MaxQoS is the maximum QoS advertised to this connection. It is applied
	// with the epoch bump so a superseded CONNECT cannot overwrite the value a
	// replacement connection was granted.
	MaxQoS byte
}

// Superseded describes connection-scoped state displaced by a takeover. The
// caller owns the returned connection and Will and decides how to retire them.
type Superseded struct {
	Conn    core.Connection
	Version byte
	Will    *storage.WillMessage
}

// DetachForTakeover ends this session's current network connection without
// closing the socket or invoking the asynchronous disconnect callback. The
// caller must retire the returned connection after releasing any broker-level
// session lock. Detaching advances the epoch immediately, fencing packet
// processing and callbacks from the detached connection.
func (s *Session) DetachForTakeover() *Superseded {
	s.mu.Lock()
	defer s.mu.Unlock()

	superseded := &Superseded{
		Version: s.Version,
	}

	// Detachment is a generation transition even when the connection already
	// disappeared. A runSession or disconnect callback holding the previous
	// epoch must become stale before broker-owned cleanup starts.
	s.epoch++

	// A session installed in the broker map but not yet attached to a network
	// connection has not completed CONNECT, so its proposed Will is not active.
	if s.state == StateNew || s.state == StateConnecting {
		s.Will = nil
		return superseded
	}

	// Transfer ownership of the old connection's Will to the retirement path.
	// Clearing it here prevents a previously queued callback from scheduling the
	// same Will if session destruction later fails.
	superseded.Will = s.Will
	s.Will = nil

	if s.state != StateConnected {
		return superseded
	}

	s.state = StateDisconnecting
	select {
	case <-s.deliverStop:
	default:
		close(s.deliverStop)
	}

	s.disconnectedAt = time.Now()
	superseded.Conn = s.conn
	s.conn = nil
	s.state = StateDisconnected
	s.drainPendingToOffline()
	s.msgHandler.ClearAliases()

	return superseded
}

// Connect attaches a connection using the session's existing options. The
// superseded connection, if any, is closed here. Intended for callers that are
// not (re)negotiating connection parameters (e.g. tests); the broker uses
// ConnectWithOptions.
func (s *Session) Connect(c core.Connection) (uint64, error) {
	epoch, superseded := s.attach(c, ConnectOptions{}, false)
	if superseded != nil && superseded.Conn != nil {
		superseded.Conn.Close() //nolint:errcheck // best-effort close of superseded connection
	}
	return epoch, nil
}

// ConnectWithOptions attaches a connection and applies the negotiated options,
// performing a local same-node takeover of any existing connection. It returns
// the connection epoch and the superseded connection (if any). The caller MUST
// drain the superseded connection (notify, close, Will). [MQTT-3.1.4-2].
func (s *Session) ConnectWithOptions(c core.Connection, opts ConnectOptions) (uint64, *Superseded) {
	return s.attach(c, opts, true)
}

// attach swaps in connection c under the lock: it bumps the epoch, applies
// options when applyOpts is set, and clears per-connection topic aliases (they
// never carry across connections, MQTT-3.3.2-7). It returns the new epoch and
// any superseded connection. The superseded connection is NOT closed here —
// closing while holding the lock can deadlock transports (e.g. WebSocket) whose
// Close synchronously invokes onDisconnect.
func (s *Session) attach(c core.Connection, opts ConnectOptions, applyOpts bool) (uint64, *Superseded) {
	s.mu.Lock()

	var superseded *Superseded
	if s.conn != nil {
		superseded = &Superseded{Conn: s.conn, Version: s.Version, Will: s.Will}
		if applyOpts {
			// The Will belongs to the generation being replaced. Transfer it
			// before applying the new connection's options.
			s.Will = nil
		}
		// Without applyOpts the session keeps its Will, so the returned value
		// aliases it rather than owning it. Connect is the only such caller and
		// retires nothing but the socket; a caller that publishes this Will
		// would publish the live session's Will twice.
	} else if s.state == StateDisconnected && s.Will != nil {
		// A disconnect callback may still be queued. Transfer its generation's
		// outstanding Will before installing the replacement so that callback
		// cannot consume or overwrite the replacement Will.
		superseded = &Superseded{Version: s.Version, Will: s.Will}
		s.Will = nil
	}

	if applyOpts {
		s.Version = opts.Version
		s.KeepAlive = opts.KeepAlive
		s.Will = opts.Will
		s.TopicAliasMax = opts.TopicAliasMax
		s.maxQoS = opts.MaxQoS
	}

	// Topic alias mappings are scoped to a single network connection and must
	// not survive a takeover. [MQTT-3.3.2-7]
	s.msgHandler.ClearAliases()

	select {
	case <-s.deliverStop:
		s.deliverStop = make(chan struct{})
	default:
	}

	s.epoch++
	epoch := s.epoch
	s.resumeResend = s.msgHandler.Inflight().OutboundIDs()

	// Bind the send quota to this connection generation. Receive Maximum is
	// connection-scoped, so on a reconnect (applyOpts) the capacity is the newly
	// negotiated value (clamped by the server limit); otherwise the existing
	// capacity is kept. Advancing the generation invalidates any lease held by a
	// superseded delivery or retry, so it can neither consume nor free this
	// generation's quota. [MQTT-4.9]
	s.resetSendWindowLocked(opts.ReceiveMaximum, applyOpts)

	keepAlive := s.KeepAlive

	s.conn = c
	s.state = StateConnected
	s.connectedAt = time.Now()

	s.mu.Unlock()

	c.SetKeepAlive(keepAlive) //nolint:errcheck // keepalive timer setup; connection already validated at this point

	// Set callback to handle connection loss/keepalive expiry. Scoped to this
	// epoch so a stale callback cannot disconnect a newer connection.
	c.SetOnDisconnect(func(graceful bool) {
		s.DisconnectIf(graceful, epoch, v5.DisconnectNormalDisconnection) //nolint:errcheck // disconnect callback; session cleanup is best-effort
	})

	return epoch, superseded
}

// resetSendWindowLocked rebinds the outbound send quota to the current
// connection generation (s.epoch). When applyCapacity is set it also resizes the
// quota to the negotiated Receive Maximum, clamped by the configured server
// limit; otherwise the existing capacity is kept. Caller must hold s.mu. The
// persistent bidirectional inflight store is left untouched.
func (s *Session) resetSendWindowLocked(clientReceiveMax uint16, applyCapacity bool) {
	capacity := int(s.ReceiveMaximum)
	if applyCapacity {
		capacity = int(clientReceiveMax)
		if capacity <= 0 || capacity > s.serverMaxInflight {
			capacity = s.serverMaxInflight
		}
	}
	if capacity < 1 {
		capacity = 1
	}
	s.ReceiveMaximum = uint16(capacity)
	s.sendWindow.reset(capacity, s.epoch)
}

// SetExpiryInterval sets the session expiry interval. Unlike the option struct,
// this applies the value verbatim, so a reconnect carrying expiry 0 (expire on
// disconnect) replaces a previous positive value. [MQTT-3.1.2.11].
func (s *Session) SetExpiryInterval(interval uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ExpiryInterval = interval
}

// Epoch returns the current connection generation. A runSession goroutine
// captures this at connect time and uses it to bind writes and teardown to its
// own connection, so a superseded goroutine cannot affect the replacement.
func (s *Session) Epoch() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.epoch
}

// SendBackpressure reports whether outbound delivery blocks on the send quota
// (vs. falling back to the pending queue) when the quota is exhausted.
func (s *Session) SendBackpressure() bool {
	return s.sendWindow.blocking
}

// DeliveryLease atomically captures the current connection, its protocol
// version, and its generation. A delivery uses these together: it acquires send
// quota for the generation, encodes the PUBLISH for the captured version, and
// writes it to the captured connection. Capturing the version with the
// connection prevents a cross-version takeover (v3<->v5) from encoding a packet
// for one protocol and writing it to a connection of the other.
func (s *Session) DeliveryLease() (conn core.Connection, version byte, gen uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.conn, s.Version, s.epoch
}

// ServerMaxInflight returns the configured upper bound on concurrent inflight
// messages. It is the server's inbound Receive Maximum advertised in CONNACK and
// the capacity of the bidirectional inflight store.
func (s *Session) ServerMaxInflight() int {
	return s.serverMaxInflight
}

// AcquireSendQuota consumes a send-quota token for packetID in generation gen,
// blocking until one is available, the generation is superseded by a takeover,
// or the session disconnects. A retransmission that already holds a token in the
// generation succeeds immediately. Returns false if gen is no longer current or
// the session disconnected while waiting. Used in backpressure mode.
func (s *Session) AcquireSendQuota(packetID uint16, gen uint64) bool {
	s.mu.RLock()
	stop := s.deliverStop
	s.mu.RUnlock()
	return s.sendWindow.acquire(packetID, gen, stop)
}

// TryAcquireSendQuota consumes a send-quota token for packetID in generation gen
// without blocking. Returns false if gen is superseded or no token is available.
func (s *Session) TryAcquireSendQuota(packetID uint16, gen uint64) bool {
	return s.sendWindow.tryAcquire(packetID, gen)
}

// ReleaseSendQuota returns the token held for packetID in generation gen (on
// PUBACK/PUBCOMP, or to roll back a failed delivery). A release carrying a
// superseded generation is a no-op.
func (s *Session) ReleaseSendQuota(packetID uint16, gen uint64) {
	s.sendWindow.release(packetID, gen)
}

// HasSendQuota reports whether generation gen has a send-quota token free.
func (s *Session) HasSendQuota(gen uint64) bool {
	return s.sendWindow.hasRoom(gen)
}

// AddInbound atomically admits an inbound QoS 2 transaction. accepted reports
// whether the tracker took ownership of msg. Trackers that do not implement the
// optional directional extension are rejected explicitly because their base
// Add implementation may not isolate inbound and outbound packet-ID spaces.
func (s *Session) AddInbound(packetID uint16, msg *message.Envelope) (bool, error) {
	if ia, ok := s.msgHandler.Inflight().(messages.InboundAdder); ok {
		return ia.AddInbound(packetID, msg)
	}
	return false, messages.ErrInboundUnsupported
}

// GetInbound retrieves an inbound QoS 2 transaction without settling it.
func (s *Session) GetInbound(packetID uint16) (*message.Envelope, bool, error) {
	if getter, ok := s.msgHandler.Inflight().(messages.InboundGetter); ok {
		inflight, found := getter.GetInbound(packetID)
		if !found || inflight == nil {
			return nil, false, nil
		}
		return inflight.Message, true, nil
	}
	return nil, false, messages.ErrInboundUnsupported
}

// AckInbound acknowledges and removes an inbound message (PUBREL). Trackers
// that do not implement the optional directional extension are rejected
// explicitly so an inbound acknowledgement cannot remove an outbound entry.
func (s *Session) AckInbound(packetID uint16) (*message.Envelope, error) {
	if ib, ok := s.msgHandler.Inflight().(messages.InboundAcker); ok {
		return ib.AckInbound(packetID)
	}
	return nil, messages.ErrInboundUnsupported
}

// MarkSentIfEpoch marks the outbound packet as sent only while gen is still the
// current connection generation, atomically under the session lock. This closes
// the window where a takeover between an epoch check and MarkSent would let a
// stale onSent (a packet flushed on a displaced connection) postpone
// retransmission to the replacement connection.
func (s *Session) MarkSentIfEpoch(packetID uint16, gen uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.epoch == gen {
		s.msgHandler.Inflight().MarkSent(packetID)
	}
}

// TryEnqueuePending attempts to push an overflow item into the pending queue.
// Returns true on success, false if the pending queue is also full.
func (s *Session) TryEnqueuePending(msg *message.Envelope, onSent func()) bool {
	return s.pending.push(pendingItem{msg: msg, onSent: onSent})
}

// RequeuePending puts a message taken from the pending queue back at its head,
// for a drained delivery that lost the send quota to another. Its place is
// kept, so messages still go out in the order they were queued.
func (s *Session) RequeuePending(msg *message.Envelope) {
	s.pending.pushFront(pendingItem{msg: msg})
}

// DrainOnePending hands the oldest pending message to deliver, which takes
// ownership of it on every path, its errors included: a delivery that fails
// may still hold the message, in the inflight tracker for a retry, so
// releasing it here as well would return it to the pool twice. Called from
// ACK handlers to refill the pipeline after a slot opens. Returns without
// action if there is nothing pending.
func (s *Session) DrainOnePending(deliver func(msg *message.Envelope, onSent func())) {
	if item, ok := s.pending.pop(); ok {
		deliver(item.msg, item.onSent)
	}
}

// drainPendingToOffline moves all remaining pending messages to the offline queue.
// Called on disconnect so QoS > 0 pending messages are preserved.
func (s *Session) drainPendingToOffline() {
	for {
		item, ok := s.pending.pop()
		if !ok {
			return
		}
		if item.msg.BrokerMeta.Delivery.QoS > 0 {
			// Enqueue keeps its own reference; ours is released either way.
			_ = s.OfflineQueue().Enqueue(item.msg)
		}
		message.Release(item.msg)
	}
}

// ClearMessages releases every envelope owned by the session. The session
// must be disconnected before this terminal cleanup runs.
func (s *Session) ClearMessages() {
	for {
		item, ok := s.pending.pop()
		if !ok {
			break
		}
		message.Release(item.msg)
	}
	for _, msg := range s.OfflineQueue().Drain() {
		message.Release(msg)
	}
	s.Inflight().Clear()
}

// Disconnect disconnects the session unconditionally.
func (s *Session) Disconnect(graceful bool, reasonCode byte) error {
	return s.DisconnectWithCause(causeFor(graceful), reasonCode)
}

// DisconnectWithCause disconnects and classifies the end explicitly, for the
// cases a bool cannot describe: reasonCode is what goes to the client, cause is
// what the broker cleans up on.
func (s *Session) DisconnectWithCause(cause DisconnectCause, reasonCode byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.disconnectLocked(cause, reasonCode, noticeClient)
}

// DisconnectIf disconnects the session only if epoch still matches the current
// connection generation. A stale runSession goroutine (whose connection has
// been superseded by a local takeover) passes its own epoch here and becomes a
// no-op, so it cannot tear down the connection that replaced it.
func (s *Session) DisconnectIf(graceful bool, epoch uint64, reasonCode byte) error {
	return s.DisconnectWithCauseIf(causeFor(graceful), epoch, reasonCode)
}

// DisconnectWithCauseIf is DisconnectIf with an explicit cause.
func (s *Session) DisconnectWithCauseIf(cause DisconnectCause, epoch uint64, reasonCode byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.epoch != epoch {
		return nil
	}
	return s.disconnectLocked(cause, reasonCode, noticeClient)
}

// AbandonIf ends generation epoch's connection without sending DISCONNECT: it
// closes the socket and moves on. It is for a client that has stopped
// reading. Its socket buffer may be full, so a DISCONNECT written to it could
// block for the connection's whole write timeout, holding the session lock and
// whichever read loop is delivering to it.
func (s *Session) AbandonIf(epoch uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.epoch != epoch {
		return nil
	}
	return s.disconnectLocked(causeFor(false), 0, closeWithoutNotice)
}

// disconnectNotice says whether ending a connection sends the client a
// DISCONNECT first.
type disconnectNotice uint8

const (
	noticeClient disconnectNotice = iota
	closeWithoutNotice
)

func (s *Session) sendDisconnect(reasonCode byte) {
	if s.conn == nil || s.Version != 5 {
		return
	}
	disc := &v5.Disconnect{
		FixedHeader: packets.FixedHeader{PacketType: packets.DisconnectType},
		ReasonCode:  reasonCode,
	}
	_ = s.conn.WritePacket(disc)
}

// disconnectLocked performs the disconnect. Caller must hold s.mu.
func (s *Session) disconnectLocked(cause DisconnectCause, reasonCode byte, notice disconnectNotice) error {
	if s.state != StateConnected {
		return nil
	}

	s.state = StateDisconnecting
	select {
	case <-s.deliverStop:
	default:
		close(s.deliverStop)
	}

	if s.conn != nil {
		// Cache info before closing
		s.disconnectedAt = time.Now()
		// If connection tracks its own timestamps, we might want to sync,
		// but since we are closing it here, "now" is correct.

		if notice == noticeClient {
			s.sendDisconnect(reasonCode)
		}
		s.conn.Close()
		s.conn = nil
	}
	s.state = StateDisconnected

	if cause.DiscardsWill() {
		s.Will = nil
	}

	// Move any pending (overflow) messages to the offline queue so they
	// survive the disconnect and are delivered on next reconnect.
	s.drainPendingToOffline()

	s.msgHandler.ClearAliases()

	callback := s.onDisconnect
	epoch := s.epoch
	if callback != nil {
		go callback(s, cause, epoch)
	}

	return nil
}

// State returns the current session state.
func (s *Session) State() State {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state
}

// IsConnected returns true if the session has an active connection.
func (s *Session) IsConnected() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state == StateConnected && s.conn != nil
}

// HasExpired reports whether the session has been disconnected for longer than
// its expiry interval as of now. Connection state, expiry interval, and
// disconnect timestamp are read together under one lock: read separately they
// can come from either side of a reconnect or a SetExpiryInterval.
//
// A session that has never held a connection has no disconnect timestamp, and a
// zero one is not an expiry that elapsed in 1970. That is the state a CONNECT
// leaves behind between installing the session and attaching to it, so treating
// it as overdue would let the expiry sweep destroy a session — and the durable
// state it restored — out from under a connection still being set up.
func (s *Session) HasExpired(now time.Time) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if (s.state == StateConnected && s.conn != nil) || s.ExpiryInterval == 0 || s.disconnectedAt.IsZero() {
		return false
	}

	return now.After(s.disconnectedAt.Add(time.Duration(s.ExpiryInterval) * time.Second))
}

// GetDisconnectedAt returns when the session was disconnected.
// Cheaper than Info() when only the disconnect timestamp is needed.
func (s *Session) GetDisconnectedAt() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.disconnectedAt
}

// Conn returns the current connection (may be nil).
func (s *Session) Conn() core.Connection {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.conn
}

// Inflight returns the inflight message tracker for operations.
func (s *Session) Inflight() messages.Inflight {
	return s.msgHandler.Inflight()
}

// OfflineQueue returns the offline message queue for operations.
func (s *Session) OfflineQueue() messages.Queue {
	return s.msgHandler.OfflineQueue()
}

// NextPacketID generates the next packet ID.
func (s *Session) NextPacketID() uint16 {
	return s.msgHandler.NextPacketID()
}

// ProcessRetriesTo resends due inflight messages on the provided writer,
// encoded for generation gen's protocol version and gated by that generation's
// send quota. runSession uses this via connCtx so a superseded goroutine can
// neither redeliver onto the replacement connection nor consume or update the
// replacement generation's retry state.
func (s *Session) ProcessRetriesTo(w core.PacketWriter, gen uint64) {
	if version, ok := s.versionIfEpoch(w, gen); ok {
		quota := sendQuota{
			acquire: s.sendQuotaAcquirer(gen),
			release: func(packetID uint16) { s.ReleaseSendQuota(packetID, gen) },
		}
		s.msgHandler.resendOlderThan(RetryTimeout, w, version, quota, s.markRetryIfEpoch(gen))
	}
}

// ResendUnacknowledgedTo resends, in their original order, the outbound
// messages that were in flight when generation gen was attached. It is for a
// resumed session, which must not leave the client waiting a retry interval
// for messages its previous connection lost [MQTT-4.4.0-1]; messages restored
// from storage or taken over from another node are among them, though they
// were never sent on this node.
//
// Each resend waits for send quota, so a backlog larger than the client's
// Receive Maximum goes out as acknowledgements free it. Those arrive on the
// same connection: the caller must run this alongside its read loop, never
// before it. It returns early once gen is superseded or the session
// disconnects.
func (s *Session) ResendUnacknowledgedTo(w core.PacketWriter, gen uint64) {
	s.mu.Lock()
	if w == nil || s.epoch != gen {
		s.mu.Unlock()
		return
	}
	version := s.Version
	packetIDs := s.resumeResend
	s.resumeResend = nil
	s.mu.Unlock()

	quota := sendQuota{
		acquire: func(packetID uint16) bool { return s.AcquireSendQuota(packetID, gen) },
		release: func(packetID uint16) { s.ReleaseSendQuota(packetID, gen) },
	}
	s.msgHandler.ResendUnacknowledged(packetIDs, w, version, quota, s.markRetryIfEpoch(gen))
}

// versionIfEpoch returns the session's protocol version while gen is still
// its current connection generation and w is a connection to write to.
func (s *Session) versionIfEpoch(w core.PacketWriter, gen uint64) (byte, bool) {
	if w == nil {
		return 0, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.Version, s.epoch == gen
}

// sendQuotaAcquirer returns a retry-gate bound to generation gen.
func (s *Session) sendQuotaAcquirer(gen uint64) func(packetID uint16) bool {
	return func(packetID uint16) bool {
		return s.sendWindow.tryAcquire(packetID, gen)
	}
}

// markRetryIfEpoch marks a retransmission as sent only while gen is still the
// current connection generation. A retry flushed by a superseded connection must
// not postpone redelivery on the replacement connection.
func (s *Session) markRetryIfEpoch(gen uint64) func(packetID uint16) {
	return func(packetID uint16) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.epoch == gen {
			_ = s.msgHandler.Inflight().MarkRetry(packetID)
		}
	}
}

// WritePacket writes a packet to the connection.
func (s *Session) WritePacket(pkt packets.ControlPacket) error {
	return s.WriteControlPacket(pkt, nil)
}

// WriteControlPacket writes a control packet to the connection. Like the
// underlying core.PacketWriter, it takes ownership of pkt on every path.
func (s *Session) WriteControlPacket(pkt packets.ControlPacket, onSent func()) error {
	s.mu.RLock()
	conn := s.conn
	s.mu.RUnlock()

	if conn == nil {
		releasePacket(pkt)
		return ErrNotConnected
	}
	return conn.WriteControlPacket(pkt, onSent)
}

// WriteDataPacket writes a data packet (PUBLISH path) to the connection. It
// takes ownership of pkt on every path.
func (s *Session) WriteDataPacket(pkt packets.ControlPacket, onSent func()) error {
	s.mu.RLock()
	conn := s.conn
	s.mu.RUnlock()

	if conn == nil {
		releasePacket(pkt)
		return ErrNotConnected
	}
	return conn.WriteDataPacket(pkt, onSent)
}

// TryWriteDataPacket is a non-blocking variant that returns ErrSendQueueFull
// immediately if the send queue is full, without blocking or disconnecting. It
// takes ownership of pkt on every path.
func (s *Session) TryWriteDataPacket(pkt packets.ControlPacket, onSent func()) error {
	s.mu.RLock()
	conn := s.conn
	s.mu.RUnlock()

	if conn == nil {
		releasePacket(pkt)
		return ErrNotConnected
	}
	return conn.TryWriteDataPacket(pkt, onSent)
}

// releasePacket returns a packet that never reached a connection to its pool,
// dropping any payload reference it holds.
func releasePacket(pkt packets.ControlPacket) {
	if pkt != nil {
		pkt.Release()
	}
}

// ReadPacket reads a packet from the connection.
func (s *Session) ReadPacket() (packets.ControlPacket, error) {
	s.mu.RLock()
	conn := s.conn
	s.mu.RUnlock()

	if conn == nil {
		return nil, ErrNotConnected
	}
	return conn.ReadPacket()
}

// Touch updates the last activity timestamp.
func (s *Session) Touch() {
	s.mu.RLock()
	conn := s.conn
	s.mu.RUnlock()

	if conn != nil {
		conn.Touch()
	}
}

// SetOnDisconnect sets a disconnect callback without exposing the connection
// epoch. It is retained for callers that do not need generation-aware cleanup.
func (s *Session) SetOnDisconnect(fn func(*Session, bool)) {
	if fn == nil {
		s.SetOnDisconnectWithCause(nil)
		return
	}
	s.SetOnDisconnectWithEpoch(func(s *Session, graceful bool, _ uint64) {
		fn(s, graceful)
	})
}

// SetOnDisconnectWithEpoch sets a disconnect callback that receives the epoch
// of the physical connection that disconnected. Broker cleanup uses the epoch
// together with session identity to fence callbacks delayed past a reconnect.
//
// The callback is told only whether the connection ended in an orderly way. A
// caller that has to tell an orderly end that publishes the Will from one that
// discards it wants SetOnDisconnectWithCause.
func (s *Session) SetOnDisconnectWithEpoch(fn func(*Session, bool, uint64)) {
	if fn == nil {
		s.SetOnDisconnectWithCause(nil)
		return
	}
	s.SetOnDisconnectWithCause(func(s *Session, cause DisconnectCause, epoch uint64) {
		fn(s, cause.Orderly(), epoch)
	})
}

// SetOnDisconnectWithCause sets a disconnect callback that receives the full
// classification of how the connection ended, alongside its epoch.
func (s *Session) SetOnDisconnectWithCause(fn func(*Session, DisconnectCause, uint64)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onDisconnect = fn
}

// AddSubscription adds a subscription to the cache, or replaces its options. It
// reports whether the session did not have the filter yet.
func (s *Session) AddSubscription(filter string, opts storage.SubscribeOptions) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.subscriptions[filter]
	s.subscriptions[filter] = opts
	return !exists
}

// AddSubscriptionAlias records the original filter a client used for a
// normalized subscription filter. It is used to normalize later unsubscribe
// packets that repeat the original alias filter.
func (s *Session) AddSubscriptionAlias(original, normalized string) {
	if original == "" || normalized == "" || original == normalized {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscriptionAliases[original] = normalized
}

// ResolveSubscriptionAlias returns the normalized filter for a previously
// normalized subscription filter, or the original value when no mapping exists.
func (s *Session) ResolveSubscriptionAlias(filter string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if normalized := s.subscriptionAliases[filter]; normalized != "" {
		return normalized
	}
	return filter
}

// RemoveSubscription removes a subscription from the cache. It reports whether
// the session had the filter.
func (s *Session) RemoveSubscription(filter string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.subscriptions[filter]
	delete(s.subscriptions, filter)
	for original, normalized := range s.subscriptionAliases {
		if normalized == filter || original == filter {
			delete(s.subscriptionAliases, original)
		}
	}
	return exists
}

// GetSubscriptions returns all subscriptions.
func (s *Session) GetSubscriptions() map[string]storage.SubscribeOptions {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make(map[string]storage.SubscribeOptions, len(s.subscriptions))
	for k, v := range s.subscriptions {
		result[k] = v
	}
	return result
}

// HasSubscription reports whether a filter is already tracked for the session.
func (s *Session) HasSubscription(filter string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.subscriptions[filter]
	return ok
}

// ShouldUpdateHeartbeat applies a minimum interval between queue heartbeat updates.
// It returns true when the caller should emit a heartbeat update.
func (s *Session) ShouldUpdateHeartbeat(now time.Time, minInterval time.Duration) bool {
	if minInterval <= 0 {
		return true
	}

	nowNano := now.UnixNano()
	minDelta := minInterval.Nanoseconds()

	for {
		last := atomic.LoadInt64(&s.lastHeartbeatUpdate)
		if last != 0 && nowNano-last < minDelta {
			return false
		}
		if atomic.CompareAndSwapInt64(&s.lastHeartbeatUpdate, last, nowNano) {
			return true
		}
	}
}

// SetTopicAlias sets a topic alias for outbound use.
func (s *Session) SetTopicAlias(topic string, alias uint16) {
	s.msgHandler.SetTopicAlias(topic, alias)
}

// GetTopicAlias returns the alias for a topic (outbound).
func (s *Session) GetTopicAlias(topic string) (uint16, bool) {
	return s.msgHandler.GetTopicAlias(topic)
}

// SetInboundAlias sets an inbound topic alias.
func (s *Session) SetInboundAlias(alias uint16, topic string) {
	s.msgHandler.SetInboundAlias(alias, topic)
}

// ResolveInboundAlias resolves an inbound alias to a topic.
func (s *Session) ResolveInboundAlias(alias uint16) (string, bool) {
	return s.msgHandler.ResolveInboundAlias(alias)
}

// UpdateConnectionOptions updates session options during reconnection.
// Must be called before Connect.
func (s *Session) UpdateConnectionOptions(version byte, keepAlive time.Duration, will *storage.WillMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.Version = version
	s.KeepAlive = keepAlive
	s.Will = will

	if s.conn != nil {
		s.conn.SetKeepAlive(keepAlive) //nolint:errcheck // keepalive timer update; connection already validated
	}
}

// GetWill returns a copy of the will message.
func (s *Session) GetWill() *storage.WillMessage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.Will
}

// TakeWill transfers ownership of the current Will to the caller. Consuming it
// prevents a later clean replacement or stale disconnect callback from
// publishing the same Will a second time.
func (s *Session) TakeWill() *storage.WillMessage {
	s.mu.Lock()
	defer s.mu.Unlock()

	will := s.Will
	s.Will = nil
	return will
}

// Info returns session info for persistence.
func (s *Session) Info() *storage.Session {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return &storage.Session{
		ClientID:        s.ID,
		ExternalID:      s.ExternalID,
		Version:         s.Version,
		CleanStart:      s.CleanStart,
		ExpiryInterval:  s.ExpiryInterval,
		ConnectedAt:     s.connectedAt,
		DisconnectedAt:  s.disconnectedAt,
		Connected:       s.state == StateConnected,
		ReceiveMaximum:  s.ReceiveMaximum,
		MaxPacketSize:   s.MaxPacketSize,
		TopicAliasMax:   s.TopicAliasMax,
		RequestResponse: s.requestResponseInfo,
		RequestProblem:  s.requestProblemInfo,
	}
}

// RestoreFrom restores session state from persistence.
func (s *Session) RestoreFrom(stored *storage.Session) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.ExternalID = stored.ExternalID
	s.ExpiryInterval = stored.ExpiryInterval
	s.ReceiveMaximum = stored.ReceiveMaximum
	s.MaxPacketSize = stored.MaxPacketSize
	s.TopicAliasMax = stored.TopicAliasMax
	s.requestResponseInfo = stored.RequestResponse
	s.requestProblemInfo = stored.RequestProblem
}

// AddSubscriptionID adds a subscription ID for a filter.
func (s *Session) AddSubscriptionID(filter string, id uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ids := s.subscriptionIDs[filter]
	for _, existing := range ids {
		if existing == id {
			return
		}
	}
	s.subscriptionIDs[filter] = append(ids, id)
}

// GetSubscriptionIDs returns subscription IDs for a filter.
func (s *Session) GetSubscriptionIDs(filter string) []uint32 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	ids := s.subscriptionIDs[filter]
	if len(ids) == 0 {
		return nil
	}

	result := make([]uint32, len(ids))
	copy(result, ids)
	return result
}

// RemoveSubscriptionID removes subscription IDs for a filter.
func (s *Session) RemoveSubscriptionID(filter string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.subscriptionIDs, filter)
}

// SetConnectExpiryInterval records the Session Expiry Interval the CONNECT
// carried. It is deliberately separate from SetExpiryInterval: the effective
// interval may be a server default, while this is what the client asked for.
func (s *Session) SetConnectExpiryInterval(interval uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.connectExpiryInterval = interval
}

// ConnectExpiryInterval returns the Session Expiry Interval the CONNECT
// carried, zero when it carried none.
func (s *Session) ConnectExpiryInterval() uint32 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.connectExpiryInterval
}

// SetAuthState sets enhanced auth state.
func (s *Session) SetAuthState(method string, state any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.authMethod = method
	s.authState = state
}

// GetAuthState returns the enhanced auth state.
func (s *Session) GetAuthState() (string, any) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.authMethod, s.authState
}

// SetRequestResponseInfo sets whether client requested response info.
func (s *Session) SetRequestResponseInfo(requested bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requestResponseInfo = requested
}

// RequestsResponseInfo returns whether client requested response info.
func (s *Session) RequestsResponseInfo() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.requestResponseInfo
}

// SetRequestProblemInfo sets whether client wants detailed errors.
func (s *Session) SetRequestProblemInfo(requested bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requestProblemInfo = requested
}

// RequestsProblemInfo returns whether client wants detailed errors.
func (s *Session) RequestsProblemInfo() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.requestProblemInfo
}

// ServerCapabilities returns server capability flags.
func (s *Session) ServerCapabilities() (maxQoS byte, retainAvailable, wildcardSubAvailable, sharedSubAvailable bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.maxQoS, s.retainAvailable, s.wildcardSubAvailable, s.sharedSubAvailable
}

// MaxQoS returns the maximum QoS advertised to this connection at CONNECT.
func (s *Session) MaxQoS() byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.maxQoS
}
