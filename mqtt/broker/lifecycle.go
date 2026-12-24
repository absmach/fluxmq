// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"time"

	core "github.com/absmach/fluxmq/mqtt"
	"github.com/absmach/fluxmq/mqtt/packets"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
	"github.com/absmach/fluxmq/mqtt/session"
	"github.com/absmach/fluxmq/storage"
)

// retryCheckInterval is how often we check for expired inflight messages.
const retryCheckInterval = 1 * time.Second

// closeNotifyTimeout bounds publishing Wills and running disconnect hooks while
// the broker closes, which may depend on peers that are gone already.
const closeNotifyTimeout = 5 * time.Second

// runSession runs the main packet loop for a session using a protocolHandler.
// It handles both packet reading and message retry checking in a single goroutine
// by using short read deadlines and processing retries on timeout.
func (b *Broker) runSession(ctx context.Context, handler protocolHandler, s *session.Session, conn core.Connection, epoch uint64, keepAlive time.Duration) error {
	if conn == nil {
		return nil
	}

	// Bind all response writes and teardown to this connection generation.
	// After a takeover, cc.conn is the closed old socket and cc.epoch is stale,
	// so a superseded goroutine's writes fail harmlessly and its Disconnect is a
	// no-op — it can neither write to nor disconnect the replacement connection.
	// This replaces holding a lock across handler work, so a blocked write on a
	// stalled old connection never prevents a takeover.
	cc := newConnCtx(ctx, s, conn, epoch)

	lastActivity := time.Now()
	lastRetryCheck := time.Now()

	for {
		// Calculate read deadline: minimum of keep-alive and retry check interval
		// This allows us to check retries periodically while respecting keep-alive
		readTimeout := retryCheckInterval
		if keepAlive > 0 && keepAlive < readTimeout {
			readTimeout = keepAlive
		}
		conn.SetReadDeadline(time.Now().Add(readTimeout)) //nolint:errcheck // fails only on closed connection

		// Read from this goroutine's own connection, not s.conn. A local
		// takeover may have swapped s.conn to a newer connection; reading our
		// captured conn ensures a superseded goroutine never touches the new
		// socket and simply errors out when its own (closed) conn is torn down.
		pkt, err := conn.ReadPacket()
		if err != nil {
			// Check if this is a timeout (expected for retry checking)
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				// Check if keep-alive has actually expired
				if keepAlive > 0 {
					keepAliveDeadline := keepAlive + keepAlive/2
					if time.Since(lastActivity) > keepAliveDeadline {
						// Real keep-alive timeout - client is unresponsive
						b.telemetry.stats.DecrementConnections()
						s.DisconnectIf(false, epoch, v5.DisconnectKeepAliveTimeout) //nolint:errcheck // disconnect during keepalive timeout; connection already dead
						return err
					}
				}
				if b.shuttingDown.Load() {
					b.telemetry.stats.DecrementConnections()
					s.DisconnectIf(false, epoch, v5.DisconnectServerShuttingDown) //nolint:errcheck // shutdown in progress
					return err
				}
				// Just a retry check interval timeout - process retries and
				// continue. Retry resends go through cc, so a superseded
				// goroutine cannot deliver onto the replacement connection.
				cc.ProcessRetries()
				lastRetryCheck = time.Now()
				continue
			}

			// Real error (EOF, connection closed, etc.). Only count it as a
			// packet error on the live connection: a superseded goroutine's
			// read fails because its own socket was closed by the takeover.
			if !errors.Is(err, io.EOF) && !errors.Is(err, session.ErrNotConnected) && cc.current() {
				b.telemetry.stats.IncrementPacketErrors()
			}
			b.telemetry.stats.DecrementConnections()
			s.DisconnectIf(false, epoch, v5.DisconnectUnspecifiedError) //nolint:errcheck // disconnect on read error; connection already failed
			return err
		}

		// Bind this packet to our connection generation. A takeover may have
		// superseded us while the packet was in flight; dispatching it would
		// mutate session state now owned by the replacement connection
		// (publish, (un)subscribe, ack inflight, topic aliases, retained
		// delivery). Drop it and exit — our own socket has already been closed
		// by the takeover.
		//
		// Known limitation: this is a point-in-time check, not held across
		// dispatch. A takeover landing between this check and a mutation deep
		// in a handler can still let that one in-flight packet commit. We
		// accept that bounded window: the packet was genuinely sent by the
		// client on the old connection just before it reconnected, and the
		// only fully-closed alternatives are holding a lock across handler work
		// (which deadlocks when a response write blocks on a stalled client) or
		// threading a generation check into every shared-state commit point.
		if !cc.current() {
			b.telemetry.stats.DecrementConnections()
			return nil
		}

		// Packet received - update activity time
		lastActivity = time.Now()

		b.telemetry.stats.IncrementMessagesReceived()
		s.Touch()

		// Throttled retry check: under sustained traffic the read loop never
		// times out, so we check retries here but at most once per interval.
		if time.Since(lastRetryCheck) >= retryCheckInterval {
			cc.ProcessRetries()
			lastRetryCheck = time.Now()
		}

		if dispatchErr := dispatchPacket(handler, cc, pkt); dispatchErr != nil {
			if errors.Is(dispatchErr, io.EOF) {
				b.telemetry.stats.DecrementConnections()
				return nil
			}
			// Only a live connection's dispatch failure is a protocol error.
			// A superseded goroutine's handler write fails against its own
			// closed socket; that is expected teardown, not a protocol error.
			if cc.current() {
				b.telemetry.stats.IncrementProtocolErrors()
			}
			b.telemetry.stats.DecrementConnections()
			s.DisconnectIf(false, epoch, v5.DisconnectProtocolError) //nolint:errcheck // disconnect on protocol error; connection is being terminated
			return dispatchErr
		}
	}
}

func dispatchPacket(handler protocolHandler, s *connCtx, pkt packets.ControlPacket) error {
	switch pkt.Type() {
	case packets.PublishType:
		return handler.HandlePublish(s, pkt)
	case packets.PubAckType:
		return handler.HandlePubAck(s, pkt)
	case packets.PubRecType:
		return handler.HandlePubRec(s, pkt)
	case packets.PubRelType:
		return handler.HandlePubRel(s, pkt)
	case packets.PubCompType:
		return handler.HandlePubComp(s, pkt)
	case packets.SubscribeType:
		return handler.HandleSubscribe(s, pkt)
	case packets.UnsubscribeType:
		return handler.HandleUnsubscribe(s, pkt)
	case packets.PingReqType:
		return handler.HandlePingReq(s)
	case packets.DisconnectType:
		return handler.HandleDisconnect(s, pkt)
	case packets.AuthType:
		return handler.HandleAuth(s, pkt)
	default:
		return ErrInvalidPacketType
	}
}

// deliverBacklog sends a newly connected client what it is owed: when its
// session resumed, the messages its previous connection left unacknowledged,
// then whatever queued while it was away.
//
// It runs on its own goroutine, alongside the connection's read loop. Each QoS
// 1 and 2 delivery may wait for send quota, which only the client's
// acknowledgements free, and only the read loop reads those: delivering first
// and reading afterwards would stop for good once the backlog exceeded the
// client's Receive Maximum. A wait ends when the client acknowledges, the
// session disconnects, or a newer connection supersedes this one.
func (b *Broker) deliverBacklog(ctx context.Context, s *session.Session, conn core.Connection, epoch uint64, resumed bool,
	deliverOffline func(context.Context, *session.Session),
) {
	ctx = context.WithoutCancel(ctx)
	go func() {
		if resumed {
			// Unacknowledged messages first: they were sent before anything
			// that queued while the client was away.
			s.ResendUnacknowledgedTo(conn, epoch)
		}
		deliverOffline(ctx, s)
	}()
}

// Shutdown performs a graceful shutdown of the broker.
// It waits for connected clients to disconnect or transfers them to other
// nodes; sessions whose clients are already gone do not delay it.
func (b *Broker) Shutdown(ctx context.Context, drainTimeout time.Duration) error {
	b.shuttingDown.Store(true)

	b.telemetry.logger.Info("Starting shutdown", "drain_timeout", drainTimeout)

	// Wait for drain timeout or until all sessions disconnect
	drainDeadline := time.Now().Add(drainTimeout)
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			b.telemetry.logger.Warn("Shutdown cancelled by context")
			return b.close(ctx)
		case <-ticker.C:
			count := b.connectedSessionCount()
			if count == 0 {
				b.telemetry.logger.Info("All sessions disconnected")
				return b.close(ctx)
			}
			if time.Now().After(drainDeadline) {
				b.telemetry.logger.Info("Drain timeout reached", "remaining_sessions", count)
				// Transfer remaining sessions to other nodes (if clustered)
				if b.cluster != nil {
					b.transferActiveSessions(ctx)
				}
				return b.close(ctx)
			}
			b.telemetry.logger.Info("Waiting for sessions to drain", "remaining", count)
		}
	}
}

// connectedSessionCount is how many sessions still have a client attached.
// The session map also holds persistent sessions whose clients have gone, and
// those stay until they expire, so draining must not wait for them.
func (b *Broker) connectedSessionCount() int {
	count := 0
	b.sessionsMap.ForEach(func(s *session.Session) {
		if s.IsConnected() {
			count++
		}
	})
	return count
}

// transferActiveSessions transfers active sessions to other cluster nodes.
func (b *Broker) transferActiveSessions(ctx context.Context) {
	b.globalMu.Lock()
	defer b.globalMu.Unlock()

	transferred := 0
	b.sessionsMap.ForEach(func(s *session.Session) {
		if !s.IsConnected() {
			return
		}

		// Release session ownership so another node can take it
		if err := b.cluster.ReleaseSession(ctx, s.ID); err != nil {
			b.telemetry.logger.Error("Failed to release session during shutdown",
				"client_id", s.ID,
				"error", err)
			return
		}

		transferred++
		b.telemetry.logger.Info("Released session for takeover",
			"client_id", s.ID)
	})

	if transferred > 0 {
		b.telemetry.logger.Info("Released sessions for cluster takeover", "count", transferred)
		// Give clients brief moment to reconnect to other nodes
		time.Sleep(2 * time.Second)
	}
}

// Close shuts down the broker immediately.
func (b *Broker) Close() error {
	return b.close(context.Background())
}

// close does not stop when ctx ends: by then the sessions still have to be
// stored.
func (b *Broker) close(ctx context.Context) error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}

	close(b.stopCh)
	b.wg.Wait()

	b.closeSessions(context.WithoutCancel(ctx))

	// Close webhook notifier if enabled
	if b.telemetry.webhooks != nil {
		if err := b.telemetry.webhooks.Close(); err != nil {
			b.logError("close_webhooks", err)
		}
	}

	// Close event hook if enabled
	if b.eventHook != nil {
		if err := b.eventHook.Close(); err != nil {
			b.logError("close_event_hook", err)
		}
	}

	// Stop queue manager if enabled
	if b.queueManager != nil {
		if err := b.queueManager.Stop(); err != nil {
			b.logError("close_queue_manager", err)
		}
	}

	return nil
}

// closeSessions ends every connection and writes to storage what the next
// process needs to resume the sessions.
//
// It does the work of the disconnect callback itself, because Close must not
// return, and the stores must not close, before that work is done. Cluster
// records are left to the node's lease, so an unreachable cluster cannot hold
// up the shutdown.
func (b *Broker) closeSessions(ctx context.Context) {
	b.globalMu.Lock()
	defer b.globalMu.Unlock()

	notifyCtx, cancel := context.WithTimeout(withoutQuotaWait(ctx), closeNotifyTimeout)
	defer cancel()

	var sessions []*session.Session
	b.sessionsMap.ForEach(func(s *session.Session) { sessions = append(sessions, s) })

	var disconnected []string
	var dueWills []*storage.WillMessage
	for _, s := range sessions {
		sessionLock := b.sessionLocks.Key(s.ID)
		sessionLock.Lock()
		s.SetOnDisconnectWithCause(nil)
		if s.IsConnected() {
			s.Disconnect(false, v5.DisconnectServerShuttingDown) //nolint:errcheck // best-effort disconnect during broker close
			disconnected = append(disconnected, s.ID)
		}
		if s.State() == session.StateDisconnected {
			if will := b.takeDueWill(ctx, s); will != nil {
				dueWills = append(dueWills, will)
			}
		}
		sessionLock.Unlock()
	}

	// Published before the sessions are written, so that a Will reaches the
	// offline queues of the persistent sessions subscribed to it.
	for _, will := range dueWills {
		if err := b.publishWillMessage(notifyCtx, will); err != nil {
			b.logError("publish_will_on_close", err, slog.String("client_id", will.ClientID))
		}
	}
	for _, clientID := range disconnected {
		b.emitClientDisconnected(notifyCtx, clientID, disconnectReasonError)
	}

	// Finish the deliveries still in progress before writing the sessions.
	if b.fanOutPool != nil {
		b.fanOutPool.Close()
	}

	for _, s := range sessions {
		b.closeSession(ctx, s)
	}
}

// closeSession stores a disconnected session, or deletes what was stored of one
// that ends with its connection, and gives it up.
func (b *Broker) closeSession(ctx context.Context, s *session.Session) {
	sessionLock := b.sessionLocks.Key(s.ID)
	sessionLock.Lock()
	defer sessionLock.Unlock()

	// Another node may have taken the session over since the close began. It is
	// that node's now, and a record left here would bring it back after a restart.
	if b.sessionsMap.Get(s.ID) != s {
		return
	}
	// A disconnect callback still waiting for the lock finds the session gone.
	b.sessionsMap.Delete(s.ID)

	if s.ExpiryInterval == 0 {
		if err := b.deleteDurableSessionState(ctx, s.ID); err != nil {
			b.logError("delete_session_on_close", err, slog.String("client_id", s.ID))
		}
		return
	}
	b.persistSessionInfo(s)
	b.persistSessionMessages(s)
}
