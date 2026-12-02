// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"

	core "github.com/absmach/fluxmq/mqtt"
	"github.com/absmach/fluxmq/mqtt/packets"
	"github.com/absmach/fluxmq/mqtt/session"
)

// connCtx binds a session to the specific connection generation a runSession
// goroutine owns. All client-response writes target that connection and
// teardown is scoped to its epoch.
//
// This is what makes a local session takeover generation-safe without holding
// a lock across handler work: once a connection has been superseded, conn is
// the closed old socket and epoch is stale, so a leftover goroutine's writes
// fail harmlessly and its Disconnect is a no-op. It can neither write to nor
// disconnect the replacement connection, and because no lock is held across a
// handler, a write that blocks on a stalled old connection never stalls the
// takeover.
//
// connCtx embeds *session.Session, so handlers transparently see the full
// session API; only the connection-bound operations are overridden here.
//
// ctx is the connection's own context, carried here because the authorization
// interfaces need it on every PUBLISH and SUBSCRIBE. It follows the connection
// rather than the session: closing a superseded generation cancels only that
// generation's in-flight callouts.
type connCtx struct {
	*session.Session
	ctx   context.Context
	conn  core.Connection
	epoch uint64
	// ingress is the publish counter for conn's transport.
	ingress ingressSource
}

func newConnCtx(ctx context.Context, s *session.Session, conn core.Connection, epoch uint64) *connCtx {
	return &connCtx{Session: s, ctx: ctx, conn: conn, epoch: epoch, ingress: ingressSourceOf(conn)}
}

func (c *connCtx) WritePacket(pkt packets.ControlPacket) error {
	if c.conn == nil {
		if pkt != nil {
			pkt.Release()
		}
		return session.ErrNotConnected
	}
	return c.conn.WritePacket(pkt)
}

// ProcessRetries resends due inflight messages on the bound connection rather
// than the session's current connection, so a superseded goroutine cannot
// redeliver onto the replacement.
func (c *connCtx) ProcessRetries() {
	if c.conn == nil {
		return
	}
	c.Session.ProcessRetriesTo(c.conn, c.epoch)
}

// Disconnect tears down only if this is still the current connection
// generation, so a stale DISCONNECT cannot close the replacement connection.
func (c *connCtx) Disconnect(graceful bool, reasonCode byte) error {
	return c.Session.DisconnectIf(graceful, c.epoch, reasonCode)
}

// DisconnectWithCause is Disconnect with an explicit classification of how the
// connection ended, for the cases where that is not just "clean or not".
func (c *connCtx) DisconnectWithCause(cause session.DisconnectCause, reasonCode byte) error {
	return c.Session.DisconnectWithCauseIf(cause, c.epoch, reasonCode)
}

// current reports whether this is still the active connection generation. A
// superseded goroutine reads and writes its own closed socket, so its read and
// dispatch failures are expected teardown — not packet or protocol errors —
// and must not be counted as such.
func (c *connCtx) current() bool {
	return c.Session.Epoch() == c.epoch
}
