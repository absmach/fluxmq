// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package coap

import (
	"context"
	"sync/atomic"
	"time"

	dtlsServer "github.com/plgd-dev/go-coap/v3/dtls/server"
	"github.com/plgd-dev/go-coap/v3/mux"
	udpClient "github.com/plgd-dev/go-coap/v3/udp/client"
	udpServer "github.com/plgd-dev/go-coap/v3/udp/server"
)

const (
	// defaultSessionIdleTimeout is how long a session without observations
	// may stay silent before it is dropped, as go-coap does by default.
	defaultSessionIdleTimeout = 16 * time.Second

	// defaultObserveKeepAlive is how long a session holding observations may
	// stay silent before the server pings it to see whether it is still
	// there. Notifications are confirmable, so a busy observer proves itself;
	// this covers observers of topics that are quiet.
	defaultObserveKeepAlive = 2 * time.Minute

	// keepAlivePingTimeout covers a confirmable ping's retransmissions.
	keepAlivePingTimeout = 100 * time.Second
)

// sessionMonitor decides when a UDP or DTLS session has gone. A session
// without observations closes after idleTimeout of silence. One holding
// observations is expected to be silent, since it is waiting for
// notifications, so it is pinged after keepAlive and closed only when the
// ping is not answered. Closing a session ends its observations.
type sessionMonitor struct {
	lastActivity atomic.Int64
	pinging      atomic.Bool

	idleTimeout time.Duration
	keepAlive   time.Duration
	observing   func(mux.Conn) bool
}

func newSessionMonitor(idleTimeout, keepAlive time.Duration, observing func(mux.Conn) bool) *sessionMonitor {
	m := &sessionMonitor{idleTimeout: idleTimeout, keepAlive: keepAlive, observing: observing}
	m.Notify()
	return m
}

func (m *sessionMonitor) Notify() {
	m.lastActivity.Store(time.Now().UnixNano())
}

func (m *sessionMonitor) CheckInactivity(now time.Time, cc *udpClient.Conn) {
	silent := now.Sub(time.Unix(0, m.lastActivity.Load()))
	if m.observing == nil || !m.observing(cc) {
		if silent > m.idleTimeout {
			_ = cc.Close()
		}
		return
	}
	if silent <= m.keepAlive || !m.pinging.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer m.pinging.Store(false)
		ctx, cancel := context.WithTimeout(cc.Context(), keepAlivePingTimeout)
		defer cancel()
		if err := cc.Ping(ctx); err != nil {
			_ = cc.Close()
			return
		}
		m.Notify()
	}()
}

// sessionMonitorOption installs a sessionMonitor on every session a UDP or
// DTLS server accepts.
type sessionMonitorOption struct {
	idleTimeout time.Duration
	keepAlive   time.Duration
	observing   func(mux.Conn) bool
}

func (o sessionMonitorOption) create() udpClient.InactivityMonitor {
	// A session still retransmitting a confirmable message is not idle.
	return udpClient.DeferInactivityWhileConfirmableMessagesPending(newSessionMonitor(o.idleTimeout, o.keepAlive, o.observing))
}

func (o sessionMonitorOption) UDPServerApply(cfg *udpServer.Config) {
	cfg.CreateInactivityMonitor = o.create
}

func (o sessionMonitorOption) DTLSServerApply(cfg *dtlsServer.Config) {
	cfg.CreateInactivityMonitor = o.create
}
