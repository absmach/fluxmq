// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package coap

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/storage"
	coapmsg "github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/mux"
)

const (
	// maxObservationsPerConn bounds what one endpoint can hold open.
	maxObservationsPerConn = 32

	// notificationQueueSize bounds the notifications waiting for one observer.
	// An observer that falls behind loses the oldest: an observation reports
	// the latest state of a resource, not every change (RFC 7641 section 1.3).
	notificationQueueSize = 8

	// notificationTimeout covers a confirmable notification's retransmissions
	// (MAX_TRANSMIT_WAIT, RFC 7252 section 4.8.2).
	notificationTimeout = 100 * time.Second

	// observeSequenceMask keeps the Observe sequence to its 24 bits.
	observeSequenceMask = 1<<24 - 1

	// clusterOpTimeout bounds each cluster call made to add or remove an
	// observation.
	clusterOpTimeout = 5 * time.Second
)

var (
	errTooManyObservations = errors.New("too many observations on this endpoint")
	errObservationsClosed  = errors.New("observations closed")
	errObservationEnded    = errors.New("observation ended while it was being registered")
)

// SubscriptionRouter is the broker's shared subscription router. An
// observation is a subscription in it, so every protocol's publishes reach it.
type SubscriptionRouter interface {
	Subscribe(clientID string, filter string, qos byte, opts storage.SubscribeOptions) error
	Unsubscribe(clientID string, filter string) error
	Match(topic string) ([]*storage.Subscription, error)
}

// SubscriptionCluster announces subscriptions to the other nodes, so a
// message published there is routed to this node's observers. The cluster
// routes a publish to the node that owns the subscriber, so each observation
// also claims its ID for this node. Both live no longer than this node's
// lease, so a node that dies leaves none of its observations behind.
type SubscriptionCluster interface {
	NodeID() string
	AcquireSession(ctx context.Context, clientID, nodeID string) error
	ReleaseSession(ctx context.Context, clientID string) error
	AddEphemeralSubscription(ctx context.Context, clientID, filter string, qos byte, opts storage.SubscribeOptions) error
	RemoveSubscription(ctx context.Context, clientID, filter string) error
}

// Observations holds the CoAP observers (RFC 7641) of every CoAP listener and
// sends them the messages published on the topics they observe.
//
// Notifications are confirmable. The ACK proves the observer is still there,
// and an observer that answers one with a Reset, or does not answer at all,
// is removed (RFC 7641 sections 3.6 and 4.5).
type Observations struct {
	router  SubscriptionRouter
	cluster SubscriptionCluster
	logger  *slog.Logger

	// notifyTimeout bounds the wait for a notification's ACK.
	notifyTimeout time.Duration

	nextID atomic.Uint64

	mu     sync.Mutex
	byID   map[string]*observation
	byConn map[mux.Conn]map[string]*observation
	// hooked holds the connections whose close already ends their
	// observations, so the hook is added once per connection.
	hooked map[mux.Conn]struct{}
	closed bool
}

type observation struct {
	id     string
	filter string
	conn   mux.Conn
	token  coapmsg.Token

	mu       sync.Mutex
	queue    [][]byte
	wake     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	seq      uint32
}

// NewObservations creates the observation registry. cluster may be nil on a
// single node.
func NewObservations(router SubscriptionRouter, cluster SubscriptionCluster, logger *slog.Logger) *Observations {
	if logger == nil {
		logger = slog.Default()
	}
	return &Observations{
		router:        router,
		cluster:       cluster,
		logger:        logger,
		notifyTimeout: notificationTimeout,
		byID:          make(map[string]*observation),
		byConn:        make(map[mux.Conn]map[string]*observation),
		hooked:        make(map[mux.Conn]struct{}),
	}
}

// IsObserver reports whether clientID names a CoAP observation.
func IsObserver(clientID string) bool {
	return corebroker.IsCoAPObserver(clientID)
}

// observationID names an observation in the router and the cluster. The
// address and token make it readable; the node ID keeps it unique across the
// cluster, since one endpoint may reach several nodes, and the sequence
// number keeps it unique on this node, since it may reach several listeners.
func (o *Observations) observationID(conn mux.Conn, token coapmsg.Token) string {
	remote := ""
	if addr := conn.RemoteAddr(); addr != nil {
		remote = addr.String()
	}
	node := ""
	if o.cluster != nil {
		node = o.cluster.NodeID()
	}
	return corebroker.CoAPObserverPrefix + node + "/" + remote + "/" + hex.EncodeToString(token) + "/" + strconv.FormatUint(o.nextID.Add(1), 10)
}

// register starts an observation of filter by the endpoint behind conn under
// token. A registration with a token already in use on conn replaces that
// observation, as a client re-registering expects (RFC 7641 section 3.3.1).
// It returns the sequence number for the registration's response, and start,
// which starts sending notifications; calls after the first do nothing.
// Messages published before start wait for it, so the caller runs start once
// the registration's response is written, and no notification overtakes it.
func (o *Observations) register(conn mux.Conn, token coapmsg.Token, filter string) (seq uint32, start func(), err error) {
	obs, old, hook, err := o.add(conn, token, filter)
	if err != nil {
		return 0, nil, err
	}
	if old != nil {
		o.unsubscribe(context.Background(), old)
	}
	if hook {
		// A connection that goes away, whether the client closed it, the
		// server stopped, or it stopped answering, takes its observations
		// with it.
		conn.AddOnClose(func() { o.removeConn(conn) })
	}

	if err := o.subscribe(obs); err != nil {
		o.drop(obs)
		return 0, nil, err
	}
	// go-coap drops a close hook added after the connection closed, and a
	// close or cancel that ran while the subscription was being made found
	// nothing to unsubscribe. Either way the subscription is undone here.
	if conn.Context().Err() != nil {
		o.removeConn(conn)
	}
	if !o.registered(obs) {
		o.unsubscribe(context.Background(), obs)
		return 0, nil, errObservationEnded
	}

	var once sync.Once
	return obs.seq, func() { once.Do(func() { go o.send(obs) }) }, nil
}

// add indexes a new observation, replacing old, the one conn held under
// token, if any. hook reports whether conn still needs its close hook.
func (o *Observations) add(conn mux.Conn, token coapmsg.Token, filter string) (obs, old *observation, hook bool, err error) {
	id := o.observationID(conn, token)
	key := string(token)

	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return nil, nil, false, errObservationsClosed
	}
	perConn := o.byConn[conn]
	old = perConn[key]
	if old == nil && len(perConn) >= maxObservationsPerConn {
		return nil, nil, false, errTooManyObservations
	}
	if old != nil {
		o.removeLocked(old)
		// Removing the connection's only observation drops its map.
		perConn = o.byConn[conn]
	}
	obs = &observation{
		id:     id,
		filter: filter,
		conn:   conn,
		token:  append(coapmsg.Token(nil), token...),
		wake:   make(chan struct{}, 1),
		done:   make(chan struct{}),
		seq:    1,
	}
	if perConn == nil {
		perConn = make(map[string]*observation)
		o.byConn[conn] = perConn
	}
	perConn[key] = obs
	o.byID[id] = obs
	_, hooked := o.hooked[conn]
	o.hooked[conn] = struct{}{}
	return obs, old, !hooked, nil
}

// subscribe adds obs to the router and, on a cluster, claims its ID for this
// node and announces its subscription. An observation the cluster does not
// know about would get only this node's messages, so a cluster failure fails
// the registration. On failure it undoes only the steps it completed, so it
// never removes what it did not add. A subscription whose deadline expired may
// have been stored before the reply was lost, so it is removed as well.
func (o *Observations) subscribe(obs *observation) error {
	if err := o.router.Subscribe(obs.id, obs.filter, 0, storage.SubscribeOptions{}); err != nil {
		return err
	}
	if o.cluster == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), clusterOpTimeout)
	defer cancel()
	if err := o.cluster.AcquireSession(ctx, obs.id, o.cluster.NodeID()); err != nil {
		o.routerUnsubscribe(obs)
		return err
	}
	if err := o.cluster.AddEphemeralSubscription(ctx, obs.id, obs.filter, 0, storage.SubscribeOptions{}); err != nil {
		// The subscription attempt may have exhausted its deadline.
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), clusterOpTimeout)
		defer cleanupCancel()
		if ctx.Err() != nil {
			if rmErr := o.cluster.RemoveSubscription(cleanupCtx, obs.id, obs.filter); rmErr != nil {
				o.logger.Error("coap_observe_cluster_unsubscribe_failed", slog.String("filter", obs.filter), slog.String("error", rmErr.Error()))
			}
		}
		if relErr := o.cluster.ReleaseSession(cleanupCtx, obs.id); relErr != nil {
			o.logger.Error("coap_observe_cluster_release_failed", slog.String("filter", obs.filter), slog.String("error", relErr.Error()))
		}
		o.routerUnsubscribe(obs)
		return err
	}
	return nil
}

// registered reports whether obs is still registered.
func (o *Observations) registered(obs *observation) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.byID[obs.id] == obs
}

// drop removes obs from the indexes and stops its sender, leaving its
// subscriptions alone.
func (o *Observations) drop(obs *observation) {
	o.mu.Lock()
	o.removeLocked(obs)
	o.mu.Unlock()
}

// deregister ends the observation conn holds under token, if any.
func (o *Observations) deregister(conn mux.Conn, token coapmsg.Token) {
	o.mu.Lock()
	obs := o.byConn[conn][string(token)]
	if obs != nil {
		o.removeLocked(obs)
	}
	o.mu.Unlock()
	if obs != nil {
		o.unsubscribe(context.Background(), obs)
	}
}

// observing reports whether conn holds any observation.
func (o *Observations) observing(conn mux.Conn) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.byConn[conn]) > 0
}

func (o *Observations) remove(ctx context.Context, obs *observation) {
	o.mu.Lock()
	removed := o.removeLocked(obs)
	o.mu.Unlock()
	if removed {
		o.unsubscribe(ctx, obs)
	}
}

func (o *Observations) removeConn(conn mux.Conn) {
	o.mu.Lock()
	perConn := o.byConn[conn]
	removed := make([]*observation, 0, len(perConn))
	for _, obs := range perConn {
		if o.removeLocked(obs) {
			removed = append(removed, obs)
		}
	}
	delete(o.byConn, conn)
	delete(o.hooked, conn)
	o.mu.Unlock()
	for _, obs := range removed {
		o.unsubscribe(context.Background(), obs)
	}
}

// removeLocked drops obs from the indexes and stops its sender. It reports
// whether obs was still registered. Caller holds o.mu.
func (o *Observations) removeLocked(obs *observation) bool {
	if o.byID[obs.id] != obs {
		return false
	}
	delete(o.byID, obs.id)
	if perConn := o.byConn[obs.conn]; perConn != nil {
		if perConn[string(obs.token)] == obs {
			delete(perConn, string(obs.token))
		}
		if len(perConn) == 0 {
			delete(o.byConn, obs.conn)
		}
	}
	obs.stop()
	return true
}

func (o *Observations) unsubscribe(ctx context.Context, obs *observation) {
	o.routerUnsubscribe(obs)
	if o.cluster == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, clusterOpTimeout)
	defer cancel()
	if err := o.cluster.RemoveSubscription(ctx, obs.id, obs.filter); err != nil {
		o.logger.Error("coap_observe_cluster_unsubscribe_failed", slog.String("filter", obs.filter), slog.String("error", err.Error()))
	}
	if err := o.cluster.ReleaseSession(ctx, obs.id); err != nil {
		o.logger.Error("coap_observe_cluster_release_failed", slog.String("filter", obs.filter), slog.String("error", err.Error()))
	}
}

func (o *Observations) routerUnsubscribe(obs *observation) {
	if err := o.router.Unsubscribe(obs.id, obs.filter); err != nil {
		o.logger.Debug("coap_observe_unsubscribe_failed", slog.String("filter", obs.filter), slog.String("error", err.Error()))
	}
}

// Close ends every observation.
func (o *Observations) Close() {
	o.mu.Lock()
	o.closed = true
	all := make([]*observation, 0, len(o.byID))
	for _, obs := range o.byID {
		if o.removeLocked(obs) {
			all = append(all, obs)
		}
	}
	o.mu.Unlock()
	for _, obs := range all {
		o.unsubscribe(context.Background(), obs)
	}
}

// HandleSessionLeaseLost ends the observations among clientIDs. This node
// lost its claim to them, so the cluster no longer routes their messages
// here; the client registers again when it notices the silence.
func (o *Observations) HandleSessionLeaseLost(ctx context.Context, clientIDs []string) {
	for _, id := range clientIDs {
		o.mu.Lock()
		obs := o.byID[id]
		o.mu.Unlock()
		if obs != nil {
			o.remove(ctx, obs)
		}
	}
}

// Deliver queues payload for the observation named clientID. It matches
// broker.CrossDeliverFunc, through which the brokers hand over the messages
// for CoAP observers published on this node.
//
// Notifications carry no Content-Format: messages published on this node do
// not bring their content type here, and leaving it out everywhere keeps a
// notification the same wherever its message was published.
func (o *Observations) Deliver(_ context.Context, clientID string, _ string, payload []byte, _ byte, _ map[string]string) {
	o.deliver(clientID, payload)
}

// DeliverToClusterMessage queues a message another node routed to one of this
// node's observers.
func (o *Observations) DeliverToClusterMessage(_ context.Context, clientID string, msg *message.Envelope) error {
	o.deliver(clientID, msg.PayloadBytes())
	return nil
}

// ForwardPublish delivers a message published on another node to this node's
// observers of its topic.
func (o *Observations) ForwardPublish(_ context.Context, msg *message.Envelope) error {
	subs, err := o.router.Match(msg.Topic)
	if err != nil {
		return err
	}
	for _, sub := range subs {
		if IsObserver(sub.ClientID) {
			o.deliver(sub.ClientID, msg.PayloadBytes())
		}
	}
	return nil
}

func (o *Observations) deliver(clientID string, payload []byte) {
	o.mu.Lock()
	obs := o.byID[clientID]
	o.mu.Unlock()
	if obs == nil {
		return
	}
	// The caller may reuse payload once this returns; the send is later.
	obs.enqueue(bytes.Clone(payload))
}

func (obs *observation) enqueue(payload []byte) {
	obs.mu.Lock()
	if len(obs.queue) == notificationQueueSize {
		obs.queue = obs.queue[1:]
	}
	obs.queue = append(obs.queue, payload)
	obs.mu.Unlock()
	select {
	case obs.wake <- struct{}{}:
	default:
	}
}

func (obs *observation) next() ([]byte, bool) {
	obs.mu.Lock()
	defer obs.mu.Unlock()
	if len(obs.queue) == 0 {
		return nil, false
	}
	n := obs.queue[0]
	obs.queue = obs.queue[1:]
	return n, true
}

func (obs *observation) nextSeq() uint32 {
	obs.mu.Lock()
	defer obs.mu.Unlock()
	obs.seq = (obs.seq + 1) & observeSequenceMask
	return obs.seq
}

func (obs *observation) stop() {
	obs.stopOnce.Do(func() { close(obs.done) })
}

// send writes the observation's notifications one at a time, each waiting for
// its ACK, so a slow observer holds up only itself.
func (o *Observations) send(obs *observation) {
	for {
		select {
		case <-obs.done:
			return
		case <-obs.wake:
		}
		for {
			payload, ok := obs.next()
			if !ok {
				break
			}
			if err := o.notify(obs, payload); err != nil {
				select {
				case <-obs.done:
				default:
					o.logger.Debug("coap_observe_notification_failed",
						slog.String("filter", obs.filter),
						slog.String("error", err.Error()))
				}
				o.remove(context.Background(), obs)
				return
			}
		}
	}
}

func (o *Observations) notify(obs *observation, payload []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), o.notifyTimeout)
	defer cancel()
	go func() {
		// An observation ended while a notification waits for its ACK stops
		// waiting.
		select {
		case <-obs.done:
			cancel()
		case <-ctx.Done():
		}
	}()

	msg := obs.conn.AcquireMessage(ctx)
	defer obs.conn.ReleaseMessage(msg)
	msg.SetCode(codes.Content)
	msg.SetType(coapmsg.Confirmable)
	msg.SetToken(obs.token)
	msg.SetObserve(obs.nextSeq())
	msg.SetBody(bytes.NewReader(payload))
	return obs.conn.WriteMessage(msg)
}

// mediaType maps a recorded content type back to its CoAP Content-Format.
func mediaType(contentType string) (coapmsg.MediaType, bool) {
	if contentType == "" {
		return 0, false
	}
	cf, err := coapmsg.ToMediaType(contentType)
	return cf, err == nil
}
