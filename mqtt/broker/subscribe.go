// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/broker/events"
	"github.com/absmach/fluxmq/mqtt/session"
	qtypes "github.com/absmach/fluxmq/queue/types"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/topics"
)

// subscribe adds a subscription for a session (internal domain method).
func (b *Broker) subscribe(s *session.Session, filter string, qos byte, opts storage.SubscribeOptions) error {
	b.logOp("subscribe", slog.String("client_id", s.ID), slog.String("filter", filter), slog.Int("qos", int(qos)))

	// Check if this is a queue subscription
	route := b.routeResolver.Resolve(filter)
	if b.queueManager != nil && route.Kind == broker.RouteQueue {
		ctx := context.Background()
		groupID := opts.ConsumerGroup // ConsumerGroup from SubscribeOptions (set by handler)
		proxyNodeID := ""
		if b.cluster != nil {
			proxyNodeID = b.cluster.NodeID()
		}

		queueName, pattern := route.QueueName, route.Pattern

		b.logOp("queue_subscribe",
			slog.String("client_id", s.ID),
			slog.String("queue", queueName),
			slog.String("pattern", pattern),
			slog.String("group", groupID))

		// Stream queues must use stream-mode consumer groups; otherwise reusing
		// a group created by AMQP stream consumers causes mode mismatch errors.
		if queueCfg, err := b.queueManager.GetQueue(ctx, queueName); err == nil &&
			queueCfg != nil && queueCfg.Type == qtypes.QueueTypeStream {
			cursor := &qtypes.CursorOption{
				Position: qtypes.CursorDefault,
				Mode:     qtypes.GroupModeStream,
			}
			return b.queueManager.SubscribeWithCursor(ctx, queueName, pattern, s.ID, groupID, proxyNodeID, cursor)
		}

		// A classic queue tracks every delivery until the consumer settles it, and
		// this broker settles on PUBACK. At QoS 0 the protocol sends none, so
		// the subscription could only be honoured by discarding every message
		// as it is delivered. Refuse it instead of accepting a subscription
		// that quietly loses work.
		if qos == 0 {
			b.logOp("queue_subscribe_rejected",
				slog.String("client_id", s.ID),
				slog.String("queue", queueName),
				slog.String("reason", "classic queue requires QoS 1 or 2"))
			return ErrQueueSubscriptionRequiresQoS
		}

		return b.queueManager.Subscribe(ctx, queueName, pattern, s.ID, groupID, proxyNodeID)
	}

	b.routeSubscription(s.ID, filter, qos, opts)

	sub := &storage.Subscription{
		ClientID: s.ID,
		Filter:   filter,
		QoS:      qos,
		Options:  opts,
	}
	if err := b.stores.subscriptions.Add(sub); err != nil {
		return fmt.Errorf("failed to persist subscription: %w", err)
	}

	// Add subscription to cluster
	if b.cluster != nil {
		ctx := context.Background()
		if err := b.cluster.AddSubscription(ctx, s.ID, filter, qos, opts); err != nil {
			b.logError("cluster_add_subscription", err, slog.String("client_id", s.ID), slog.String("filter", filter))
		}
	}

	b.addToSession(s, filter, opts)

	// Webhook: subscription created
	if b.telemetry.webhooks != nil {
		b.telemetry.webhooks.Notify(context.Background(), events.SubscriptionCreated{ //nolint:errcheck // fire-and-forget webhook notification
			ClientID:       s.ID,
			TopicFilter:    filter,
			QoS:            qos,
			SubscriptionID: 0, // MQTT 5.0 subscription ID not available at broker level
		})
	}

	// Event hook: subscription created
	if b.eventHook != nil {
		if err := b.eventHook.OnSubscribe(context.Background(), s.ID, filter, qos); err != nil {
			b.logError("event_hook_subscribe", err, slog.String("client_id", s.ID), slog.String("filter", filter))
		}
	}

	return nil
}

// addToSession records a subscription on its session. Only one the session did
// not have yet counts as added: a client may subscribe to a filter repeatedly.
func (b *Broker) addToSession(s *session.Session, filter string, opts storage.SubscribeOptions) {
	if !s.AddSubscription(filter, opts) {
		return
	}
	b.telemetry.stats.IncrementSubscriptions()
	if b.telemetry.metrics != nil {
		b.telemetry.metrics.RecordSubscriptionAdded()
	}
}

// removeFromSession undoes addToSession.
func (b *Broker) removeFromSession(s *session.Session, filter string) {
	if !s.RemoveSubscription(filter) {
		return
	}
	b.telemetry.stats.DecrementSubscriptions()
	if b.telemetry.metrics != nil {
		b.telemetry.metrics.RecordSubscriptionRemoved()
	}
}

// routeSubscription makes local publishes reach a subscription. A member of a
// share group joins the group, and the router holds one entry for the group.
func (b *Broker) routeSubscription(clientID, filter string, qos byte, opts storage.SubscribeOptions) {
	if topics.IsShared(filter) {
		if !b.sharedSubs.Subscribe(clientID, filter, qos) {
			return // Not the first member, so the group is routed already.
		}
		clientID, filter = shareGroupRoute(filter)
	}
	b.router.Subscribe(clientID, filter, qos, opts) //nolint:errcheck // subscribe errors are non-fatal; message routing degrades gracefully
}

// unrouteSubscription undoes routeSubscription.
func (b *Broker) unrouteSubscription(clientID, filter string) {
	if topics.IsShared(filter) {
		if !b.sharedSubs.Unsubscribe(clientID, filter) {
			return // The group has other members.
		}
		clientID, filter = shareGroupRoute(filter)
	}
	b.router.Unsubscribe(clientID, filter) //nolint:errcheck // best-effort cleanup on unsubscribe
}

// shareGroupRoute returns the client ID and topic filter a share group has in
// the router.
func shareGroupRoute(filter string) (clientID, topicFilter string) {
	shareName, topicFilter, _ := topics.ParseShared(filter)
	return "$share/" + shareName + "/" + topicFilter, topicFilter
}

// unsubscribeInternal removes a subscription for a session (internal domain method).
func (b *Broker) unsubscribeInternal(s *session.Session, filter string) error {
	b.logOp("unsubscribe", slog.String("client_id", s.ID), slog.String("filter", filter))

	// Check if this is a queue unsubscription
	unsubRoute := b.routeResolver.Resolve(filter)
	if b.queueManager != nil && unsubRoute.Kind == broker.RouteQueue {
		ctx := context.Background()
		groupID := "" // Will be derived from clientID in queue manager

		queueName, pattern := unsubRoute.QueueName, unsubRoute.Pattern

		b.logOp("queue_unsubscribe",
			slog.String("client_id", s.ID),
			slog.String("queue", queueName),
			slog.String("pattern", pattern))

		return b.queueManager.Unsubscribe(ctx, queueName, pattern, s.ID, groupID)
	}

	b.unrouteSubscription(s.ID, filter)

	if err := b.stores.subscriptions.Remove(s.ID, filter); err != nil {
		return fmt.Errorf("failed to remove subscription: %w", err)
	}

	// Remove subscription from cluster
	if b.cluster != nil {
		ctx := context.Background()
		if err := b.cluster.RemoveSubscription(ctx, s.ID, filter); err != nil {
			b.logError("cluster_remove_subscription", err, slog.String("client_id", s.ID), slog.String("filter", filter))
		}
	}

	b.removeFromSession(s, filter)

	// Webhook: subscription removed
	if b.telemetry.webhooks != nil {
		b.telemetry.webhooks.Notify(context.Background(), events.SubscriptionRemoved{ //nolint:errcheck // fire-and-forget webhook notification
			ClientID:    s.ID,
			TopicFilter: filter,
		})
	}

	// Event hook: subscription removed
	if b.eventHook != nil {
		if err := b.eventHook.OnUnsubscribe(context.Background(), s.ID, filter); err != nil {
			b.logError("event_hook_unsubscribe", err, slog.String("client_id", s.ID), slog.String("filter", filter))
		}
	}

	return nil
}

// Subscribe adds a subscription (implements Service interface).
func (b *Broker) Subscribe(clientID string, filter string, qos byte, opts storage.SubscribeOptions) error {
	s := b.Get(clientID)
	if s == nil {
		return ErrSessionNotFound
	}

	return b.subscribe(s, filter, qos, opts)
}

// Unsubscribe removes a subscription (implements Service interface).
func (b *Broker) Unsubscribe(clientID string, filter string) error {
	s := b.Get(clientID)
	if s == nil {
		return ErrSessionNotFound
	}

	return b.unsubscribeInternal(s, filter)
}

// Match returns all subscriptions matching a topic (implements Service interface).
func (b *Broker) Match(topic string) ([]*storage.Subscription, error) {
	return b.router.Match(topic)
}
