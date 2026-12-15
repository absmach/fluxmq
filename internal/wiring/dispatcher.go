// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package wiring

import (
	"context"
	"errors"

	amqpbroker "github.com/absmach/fluxmq/amqp/broker"
	amqp1broker "github.com/absmach/fluxmq/amqp1/broker"
	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/message"
	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/absmach/fluxmq/storage"
)

type mqttClusterHandler interface {
	cluster.MessageHandler
	cluster.ForwardPublishHandler
}

type amqp1ForwardHandler interface {
	DeliverToClusterMessage(ctx context.Context, clientID string, msg *message.Envelope) error
	ForwardPublish(ctx context.Context, msg *message.Envelope) error
}

type amqp091ForwardHandler interface {
	DeliverToClusterMessage(ctx context.Context, clientID string, msg *message.Envelope) error
	ForwardPublish(ctx context.Context, msg *message.Envelope) error
}

// CoAPForwardHandler delivers cluster messages to this node's CoAP observers
// and ends the observations whose ownership this node lost.
type CoAPForwardHandler interface {
	DeliverToClusterMessage(ctx context.Context, clientID string, msg *message.Envelope) error
	ForwardPublish(ctx context.Context, msg *message.Envelope) error
	HandleSessionLeaseLost(ctx context.Context, clientIDs []string)
}

// MessageDispatcher routes cluster-delivered messages to the appropriate protocol broker.
type MessageDispatcher struct {
	mqtt    mqttClusterHandler
	amqp    amqp1ForwardHandler
	amqp091 amqp091ForwardHandler
	coap    CoAPForwardHandler
}

var (
	_ cluster.MessageHandler        = (*MessageDispatcher)(nil)
	_ cluster.ForwardPublishHandler = (*MessageDispatcher)(nil)
)

// NewMessageDispatcher builds a protocol-aware cluster dispatcher.
func NewMessageDispatcher(mqtt mqttClusterHandler, amqp amqp1ForwardHandler, amqp091 amqp091ForwardHandler) *MessageDispatcher {
	return &MessageDispatcher{
		mqtt:    mqtt,
		amqp:    amqp,
		amqp091: amqp091,
	}
}

// SetCoAP routes cluster messages for CoAP observers to h.
func (d *MessageDispatcher) SetCoAP(h CoAPForwardHandler) {
	d.coap = h
}

func (d *MessageDispatcher) DeliverToClient(ctx context.Context, clientID string, msg *message.Envelope) error {
	defer message.Release(msg)
	if amqp1broker.IsAMQPClient(clientID) {
		return d.amqp.DeliverToClusterMessage(ctx, clientID, msg)
	}
	if amqpbroker.IsAMQP091Client(clientID) {
		return d.amqp091.DeliverToClusterMessage(ctx, clientID, msg)
	}
	if corebroker.IsCoAPObserver(clientID) {
		if d.coap == nil {
			return nil
		}
		return d.coap.DeliverToClusterMessage(ctx, clientID, msg)
	}
	return d.mqtt.DeliverToClient(ctx, clientID, msg)
}

func (d *MessageDispatcher) ForwardPublish(ctx context.Context, msg *message.Envelope) error {
	defer message.Release(msg)
	var errs []error
	if err := d.mqtt.ForwardPublish(ctx, msg); err != nil {
		errs = append(errs, err)
	}
	if err := d.amqp.ForwardPublish(ctx, msg); err != nil {
		errs = append(errs, err)
	}
	if err := d.amqp091.ForwardPublish(ctx, msg); err != nil {
		errs = append(errs, err)
	}
	if d.coap != nil {
		if err := d.coap.ForwardPublish(ctx, msg); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (d *MessageDispatcher) GetSessionStateAndClose(ctx context.Context, clientID string, identity *cluster.SessionIdentityGuard) (*clusterv1.SessionState, error) {
	return d.mqtt.GetSessionStateAndClose(ctx, clientID, identity)
}

func (d *MessageDispatcher) HandleSessionLeaseLost(ctx context.Context, clientIDs []string) {
	if d.coap == nil {
		d.mqtt.HandleSessionLeaseLost(ctx, clientIDs)
		return
	}
	var observers, others []string
	for _, id := range clientIDs {
		if corebroker.IsCoAPObserver(id) {
			observers = append(observers, id)
		} else {
			others = append(others, id)
		}
	}
	if len(observers) > 0 {
		d.coap.HandleSessionLeaseLost(ctx, observers)
	}
	if len(others) > 0 {
		d.mqtt.HandleSessionLeaseLost(ctx, others)
	}
}

func (d *MessageDispatcher) GetRetainedMessage(ctx context.Context, topic string) (*message.Envelope, error) {
	return d.mqtt.GetRetainedMessage(ctx, topic)
}

func (d *MessageDispatcher) GetWillMessage(ctx context.Context, clientID string) (*storage.WillMessage, error) {
	return d.mqtt.GetWillMessage(ctx, clientID)
}
