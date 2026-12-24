// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"cmp"
	"context"
	"log/slog"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/topics"
)

// admitWill applies to a Will the checks a PUBLISH from the same client would
// face: topic, maximum QoS, payload limit, publish hooks and authorization. A
// Will is published after its client is gone, when nothing can be reported back,
// so a client that may not publish it is refused at CONNECT.
//
// Hooks may rewrite the Will in place, except for its QoS, the same as for a
// PUBLISH.
func (b *Broker) admitWill(ctx context.Context, will *storage.WillMessage, externalID string) error {
	err := b.checkWill(ctx, will, externalID)
	if err != nil {
		b.telemetry.logger.Warn("mqtt_will_refused",
			slog.String("client_id", will.ClientID),
			slog.String("topic", will.Topic),
			slog.String("reason", err.Error()))
	}
	return err
}

func (b *Broker) checkWill(ctx context.Context, will *storage.WillMessage, externalID string) error {
	if err := b.validateWill(will); err != nil {
		return err
	}
	req, ok := b.ApplyPublishHooks(ctx, corebroker.BlockingHookRequest{
		ClientID:   will.ClientID,
		ExternalID: externalID,
		Protocol:   corebroker.HookProtocolMQTT,
		Topic:      will.Topic,
		Payload:    will.Payload,
		QoS:        will.QoS,
		Retain:     will.Retain,
	})
	if !ok {
		b.telemetry.stats.IncrementAuthzErrors()
		return ErrNotAuthorized
	}
	if req.QoS != will.QoS {
		b.telemetry.stats.IncrementProtocolErrors()
		return ErrProtocolViolation
	}
	will.Topic, will.Payload, will.Retain = req.Topic, req.Payload, req.Retain
	will.Properties = setOriginProperties(req.Properties, req.ExternalID)
	if err := b.validateWill(will); err != nil {
		return err
	}
	if !b.CanPublishIdentity(ctx, cmp.Or(externalID, will.ClientID), will.Topic) {
		b.telemetry.stats.IncrementAuthzErrors()
		return ErrNotAuthorized
	}
	return nil
}

func (b *Broker) validateWill(will *storage.WillMessage) error {
	var err error
	switch maxSize := b.MaxMessageSize(); {
	case topics.ValidateTopicName(will.Topic) != nil:
		err = ErrTopicInvalid
	case will.QoS > b.MaxQoS():
		err = ErrQoSNotSupported
	case maxSize > 0 && len(will.Payload) > maxSize:
		err = ErrPacketTooLarge
	default:
		return nil
	}
	b.telemetry.stats.IncrementProtocolErrors()
	return err
}
