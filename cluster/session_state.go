// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"bytes"
	"maps"

	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/absmach/fluxmq/storage"
)

// WillToProto converts a Will for another node. The result shares nothing with
// will.
func WillToProto(will *storage.WillMessage) *clusterv1.WillMessage {
	return &clusterv1.WillMessage{
		Topic:      will.Topic,
		Payload:    bytes.Clone(will.Payload),
		Qos:        uint32(will.QoS),
		Retain:     will.Retain,
		Delay:      will.Delay,
		Expiry:     will.Expiry,
		Properties: maps.Clone(will.Properties),
	}
}

// WillFromProto is the inverse of WillToProto. The client ID travels outside
// the message.
func WillFromProto(clientID string, will *clusterv1.WillMessage) *storage.WillMessage {
	return &storage.WillMessage{
		ClientID:   clientID,
		Topic:      will.Topic,
		Payload:    bytes.Clone(will.Payload),
		QoS:        byte(will.Qos),
		Retain:     will.Retain,
		Delay:      will.Delay,
		Expiry:     will.Expiry,
		Properties: maps.Clone(will.Properties),
	}
}

// SubscriptionToProto converts a subscription for another node.
func SubscriptionToProto(sub *storage.Subscription) *clusterv1.Subscription {
	return &clusterv1.Subscription{
		Filter:            sub.Filter,
		Qos:               uint32(sub.QoS),
		NoLocal:           sub.Options.NoLocal,
		RetainAsPublished: sub.Options.RetainAsPublished,
		RetainHandling:    uint32(sub.Options.RetainHandling),
		ConsumerGroup:     sub.Options.ConsumerGroup,
		ShareName:         sub.Options.ShareName,
	}
}

// SubscriptionFromProto is the inverse of SubscriptionToProto. The client ID
// travels outside the message.
func SubscriptionFromProto(clientID string, sub *clusterv1.Subscription) *storage.Subscription {
	return &storage.Subscription{
		ClientID: clientID,
		Filter:   sub.Filter,
		QoS:      byte(sub.Qos),
		Options: storage.SubscribeOptions{
			NoLocal:           sub.NoLocal,
			RetainAsPublished: sub.RetainAsPublished,
			RetainHandling:    byte(sub.RetainHandling),
			ConsumerGroup:     sub.ConsumerGroup,
			ShareName:         sub.ShareName,
		},
	}
}
