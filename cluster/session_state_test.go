// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"reflect"
	"testing"

	"github.com/absmach/fluxmq/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requireEveryFieldSet guards the round trips below: a field added to one of
// the structs fails here until it is part of the test, and so of the transfer.
func requireEveryFieldSet(t *testing.T, value any) {
	t.Helper()
	v := reflect.ValueOf(value)
	for i := range v.NumField() {
		require.False(t, v.Field(i).IsZero(), "%s.%s is not covered", v.Type(), v.Type().Field(i).Name)
	}
}

func TestSubscriptionSurvivesTransfer(t *testing.T) {
	sub := &storage.Subscription{
		ClientID: "client",
		Filter:   "$share/group/a/#",
		QoS:      2,
		Options: storage.SubscribeOptions{
			NoLocal:           true,
			RetainAsPublished: true,
			RetainHandling:    2,
			ConsumerGroup:     testShareName,
			ShareName:         "group",
		},
	}
	// Not *sub itself: nothing fills in its SubscriptionID.
	requireEveryFieldSet(t, sub.Options)
	assert.Equal(t, sub, SubscriptionFromProto(sub.ClientID, SubscriptionToProto(sub)))
}

func TestWillSurvivesTransfer(t *testing.T) {
	will := &storage.WillMessage{
		ClientID:   "client",
		Topic:      "status",
		Payload:    []byte("gone"),
		Properties: map[string]string{"external_id": "device-1"},
		Delay:      5,
		Expiry:     60,
		QoS:        1,
		Retain:     true,
	}
	requireEveryFieldSet(t, *will)
	assert.Equal(t, will, WillFromProto(will.ClientID, WillToProto(will)))
}
