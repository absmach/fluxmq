// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package v5

import (
	"bytes"
	"testing"

	"github.com/absmach/fluxmq/mqtt/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnsubscribeUserPropertiesRoundTrip(t *testing.T) {
	sent := &Unsubscribe{
		FixedHeader: packets.FixedHeader{PacketType: UnsubscribeType, QoS: 1},
		ID:          7,
		Properties:  &UnsubscribeProperties{User: []User{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}}},
		Topics:      []string{"x/#", "y"},
	}

	received, _, _, err := ReadPacketLimit(bytes.NewReader(sent.Encode()), 0)

	require.NoError(t, err)
	got, ok := received.(*Unsubscribe)
	require.True(t, ok)
	assert.Equal(t, sent.Properties, got.Properties)
	assert.Equal(t, sent.Topics, got.Topics)
}
