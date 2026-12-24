// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"

	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeletingSessionKeepsMessagesOfNestedClientIDs(t *testing.T) {
	store := memory.New()
	b := NewBroker(store, nil)
	defer b.Close()

	keys := func(clientID string) []string {
		return []string{offlineQueueKey(clientID, 0), clientID + inflightPrefix + "0/7"}
	}
	for _, clientID := range []string{"dev", "dev/1"} {
		for _, key := range keys(clientID) {
			msg := message.New("t", []byte(clientID))
			require.NoError(t, store.Messages().Store(key, msg))
			message.Release(msg)
		}
	}

	require.NoError(t, b.deleteDurableSessionState(context.Background(), "dev"))

	for _, key := range keys("dev") {
		_, err := store.Messages().Get(key)
		assert.Error(t, err, key)
	}
	for _, key := range keys("dev/1") {
		msg, err := store.Messages().Get(key)
		require.NoError(t, err, key)
		message.Release(msg)
	}
}
