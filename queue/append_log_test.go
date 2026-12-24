// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/absmach/fluxmq/message"
	memlog "github.com/absmach/fluxmq/queue/storage/memory/log"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// refusingStore refuses every append.
type refusingStore struct{ *memlog.Store }

func (refusingStore) Append(context.Context, string, *message.Envelope) (uint64, error) {
	return 0, errors.New("refused")
}

// The record of a failed append is released before the failure is logged. The
// log used to read the topic from the released record.
func TestFailedPublishLogsItsTopic(t *testing.T) {
	const topic = "$queue/refused/orders"
	store := refusingStore{memlog.New()}
	require.NoError(t, store.CreateQueue(t.Context(), types.DefaultQueueConfig("refused", "$queue/refused/#")))
	var logged bytes.Buffer
	m := NewManager(store, newMockGroupStore(), nil, DefaultConfig(), slog.New(slog.NewTextHandler(&logged, nil)), nil)

	require.Error(t, m.Publish(t.Context(), newQueueEnvelope("m", topic, []byte("m"))))

	assert.Contains(t, logged.String(), "topic="+topic)
}
