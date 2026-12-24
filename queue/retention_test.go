// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"io"
	"log/slog"
	"testing"
	"time"

	memlog "github.com/absmach/fluxmq/queue/storage/memory/log"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Retention may drop only what nobody needs anymore. The queue under test holds
// two records older than an hour followed by three new ones.
func TestRetentionDropsOnlyUnneededRecords(t *testing.T) {
	const (
		oldRecords = 2
		newRecords = 3
		tail       = oldRecords + newRecords
		ageLimit   = time.Hour
	)
	type group struct {
		mode      types.ConsumerGroupMode
		committed uint64
	}
	cases := []struct {
		name      string
		queue     string
		queueType types.QueueType
		ttl       time.Duration
		maxAge    time.Duration
		groups    []group
		reserved  bool
		wantHead  uint64
	}{
		{name: "classic never consumed", queueType: types.QueueTypeClassic, wantHead: 0},
		{name: "classic never consumed, expired records", queueType: types.QueueTypeClassic, ttl: ageLimit, wantHead: oldRecords},
		{
			name: "classic settled by its slowest group", queueType: types.QueueTypeClassic,
			groups:   []group{{types.GroupModeQueue, 4}, {types.GroupModeQueue, 1}},
			wantHead: 1,
		},
		{
			name: "classic settled but retained", queueType: types.QueueTypeClassic, maxAge: ageLimit,
			groups:   []group{{types.GroupModeQueue, tail}},
			wantHead: oldRecords,
		},
		{
			name: "classic retained but not settled", queueType: types.QueueTypeClassic, maxAge: ageLimit,
			groups:   []group{{types.GroupModeQueue, 1}},
			wantHead: 1,
		},
		{name: "stream without readers", queueType: types.QueueTypeStream, wantHead: 0},
		{
			name: "stream with a lagging reader", queueType: types.QueueTypeStream,
			groups:   []group{{types.GroupModeStream, 1}},
			wantHead: 0,
		},
		{
			name: "stream read to the end", queueType: types.QueueTypeStream,
			groups:   []group{{types.GroupModeStream, tail}, {types.GroupModeQueue, tail}},
			wantHead: 0,
		},
		{name: "stream past its maximum age", queueType: types.QueueTypeStream, maxAge: ageLimit, wantHead: oldRecords},
		{
			name: "catch-all without consumers", queue: types.MQTTQueueName, queueType: types.QueueTypeClassic,
			reserved: true, ttl: ageLimit, wantHead: tail,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			logs, groups := memlog.New(), newMockGroupStore()
			m := NewManager(logs, groups, nil, DefaultConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)), nil)

			name := tc.queue
			if name == "" {
				name = testQueueEvents
			}
			cfg := types.DefaultQueueConfig(name, "$queue/"+name+"/#")
			cfg.Type = tc.queueType
			cfg.Reserved = tc.reserved
			cfg.MessageTTL = tc.ttl
			cfg.Retention.RetentionTime = tc.maxAge
			require.NoError(t, logs.CreateQueue(ctx, cfg))
			for i := range tail {
				record := newQueueEnvelope("", "$queue/"+name+"/a", []byte("x"))
				if i < oldRecords {
					record.BrokerMeta.Queue.CreatedAt = time.Now().Add(-2 * ageLimit)
				}
				_, err := logs.Append(ctx, name, record)
				require.NoError(t, err)
			}
			for i, g := range tc.groups {
				state := types.NewConsumerGroupState(name, string(rune('a'+i)), "")
				state.Mode = g.mode
				state.SetCursor(g.committed, g.committed)
				require.NoError(t, groups.CreateConsumerGroup(ctx, state))
			}

			m.processRetention()

			head, err := logs.Head(ctx, name)
			require.NoError(t, err)
			assert.Equal(t, tc.wantHead, head)
		})
	}
}
