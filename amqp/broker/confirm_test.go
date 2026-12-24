// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"

	qtypes "github.com/absmach/fluxmq/queue/types"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Confirms are matched to publishes by their order, so each case is followed by
// a publish that has to get its own.
func TestEveryPublishIsConfirmed(t *testing.T) {
	const streamName, groupID = "events", "readers"
	const queueKey, commitKey = "$queue/" + streamName, "$queue/" + streamName + "/$commit"
	commit := func(group string, offset any) amqp091.Table {
		return amqp091.Table{qtypes.PropCommitGroupID: group, qtypes.PropCommitOffset: offset}
	}
	cases := []struct {
		name    string
		key     string
		headers amqp091.Table
		acked   bool
	}{
		{name: "queue", key: queueKey, acked: true},
		{name: "topic", key: "plant.line", acked: true},
		{name: "misplaced control verb", key: queueKey + "/$ack/more"},
		{name: "commit", key: commitKey, headers: commit(groupID, int64(0)), acked: true},
		{name: "commit without a group", key: commitKey},
		{name: "commit for an unknown group", key: commitKey, headers: commit("nobody", int64(1))},
		{name: "commit of an offset not read yet", key: commitKey, headers: commit(groupID, int64(9))},
		{name: "commit with a negative offset", key: commitKey, headers: commit(groupID, int64(-1))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLiveBroker(t)
			ch := b.channel(t, "client")
			_, err := ch.QueueDeclare(streamName, true, false, false, false, amqp091.Table{queueTypeArg: string(qtypes.QueueTypeStream)})
			require.NoError(t, err)
			require.NoError(t, b.queues.SubscribeWithCursor(context.Background(), streamName, "", "reader", groupID, "", &qtypes.CursorOption{Mode: qtypes.GroupModeStream}))
			require.NoError(t, ch.Confirm(false))

			require.True(t, livePublish(t, ch, "", queueKey, amqp091.Publishing{Body: []byte("first")}))
			assert.Equal(t, tc.acked, livePublish(t, ch, "", tc.key, amqp091.Publishing{Headers: tc.headers, Body: []byte("x")}))
			assert.True(t, livePublish(t, ch, "", queueKey, amqp091.Publishing{Body: []byte("next")}), "the publish after it is confirmed")
		})
	}
}
