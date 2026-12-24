// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"context"
	"fmt"
	"testing"

	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/queue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Messages that arrive one at a time are shared by the consumers of a group.
func TestConsumersOfAGroupShareSlowMessages(t *testing.T) {
	const messagesPerConsumer = 400
	for _, count := range []int{2, 3, 5} {
		t.Run(fmt.Sprintf("consumers=%d", count), func(t *testing.T) {
			received := make(map[string]int)
			engine, store, groups := newTestEngine(t, DeliveryTargetFunc(func(_ context.Context, clientID string, msg *message.Envelope) error {
				received[clientID]++
				message.Release(msg)
				return nil
			}), nil)
			require.NoError(t, store.CreateQueue(t.Context(), types.DefaultQueueConfig(testQueueJobs, "$queue/jobs/#")))
			group := types.NewConsumerGroupState(testQueueJobs, testGroupWorkers, "")
			for i := range count {
				id := fmt.Sprintf("c%d", i)
				group.SetConsumer(id, &types.ConsumerInfo{ID: id, ClientID: id})
			}
			require.NoError(t, groups.CreateConsumerGroup(t.Context(), group))

			for i := range count * messagesPerConsumer {
				_, err := store.Append(t.Context(), testQueueJobs, newQueueEnvelope(fmt.Sprint(i), "$queue/jobs", []byte("job")))
				require.NoError(t, err)
				require.True(t, engine.DeliverQueue(t.Context(), testQueueJobs))
			}

			require.Len(t, received, count)
			for id, n := range received {
				// More than six standard deviations either way.
				assert.InDelta(t, messagesPerConsumer, n, 130, "messages of %s", id)
			}
		})
	}
}
