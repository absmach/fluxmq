// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/absmach/fluxmq/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A cache is reloaded while watch events and local writes keep changing it, so
// a load must not touch the map after installing it. Run with -race.
func TestCacheReloadDuringWrites(t *testing.T) {
	c := newSingleNodeEtcdCluster(t)
	encode := func(v any) string {
		data, err := json.Marshal(v)
		require.NoError(t, err)
		return string(data)
	}
	will := willDataEntryJSON(t, testOtherNode, "will")

	for _, tc := range []struct {
		name  string
		load  func() error
		entry func(id string) (key, value string)
	}{
		{"wills", c.hybridWill.loadMetadataCache, func(id string) (string, string) {
			return willDataPrefix + id, will
		}},
		{"session owners", c.loadSessionOwnerCache, func(id string) (string, string) {
			return sessionsPrefix + id + "/owner", testOtherNode
		}},
		{"subscriptions", c.loadSubscriptionCache, func(id string) (string, string) {
			return subscriptionsPrefix + id, encode([]storage.Subscription{{ClientID: id, Filter: "a/b"}})
		}},
		{"queue consumers", c.loadQueueConsumerCache, func(id string) (string, string) {
			info := QueueConsumerInfo{QueueName: "q", GroupID: "g", ConsumerID: id, ClientID: id, ProxyNodeID: testOtherNode}
			return queueConsumersPrefix + "q/g/" + id, encode(info)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			writes := make(chan int)
			go func() {
				n := 0
				for ; ctx.Err() == nil; n++ {
					key, value := tc.entry(fmt.Sprintf("client-%d", n))
					if _, err := c.client.Put(ctx, key, value); err != nil {
						break
					}
				}
				writes <- n
			}()
			for range 50 {
				assert.NoError(t, tc.load())
			}
			cancel()
			assert.Positive(t, <-writes)
		})
	}
}
