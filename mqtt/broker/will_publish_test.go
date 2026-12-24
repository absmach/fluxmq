// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"

	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// willQueueManager records what reaches the queues, addressed or captured.
type willQueueManager struct {
	recordingTopicQueueManager
	published []*message.Envelope
}

func (m *willQueueManager) Publish(_ context.Context, msg *message.Envelope) error {
	m.published = append(m.published, msg.Clone())
	return nil
}

func TestWillIsPublishedLikeAnyMessage(t *testing.T) {
	for name, publish := range map[string]func(*testing.T, *Broker, *storage.WillMessage){
		"at disconnect": func(t *testing.T, b *Broker, will *storage.WillMessage) {
			require.NoError(t, b.publishWillMessage(context.Background(), will))
		},
		"after its delay": func(t *testing.T, b *Broker, will *storage.WillMessage) {
			require.NoError(t, b.stores.wills.Set(context.Background(), will.ClientID, will))
			b.triggerWills()
		},
	} {
		t.Run(name, func(t *testing.T) {
			qm := &willQueueManager{}
			b := NewBroker(memory.New(), nil)
			defer b.Close()
			require.NoError(t, b.SetQueueManager(qm))
			will := func(topic string, retain bool) *storage.WillMessage {
				return &storage.WillMessage{
					ClientID:   willClientID,
					Topic:      topic,
					Payload:    []byte(willPayloadOffline),
					QoS:        1,
					Retain:     retain,
					Properties: setOriginProperties(map[string]string{"site": "north"}, "ext-1"),
				}
			}

			publish(t, b, will(willTopicOwn, true))
			retained, err := b.GetRetainedMatching(willTopicOwn)
			require.NoError(t, err)
			require.Len(t, retained, 1, "a retained Will is stored")
			assert.Equal(t, willPayloadOffline, string(retained[0].PayloadBytes()))
			require.Len(t, qm.captures, 1, "queues bound to the topic capture the Will")

			publish(t, b, will("$queue/alerts", false))
			require.Len(t, qm.published, 1, "a Will may address a queue")
			got := qm.published[0]
			assert.Equal(t, message.SourceMetadata{ClientID: willClientID, ExternalID: "ext-1", Protocol: message.ProtocolMQTT}, got.BrokerMeta.Source)
			assert.Equal(t, map[string]string{"site": "north"}, got.PublisherMeta.Properties.Map())
		})
	}
}
