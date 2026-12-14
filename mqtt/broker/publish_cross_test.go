// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/storage"
)

func TestPublishCrossDeliverToAMQP091(t *testing.T) {
	b := NewBroker(nil, nil)
	defer b.Close()

	amqpClientID := corebroker.PrefixedAMQP091ClientID("conn-1")
	if err := b.router.Subscribe(amqpClientID, "telemetry/#", 1, storage.SubscribeOptions{}); err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}

	calls := 0
	var gotClientID string
	var gotTopic string
	var gotQoS byte
	var gotProps map[string]string
	b.SetCrossDeliver(func(ctx context.Context, clientID string, topic string, payload []byte, qos byte, props map[string]string) {
		calls++
		gotClientID = clientID
		gotTopic = topic
		gotQoS = qos
		gotProps = props
	})

	msg := message.NewDelivery(testTelemetryRoom, []byte("hello"), 1, false)
	msg.BrokerMeta.Source.ClientID = "mqtt-pub-1"
	msg.PublisherMeta.Properties = message.NewPropertyMap(map[string]string{"source": testSource})

	if err := b.Publish(context.Background(), msg); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	if calls != 1 {
		t.Fatalf("expected 1 cross-deliver call, got %d", calls)
	}
	if gotClientID != amqpClientID {
		t.Fatalf("expected clientID %q, got %q", amqpClientID, gotClientID)
	}
	if gotTopic != testTelemetryRoom {
		t.Fatalf("expected topic telemetry/room1, got %q", gotTopic)
	}
	if gotQoS != 1 {
		t.Fatalf("expected QoS 1, got %d", gotQoS)
	}
	if gotProps["source"] != testSource {
		t.Fatalf("expected source property preserved, got %q", gotProps["source"])
	}
	if gotProps[message.PropertyClientID] != "mqtt-pub-1" {
		t.Fatalf("expected client_id property %q, got %q", "mqtt-pub-1", gotProps[message.PropertyClientID])
	}
}

func TestForwardPublishDoesNotCrossDeliverToAMQP091(t *testing.T) {
	b := NewBroker(nil, nil)
	defer b.Close()

	amqpClientID := corebroker.PrefixedAMQP091ClientID("conn-1")
	if err := b.router.Subscribe(amqpClientID, "telemetry/#", 1, storage.SubscribeOptions{}); err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}

	calls := 0
	b.SetCrossDeliver(func(ctx context.Context, clientID string, topic string, payload []byte, qos byte, props map[string]string) {
		calls++
	})

	msg := message.NewDelivery(testTelemetryRoom, []byte("hello"), 1, false)
	msg.PublisherMeta.Properties = message.NewPropertyMap(map[string]string{"source": testSource})
	if err := b.ForwardPublish(context.Background(), msg); err != nil {
		t.Fatalf("ForwardPublish failed: %v", err)
	}

	if calls != 0 {
		t.Fatalf("expected 0 cross-deliver calls on ForwardPublish, got %d", calls)
	}
}

// Only CoAP observations are cross-delivered. An MQTT client whose ID starts
// with "coap:" stays an MQTT subscriber.
func TestPublishCrossDeliversOnlyToCoAPObservers(t *testing.T) {
	cases := []struct {
		name      string
		clientID  string
		wantCalls int
	}{
		{name: "coap_observer", clientID: corebroker.CoAPObserverPrefix + "127.0.0.1:5683/01/1", wantCalls: 1},
		{name: "mqtt_client_named_coap", clientID: "coap:sensor-01", wantCalls: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBroker(nil, nil)
			t.Cleanup(func() { b.Close() })
			if err := b.router.Subscribe(tc.clientID, "telemetry/#", 0, storage.SubscribeOptions{}); err != nil {
				t.Fatalf("subscribe failed: %v", err)
			}
			calls := 0
			b.SetCrossDeliver(func(context.Context, string, string, []byte, byte, map[string]string) { calls++ })

			if err := b.Publish(context.Background(), message.NewDelivery(testTelemetryRoom, []byte("x"), 0, false)); err != nil {
				t.Fatalf("Publish failed: %v", err)
			}
			if calls != tc.wantCalls {
				t.Fatalf("expected %d cross-deliver calls, got %d", tc.wantCalls, calls)
			}
		})
	}
}
