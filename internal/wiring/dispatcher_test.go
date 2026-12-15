// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package wiring

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/message"
	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/absmach/fluxmq/storage"
)

const pubProp = "mqtt-pub-1"

type fakeMQTTClusterHandler struct {
	deliverCalls []string
	forwardMsgs  []*message.Envelope
	forwardErr   error
	leaseLost    []string
}

func (f *fakeMQTTClusterHandler) DeliverToClient(ctx context.Context, clientID string, msg *message.Envelope) error {
	f.deliverCalls = append(f.deliverCalls, clientID)
	return nil
}

func (f *fakeMQTTClusterHandler) ForwardPublish(ctx context.Context, msg *message.Envelope) error {
	f.forwardMsgs = append(f.forwardMsgs, msg.Clone())
	return f.forwardErr
}

func (f *fakeMQTTClusterHandler) GetSessionStateAndClose(ctx context.Context, clientID string, identity *cluster.SessionIdentityGuard) (*clusterv1.SessionState, error) {
	return nil, nil
}

func (f *fakeMQTTClusterHandler) HandleSessionLeaseLost(_ context.Context, clientIDs []string) {
	f.leaseLost = append(f.leaseLost, clientIDs...)
}

func (f *fakeMQTTClusterHandler) GetRetainedMessage(ctx context.Context, topic string) (*message.Envelope, error) {
	return nil, nil
}

func (f *fakeMQTTClusterHandler) GetWillMessage(ctx context.Context, clientID string) (*storage.WillMessage, error) {
	return nil, nil
}

type fakeAMQPForwardHandler struct {
	deliverCalls []string
	forwardMsgs  []*message.Envelope
	forwardErr   error
}

func (f *fakeAMQPForwardHandler) DeliverToClusterMessage(ctx context.Context, clientID string, msg *message.Envelope) error {
	f.deliverCalls = append(f.deliverCalls, clientID)
	return nil
}

func (f *fakeAMQPForwardHandler) ForwardPublish(ctx context.Context, msg *message.Envelope) error {
	f.forwardMsgs = append(f.forwardMsgs, msg.Clone())
	return f.forwardErr
}

type fakeCoAPHandler struct {
	fakeAMQPForwardHandler
	leaseLost []string
}

func (f *fakeCoAPHandler) HandleSessionLeaseLost(_ context.Context, clientIDs []string) {
	f.leaseLost = append(f.leaseLost, clientIDs...)
}

func TestMessageDispatcherDeliverToClientRoutesByProtocol(t *testing.T) {
	mqtt := &fakeMQTTClusterHandler{}
	amqp1 := &fakeAMQPForwardHandler{}
	amqp091 := &fakeAMQPForwardHandler{}
	d := NewMessageDispatcher(mqtt, amqp1, amqp091)

	if err := d.DeliverToClient(context.Background(), "amqp:container-1", message.New(testTopicForward, []byte("x"))); err != nil {
		t.Fatalf("amqp1 delivery failed: %v", err)
	}
	if err := d.DeliverToClient(context.Background(), "amqp091:conn-1", message.New(testTopicForward, []byte("x"))); err != nil {
		t.Fatalf("amqp091 delivery failed: %v", err)
	}
	if err := d.DeliverToClient(context.Background(), "mqtt-client-1", message.New(testTopicForward, []byte("x"))); err != nil {
		t.Fatalf("mqtt delivery failed: %v", err)
	}

	if len(amqp1.deliverCalls) != 1 || amqp1.deliverCalls[0] != "amqp:container-1" {
		t.Fatalf("expected amqp1 route, got calls=%v", amqp1.deliverCalls)
	}
	if len(amqp091.deliverCalls) != 1 || amqp091.deliverCalls[0] != "amqp091:conn-1" {
		t.Fatalf("expected amqp091 route, got calls=%v", amqp091.deliverCalls)
	}
	if len(mqtt.deliverCalls) != 1 || mqtt.deliverCalls[0] != "mqtt-client-1" {
		t.Fatalf("expected mqtt route, got calls=%v", mqtt.deliverCalls)
	}
}

func TestMessageDispatcherForwardPublishJoinsErrors(t *testing.T) {
	errMQTT := errors.New("mqtt forward failed")
	errAMQP1 := errors.New("amqp1 forward failed")

	d := NewMessageDispatcher(
		&fakeMQTTClusterHandler{forwardErr: errMQTT},
		&fakeAMQPForwardHandler{forwardErr: errAMQP1},
		&fakeAMQPForwardHandler{},
	)

	err := d.ForwardPublish(context.Background(), message.New(testTopicForward, nil))
	if err == nil {
		t.Fatal("expected joined error, got nil")
	}
	if !errors.Is(err, errMQTT) {
		t.Fatalf("expected mqtt error in chain, got %v", err)
	}
	if !errors.Is(err, errAMQP1) {
		t.Fatalf("expected amqp1 error in chain, got %v", err)
	}
}

func TestMessageDispatcherForwardPublishPreservesProperties(t *testing.T) {
	mqtt := &fakeMQTTClusterHandler{}
	amqp1 := &fakeAMQPForwardHandler{}
	amqp091 := &fakeAMQPForwardHandler{}
	d := NewMessageDispatcher(mqtt, amqp1, amqp091)

	msg := message.New(testTopicForward, nil)
	msg.BrokerMeta.Source.ClientID = pubProp
	if err := d.ForwardPublish(context.Background(), msg); err != nil {
		t.Fatalf("ForwardPublish failed: %v", err)
	}
	if len(mqtt.forwardMsgs) != 1 || mqtt.forwardMsgs[0].BrokerMeta.Source.ClientID != pubProp {
		t.Fatalf("expected mqtt forward to preserve client_id property, got %+v", mqtt.forwardMsgs)
	}
	if len(amqp1.forwardMsgs) != 1 || amqp1.forwardMsgs[0].BrokerMeta.Source.ClientID != pubProp {
		t.Fatalf("expected amqp1 forward to preserve client_id property, got %+v", amqp1.forwardMsgs)
	}
	if len(amqp091.forwardMsgs) != 1 || amqp091.forwardMsgs[0].BrokerMeta.Source.ClientID != pubProp {
		t.Fatalf("expected amqp091 forward to preserve client_id property, got %+v", amqp091.forwardMsgs)
	}
}

// Messages for CoAP observers go to the CoAP handler, never to an MQTT
// session of the same name, and every forwarded publish reaches it.
func TestMessageDispatcherRoutesCoAPObservers(t *testing.T) {
	mqtt := &fakeMQTTClusterHandler{}
	coap := &fakeCoAPHandler{}
	d := NewMessageDispatcher(mqtt, &fakeAMQPForwardHandler{}, &fakeAMQPForwardHandler{})

	// Without a CoAP handler the message is dropped, not handed to MQTT.
	if err := d.DeliverToClient(context.Background(), "coap:observe/127.0.0.1:5683/01/1", message.New(testTopicForward, []byte("x"))); err != nil {
		t.Fatalf("coap delivery failed: %v", err)
	}
	if len(mqtt.deliverCalls) != 0 {
		t.Fatalf("coap message routed to mqtt: %v", mqtt.deliverCalls)
	}

	d.SetCoAP(coap)
	if err := d.DeliverToClient(context.Background(), "coap:observe/127.0.0.1:5683/01/1", message.New(testTopicForward, []byte("x"))); err != nil {
		t.Fatalf("coap delivery failed: %v", err)
	}
	if len(coap.deliverCalls) != 1 || len(mqtt.deliverCalls) != 0 {
		t.Fatalf("expected coap route, got coap=%v mqtt=%v", coap.deliverCalls, mqtt.deliverCalls)
	}

	if err := d.ForwardPublish(context.Background(), message.New(testTopicForward, []byte("x"))); err != nil {
		t.Fatalf("forward failed: %v", err)
	}
	if len(coap.forwardMsgs) != 1 {
		t.Fatalf("expected coap forward, got %d", len(coap.forwardMsgs))
	}
}

// Only CoAP observations take the CoAP route. An MQTT client may use any
// other ID that starts with "coap:".
func TestMessageDispatcherKeepsCoAPNamedMQTTClients(t *testing.T) {
	mqtt := &fakeMQTTClusterHandler{}
	coap := &fakeCoAPHandler{}
	d := NewMessageDispatcher(mqtt, &fakeAMQPForwardHandler{}, &fakeAMQPForwardHandler{})
	d.SetCoAP(coap)

	if err := d.DeliverToClient(context.Background(), "coap:sensor-01", message.New(testTopicForward, []byte("x"))); err != nil {
		t.Fatalf("delivery failed: %v", err)
	}
	if len(mqtt.deliverCalls) != 1 || len(coap.deliverCalls) != 0 {
		t.Fatalf("expected mqtt route, got coap=%v mqtt=%v", coap.deliverCalls, mqtt.deliverCalls)
	}
}

// A lost lease ends the CoAP observations among the lost sessions and fences
// the MQTT sessions; each handler sees only its own.
func TestMessageDispatcherSplitsLostSessionsByProtocol(t *testing.T) {
	mqtt := &fakeMQTTClusterHandler{}
	coap := &fakeCoAPHandler{}
	d := NewMessageDispatcher(mqtt, &fakeAMQPForwardHandler{}, &fakeAMQPForwardHandler{})
	d.SetCoAP(coap)

	observer := "coap:observe/127.0.0.1:5683/01/1"
	d.HandleSessionLeaseLost(context.Background(), []string{"mqtt-1", observer, "coap:sensor-01"})

	if !slices.Equal(coap.leaseLost, []string{observer}) {
		t.Fatalf("coap lost %v, want [%s]", coap.leaseLost, observer)
	}
	if !slices.Equal(mqtt.leaseLost, []string{"mqtt-1", "coap:sensor-01"}) {
		t.Fatalf("mqtt lost %v", mqtt.leaseLost)
	}
}
