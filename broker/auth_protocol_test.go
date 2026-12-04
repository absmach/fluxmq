// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// publishCall is one publish authorization as the authorizer saw it.
type publishCall struct {
	clientID string
	topic    string
	protocol string
}

// ingressRecorder implements only the frozen Authorizer interface and records
// the ingress protocol, if any, each publish carried.
type ingressRecorder struct {
	mu    sync.Mutex
	calls []publishCall
}

func (a *ingressRecorder) CanPublish(ctx context.Context, clientID, topic string) bool {
	protocol, _ := IngressProtocol(ctx)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, publishCall{clientID: clientID, topic: topic, protocol: protocol})
	return true
}

func (a *ingressRecorder) CanSubscribe(context.Context, string, string) bool { return true }

func TestIngressProtocolContext(t *testing.T) {
	_, ok := IngressProtocol(context.Background())
	assert.False(t, ok, "a plain context carries no ingress protocol")

	protocol, ok := IngressProtocol(WithIngressProtocol(context.Background(), HookProtocolCoAP))
	assert.True(t, ok)
	assert.Equal(t, HookProtocolCoAP, protocol)
}

// A bridge's protocol rides on the context through the ordinary CanPublish,
// so an existing authorizer gets the same identity and topic as before.
func TestAuthEngineCanPublishCarriesIngressProtocol(t *testing.T) {
	const topic = "m/ws/c/ch"
	authz := &ingressRecorder{}
	engine := NewAuthEngine(nil, authz)
	engine.SetExternalID(testDeviceID, testExternalID)

	require.True(t, engine.CanPublish(context.Background(), testDeviceID, topic))
	require.True(t, engine.CanPublish(WithIngressProtocol(context.Background(), HookProtocolHTTP), testDeviceID, topic))

	assert.Equal(t, []publishCall{
		{clientID: testExternalID, topic: topic},
		{clientID: testExternalID, topic: topic, protocol: HookProtocolHTTP},
	}, authz.calls)
}

// HTTP, CoAP, and MQTT publishes share one engine and one authorizer. Each
// request's protocol travels on its own context, so interleaved calls cannot
// pick up another caller's protocol.
func TestAuthEngineIngressProtocolInterleaved(t *testing.T) {
	authz := &ingressRecorder{}
	engine := NewAuthEngine(nil, authz)
	protocols := []string{HookProtocolHTTP, HookProtocolCoAP, HookProtocolMQTT}

	const perCaller = 200
	var wg sync.WaitGroup
	for _, protocol := range protocols {
		wg.Go(func() {
			ctx := WithIngressProtocol(context.Background(), protocol)
			for range perCaller {
				engine.CanPublish(ctx, testDeviceID, protocol)
			}
		})
	}
	wg.Wait()

	require.Len(t, authz.calls, perCaller*len(protocols))
	for _, c := range authz.calls {
		assert.Equal(t, c.topic, c.protocol, "a request reached the authorizer with another caller's protocol")
	}
}
