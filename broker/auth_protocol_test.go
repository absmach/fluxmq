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

// legacyAuthorizer implements only the frozen Authorizer interface.
type legacyAuthorizer struct {
	mu    sync.Mutex
	calls []publishCall
}

func (a *legacyAuthorizer) CanPublish(_ context.Context, clientID, topic string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, publishCall{clientID: clientID, topic: topic})
	return true
}

func (a *legacyAuthorizer) CanSubscribe(context.Context, string, string) bool { return true }

// protocolAuthorizer also implements ProtocolPublishAuthorizer.
type protocolAuthorizer struct {
	legacyAuthorizer
}

func (a *protocolAuthorizer) CanPublishForProtocol(_ context.Context, clientID, topic, protocol string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, publishCall{clientID: clientID, topic: topic, protocol: protocol})
	return true
}

func TestAuthEngineCanPublishForProtocol(t *testing.T) {
	const topic = "m/ws/c/ch"

	t.Run("no authorizer allows", func(t *testing.T) {
		assert.True(t, NewAuthEngine(nil, nil).CanPublishForProtocol(context.Background(), testDeviceID, topic, HookProtocolHTTP))
	})

	t.Run("legacy authorizer sees what CanPublish sends", func(t *testing.T) {
		authz := &legacyAuthorizer{}
		engine := NewAuthEngine(nil, authz)
		engine.SetExternalID(testDeviceID, testExternalID)

		require.True(t, engine.CanPublish(context.Background(), testDeviceID, topic))
		require.True(t, engine.CanPublishForProtocol(context.Background(), testDeviceID, topic, HookProtocolHTTP))

		require.Len(t, authz.calls, 2)
		assert.Equal(t, authz.calls[0], authz.calls[1])
		assert.Equal(t, publishCall{clientID: testExternalID, topic: topic}, authz.calls[1])
	})

	t.Run("capability receives protocol and resolved identity", func(t *testing.T) {
		authz := &protocolAuthorizer{}
		engine := NewAuthEngine(nil, authz)
		engine.SetExternalID(testDeviceID, testExternalID)

		require.True(t, engine.CanPublishForProtocol(context.Background(), testDeviceID, topic, HookProtocolCoAP))

		assert.Equal(t, []publishCall{{clientID: testExternalID, topic: topic, protocol: HookProtocolCoAP}}, authz.calls)
	})
}

// HTTP, CoAP, and MQTT publishes share one engine and one authorizer. Each
// request's protocol travels with that request, so interleaved calls cannot
// pick up another caller's protocol.
func TestAuthEngineCanPublishForProtocolInterleaved(t *testing.T) {
	authz := &protocolAuthorizer{}
	engine := NewAuthEngine(nil, authz)
	callers := map[string]func(ctx context.Context, topic string) bool{
		HookProtocolHTTP: func(ctx context.Context, topic string) bool {
			return engine.CanPublishForProtocol(ctx, testDeviceID, topic, HookProtocolHTTP)
		},
		HookProtocolCoAP: func(ctx context.Context, topic string) bool {
			return engine.CanPublishForProtocol(ctx, testDeviceID, topic, HookProtocolCoAP)
		},
		HookProtocolMQTT: func(ctx context.Context, topic string) bool {
			return engine.CanPublishForProtocol(ctx, testDeviceID, topic, HookProtocolMQTT)
		},
	}

	const perCaller = 200
	var wg sync.WaitGroup
	for protocol, call := range callers {
		wg.Go(func() {
			for range perCaller {
				call(context.Background(), protocol)
			}
		})
	}
	wg.Wait()

	require.Len(t, authz.calls, perCaller*len(callers))
	for _, c := range authz.calls {
		assert.Equal(t, c.topic, c.protocol, "a request reached the authorizer with another caller's protocol")
	}
}
