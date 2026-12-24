// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"
	"time"

	corebroker "github.com/absmach/fluxmq/broker"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const operatorUser = "operator"

// operatorAuth resolves every user to an identity of the same name and lets
// only operatorUser publish and subscribe.
type operatorAuth struct{}

func (operatorAuth) Authenticate(_ context.Context, _, username, _ string) (*corebroker.AuthnResult, error) {
	return &corebroker.AuthnResult{Authenticated: true, ID: username}, nil
}

func (operatorAuth) CanPublish(_ context.Context, id, _ string) bool { return id == operatorUser }

func (operatorAuth) CanSubscribe(_ context.Context, id, _ string) bool { return id == operatorUser }

// The identity cache is bounded in size and age. A connection must keep the
// identity it authenticated as after its entry is gone.
func TestConnectionKeepsIdentityAfterCacheDropsIt(t *testing.T) {
	cases := []struct {
		name  string
		cache corebroker.AuthEngineOption
		drop  func(*corebroker.AuthEngine)
	}{
		{
			name:  "entry expired",
			cache: corebroker.WithIdentityCache(10, time.Nanosecond),
			drop:  func(*corebroker.AuthEngine) {},
		},
		{
			name:  "entry evicted by another client",
			cache: corebroker.WithIdentityCache(1, time.Hour),
			drop:  func(e *corebroker.AuthEngine) { e.SetExternalID("another-client", "someone") },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			live := newLiveBroker(t)
			auth := corebroker.NewAuthEngine(operatorAuth{}, operatorAuth{}, tc.cache)
			live.SetAuthEngine(auth)
			ch := live.channel(t, operatorUser)
			require.NoError(t, ch.Confirm(false))
			tc.drop(auth)

			assert.True(t, livePublish(t, ch, "", "plant.line", amqp091.Publishing{Body: []byte("x")}))
			_, err := ch.Consume("plant.line", "consumer", true, false, false, false, nil)
			assert.NoError(t, err)
		})
	}
}
