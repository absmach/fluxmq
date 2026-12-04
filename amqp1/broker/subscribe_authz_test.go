// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"sync"
	"testing"

	"github.com/absmach/fluxmq/amqp1/performatives"
	"github.com/absmach/fluxmq/amqp1/types"
	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/stretchr/testify/assert"
)

// subscribeRecorder allows every subscription and records the names it was
// asked about.
type subscribeRecorder struct {
	mu    sync.Mutex
	asked []string
}

func (r *subscribeRecorder) CanPublish(context.Context, string, string) bool { return true }

func (r *subscribeRecorder) CanSubscribe(_ context.Context, _ string, filter string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.asked = append(r.asked, filter)
	return true
}

// AMQP addresses and queue names are literal: "$share/" means nothing to
// AMQP. The authorizer must be asked about the name the link opens, never an
// MQTT shared filter's inner topic.
func TestSubscribeAuthorizesLiteralAMQPAddress(t *testing.T) {
	const sharedShaped = "$share/g1/m/ws/c/ch"
	cases := []struct {
		name   string
		source *performatives.Source
	}{
		{name: "pub/sub address", source: &performatives.Source{Address: sharedShaped}},
		{name: "queue capability", source: &performatives.Source{Address: sharedShaped, Capabilities: []types.Symbol{performatives.CapQueue}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := New(nil, nil, nil)
			authz := &subscribeRecorder{}
			b.SetAuthEngine(corebroker.NewAuthEngine(nil, authz))
			c := &Connection{broker: b, containerID: "client", ctx: context.Background(), sessions: map[uint16]*Session{}, logger: b.logger}
			s := newSession(c, 0, 0, 16)
			c.sessions[0] = s

			l := newLink(s, &performatives.Attach{Name: "authz-subscriber", Role: true, Source: tc.source})
			l.subscribe()
			t.Cleanup(l.detach)

			assert.Equal(t, []string{sharedShaped}, authz.asked)
		})
	}
}
