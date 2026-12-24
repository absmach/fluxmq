// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/config"
	core "github.com/absmach/fluxmq/mqtt"
	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	willClientID    = "device-1"
	willTopicOwn    = "devices/device-1/status"
	willTopicOther  = "devices/other/status"
	willPayloadSize = 16
)

// ownTopicAuth lets a client publish only below devices/<its identity>/.
type ownTopicAuth struct{}

func (ownTopicAuth) Authenticate(_ context.Context, clientID, _, _ string) (*corebroker.AuthnResult, error) {
	return &corebroker.AuthnResult{Authenticated: true, ID: clientID}, nil
}

func (ownTopicAuth) CanPublish(_ context.Context, id, topic string) bool {
	return strings.HasPrefix(topic, "devices/"+id+"/")
}

func (ownTopicAuth) CanSubscribe(context.Context, string, string) bool { return true }

type hookFunc func(corebroker.BlockingHookRequest) corebroker.BlockingHookResult

func (f hookFunc) HandleHook(_ context.Context, req corebroker.BlockingHookRequest) (corebroker.BlockingHookResult, error) {
	return f(req), nil
}

func TestConnectAppliesPublishRulesToWill(t *testing.T) {
	type will struct {
		topic   string
		payload string
		qos     byte
	}
	rewriteTo := func(topic string) hookFunc {
		return func(corebroker.BlockingHookRequest) corebroker.BlockingHookResult {
			return corebroker.BlockingHookResult{Allowed: true, Topic: topic}
		}
	}
	allowed := will{topic: willTopicOwn, payload: willPayloadOffline, qos: 1}
	cases := []struct {
		name      string
		will      will
		hook      hookFunc
		v3Code    byte
		v5Code    byte
		wantTopic string
	}{
		{name: "permitted", will: allowed, wantTopic: willTopicOwn},
		{
			name:   "topic not authorized",
			will:   will{topic: willTopicOther, payload: willPayloadOffline, qos: 1},
			v3Code: v3.ConnAckNotAuthorized, v5Code: v5.ConnAckNotAuthorized,
		},
		{
			name:   "topic invalid",
			will:   will{topic: "devices/#", payload: willPayloadOffline, qos: 1},
			v3Code: v3.ConnAckIdentifierRejected, v5Code: v5.ConnAckTopicNameInvalid,
		},
		{
			name:   "QoS above the maximum",
			will:   will{topic: willTopicOwn, payload: willPayloadOffline, qos: 2},
			v3Code: v3.ConnAckIdentifierRejected, v5Code: v5.ConnAckQoSNotSupported,
		},
		{
			name:   "payload above the maximum",
			will:   will{topic: willTopicOwn, payload: strings.Repeat("x", willPayloadSize+1), qos: 1},
			v3Code: v3.ConnAckIdentifierRejected, v5Code: v5.ConnAckPacketTooLarge,
		},
		{
			name:      "hook moves the topic",
			will:      will{topic: "status", payload: willPayloadOffline, qos: 1},
			hook:      rewriteTo(willTopicOwn),
			wantTopic: willTopicOwn,
		},
		{
			name:   "hook moves the topic out of reach",
			will:   allowed,
			hook:   rewriteTo(willTopicOther),
			v3Code: v3.ConnAckNotAuthorized, v5Code: v5.ConnAckNotAuthorized,
		},
		{
			name: "hook denies",
			will: allowed,
			hook: func(corebroker.BlockingHookRequest) corebroker.BlockingHookResult {
				return corebroker.BlockingHookResult{}
			},
			v3Code: v3.ConnAckNotAuthorized, v5Code: v5.ConnAckNotAuthorized,
		},
	}

	type connectFunc func(context.Context, core.Connection, packets.ControlPacket) error
	connects := []struct {
		name    string
		connect func(*Broker) connectFunc
		packet  func(will) packets.ControlPacket
		code    func(packets.ControlPacket) byte
	}{
		{
			name:    "v3",
			connect: func(b *Broker) connectFunc { return newV3Handler(b).HandleConnect },
			packet: func(w will) packets.ControlPacket {
				connect := v3Connect(willClientID)
				connect.WillFlag = true
				connect.WillTopic = w.topic
				connect.WillMessage = []byte(w.payload)
				connect.WillQoS = w.qos
				return connect
			},
			code: func(p packets.ControlPacket) byte { return p.(*v3.ConnAck).ReturnCode },
		},
		{
			name:    "v5",
			connect: func(b *Broker) connectFunc { return newV5Handler(b).HandleConnect },
			packet: func(w will) packets.ControlPacket {
				connect := v5Connect(willClientID, w.topic, []byte(w.payload))
				connect.WillQoS = w.qos
				return connect
			},
			code: func(p packets.ControlPacket) byte { return p.(*v5.ConnAck).ReasonCode },
		},
	}

	for _, version := range connects {
		for _, tc := range cases {
			t.Run(version.name+"/"+tc.name, func(t *testing.T) {
				cfg := config.Default()
				cfg.Broker.MaxMessageSize = willPayloadSize
				b := NewBroker(memory.New(), nil, WithBrokerConfig(cfg.Broker))
				t.Cleanup(func() { b.Close() })
				b.SetMaxQoS(1)
				b.SetAuthEngine(corebroker.NewAuthEngine(ownTopicAuth{}, ownTopicAuth{}))
				if tc.hook != nil {
					b.SetBlockingHooks(corebroker.NewBlockingHookEngine(tc.hook, corebroker.HookFailDeny, nil, nil,
						map[string]bool{corebroker.HookAuthOnPublish: true}))
				}

				conn := newSyncConn()
				done := make(chan error, 1)
				go func() { done <- version.connect(b)(t.Context(), conn, version.packet(tc.will)) }()

				if tc.wantTopic == "" {
					select {
					case err := <-done:
						require.Error(t, err)
					case <-time.After(5 * time.Second):
						conn.Close()
						t.Fatal("CONNECT was accepted")
					}
					written := conn.writtenPackets()
					require.Len(t, written, 1)
					want := tc.v3Code
					if version.name == "v5" {
						want = tc.v5Code
					}
					assert.Equal(t, want, version.code(written[0]))
					assert.Nil(t, b.Get(willClientID), "no session for a refused client")
					return
				}
				require.Eventually(t, func() bool { return len(conn.writtenPackets()) > 0 }, 5*time.Second, 5*time.Millisecond)
				assert.Zero(t, version.code(conn.writtenPackets()[0]))
				will := b.Get(willClientID).Will
				require.NotNil(t, will)
				assert.Equal(t, tc.wantTopic, will.Topic)
				conn.Close()
				require.ErrorIs(t, <-done, io.EOF)
			})
		}
	}
}
