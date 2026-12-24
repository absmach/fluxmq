// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/absmach/fluxmq/amqp/codec"
	corebroker "github.com/absmach/fluxmq/broker"
	qstorage "github.com/absmach/fluxmq/queue/storage"
	qtypes "github.com/absmach/fluxmq/queue/types"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ownQueue      = "own"
	foreignQueue  = "foreign"
	ownExchange   = "ex"
	queueTypeArg  = "x-queue-type"
	messageTTLArg = "x-message-ttl"
)

// publishACL authenticates everyone, permits every subscription, and permits
// publishing to the listed topics only.
type publishACL map[string]bool

func (publishACL) Authenticate(_ context.Context, _, username, _ string) (*corebroker.AuthnResult, error) {
	return &corebroker.AuthnResult{Authenticated: true, ID: username}, nil
}

func (acl publishACL) CanPublish(_ context.Context, _, topic string) bool { return acl[topic] }

func (publishACL) CanSubscribe(context.Context, string, string) bool { return true }

type publishHook func(topic string) (string, bool)

func (h publishHook) HandleHook(_ context.Context, req corebroker.BlockingHookRequest) (corebroker.BlockingHookResult, error) {
	topic, allowed := h(req.Topic)
	return corebroker.BlockingHookResult{Topic: topic, Allowed: allowed}, nil
}

func requireAccessRefused(t *testing.T, err error) {
	t.Helper()
	var amqpErr *amqp091.Error
	require.True(t, errors.As(err, &amqpErr), "error = %v", err)
	assert.Equal(t, codec.AccessRefused, amqpErr.Code)
}

func TestBindRequiresPublishPermissionOnQueue(t *testing.T) {
	cases := []struct {
		name    string
		acl     publishACL
		hook    publishHook
		allowed bool
	}{
		{name: "permitted by name", acl: publishACL{foreignQueue: true}, allowed: true},
		{name: "permitted by queue topic", acl: publishACL{"$queue/" + foreignQueue: true}, allowed: true},
		{name: "not permitted", acl: publishACL{ownExchange + "/key": true}},
		{
			name: "hook denies",
			acl:  publishACL{foreignQueue: true},
			hook: func(topic string) (string, bool) { return topic, false },
		},
		{
			name: "hook redirects",
			acl:  publishACL{"tenant/" + foreignQueue: true},
			hook: func(topic string) (string, bool) { return "tenant/" + topic, true },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			live := newLiveBroker(t)
			live.SetAuthEngine(corebroker.NewAuthEngine(tc.acl, tc.acl))
			if tc.hook != nil {
				live.SetBlockingHooks(corebroker.NewBlockingHookEngine(tc.hook, corebroker.HookFailDeny, nil, nil, nil))
			}
			ch := live.channel(t, "user")
			require.NoError(t, ch.ExchangeDeclare(ownExchange, "direct", false, false, false, false, nil))

			err := ch.QueueBind(foreignQueue, "key", ownExchange, false, nil)
			if tc.allowed {
				require.NoError(t, err)
				return
			}
			requireAccessRefused(t, err)
		})
	}
}

func TestExchangeBindRequiresPublishPermission(t *testing.T) {
	live := newLiveBroker(t)
	acl := publishACL{ownExchange + "/key": true}
	live.SetAuthEngine(corebroker.NewAuthEngine(acl, acl))
	requireAccessRefused(t, live.channel(t, "user").ExchangeBind(foreignQueue, "key", ownExchange, false, nil))
}

func streamArgs(maxAge string) amqp091.Table {
	return amqp091.Table{queueTypeArg: string(qtypes.QueueTypeStream), "x-max-age": maxAge}
}

func TestRedeclareNeedsPublishPermissionToChangeQueue(t *testing.T) {
	stream := streamArgs("1D")
	ttl := streamArgs("1D")
	ttl[messageTTLArg] = int32(1000)
	cases := []struct {
		name      string
		args      amqp091.Table
		transient bool
		// change is what the redeclare does to the queue if it is permitted.
		change func(*qtypes.QueueConfig)
	}{
		{name: "nothing", args: stream},
		{
			name: "retention", args: streamArgs("1s"),
			change: func(cfg *qtypes.QueueConfig) { cfg.Retention.RetentionTime = time.Second },
		},
		{
			name: "type", args: amqp091.Table{queueTypeArg: string(qtypes.QueueTypeClassic)},
			change: func(cfg *qtypes.QueueConfig) { cfg.Type = qtypes.QueueTypeClassic },
		},
		{
			name:   "message TTL",
			args:   ttl,
			change: func(cfg *qtypes.QueueConfig) { cfg.MessageTTL = time.Second },
		},
		{
			name: "durability and expiry", args: stream, transient: true,
			change: func(cfg *qtypes.QueueConfig) { cfg.Durable, cfg.ExpiresAfter = false, 5*time.Minute },
		},
	}
	for _, tc := range cases {
		for _, permitted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/permitted=%t", tc.name, permitted), func(t *testing.T) {
				live := newLiveBroker(t)
				acl := publishACL{foreignQueue: permitted}
				live.SetAuthEngine(corebroker.NewAuthEngine(acl, acl))
				cfg := qtypes.DefaultQueueConfig(foreignQueue, "$queue/"+foreignQueue+"/#")
				cfg.Type = qtypes.QueueTypeStream
				cfg.Retention = extractStreamRetention(stream)
				require.NoError(t, live.queues.CreateQueue(t.Context(), cfg))
				want, err := live.queues.GetQueue(t.Context(), foreignQueue)
				require.NoError(t, err)

				_, err = live.channel(t, "user").QueueDeclare(foreignQueue, !tc.transient, false, false, false, tc.args)
				if tc.change == nil || permitted {
					require.NoError(t, err)
				} else {
					requireAccessRefused(t, err)
				}

				if tc.change != nil && permitted {
					tc.change(want)
				}
				got, err := live.queues.GetQueue(t.Context(), foreignQueue)
				require.NoError(t, err)
				assert.Equal(t, want, got)
			})
		}
	}
}

// Clients declare their queues each time they connect, and a save writes to disk.
func TestRedeclareSavesOnlyChanges(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ttl   int32
		saves int
	}{
		{name: "same settings", ttl: 1000, saves: 0},
		{name: "changed settings", ttl: 2000, saves: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch, _ := newTestChannel(t)
			stored := qtypes.DefaultQueueConfig(ownQueue, "$queue/"+ownQueue+"/#")
			stored.MessageTTL = time.Second
			queues := &mockChannelQueueManager{queueCfg: &stored, createQueueErr: qstorage.ErrQueueAlreadyExists}
			ch.conn.broker.queueManager = queues

			require.NoError(t, ch.handleQueueDeclare(&codec.QueueDeclare{
				Queue: ownQueue, Durable: true, Arguments: map[string]any{messageTTLArg: tc.ttl},
			}))
			assert.Len(t, queues.updatedQueues, tc.saves)
		})
	}
}

func TestDeclaringNewQueueNeedsNoPublishPermission(t *testing.T) {
	live := newLiveBroker(t)
	live.SetAuthEngine(corebroker.NewAuthEngine(publishACL{}, publishACL{}))
	_, err := live.channel(t, "user").QueueDeclare(ownQueue, true, false, false, false, nil)
	require.NoError(t, err)
}
