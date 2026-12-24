// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/absmach/fluxmq/amqp/codec"
	corebroker "github.com/absmach/fluxmq/broker"
	qtypes "github.com/absmach/fluxmq/queue/types"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ownQueue     = "own"
	foreignQueue = "foreign"
	ownExchange  = "ex"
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

func TestRedeclareNeedsPublishPermissionToChangeQueue(t *testing.T) {
	const dayRetention = 24 * time.Hour
	stream := amqp091.Table{"x-queue-type": string(qtypes.QueueTypeStream), "x-max-age": "1D"}
	cases := []struct {
		name    string
		acl     publishACL
		args    amqp091.Table
		allowed bool
		want    time.Duration
	}{
		{name: "same settings", args: stream, allowed: true, want: dayRetention},
		{name: "changed without permission", args: amqp091.Table{"x-queue-type": string(qtypes.QueueTypeStream), "x-max-age": "1s"}, want: dayRetention},
		{
			name: "changed with permission", acl: publishACL{foreignQueue: true},
			args:    amqp091.Table{"x-queue-type": string(qtypes.QueueTypeStream), "x-max-age": "1s"},
			allowed: true, want: time.Second,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			live := newLiveBroker(t)
			live.SetAuthEngine(corebroker.NewAuthEngine(tc.acl, tc.acl))
			cfg := qtypes.DefaultQueueConfig(foreignQueue, "$queue/"+foreignQueue+"/#")
			cfg.Type = qtypes.QueueTypeStream
			cfg.Retention = extractStreamRetention(stream)
			require.Equal(t, dayRetention, cfg.Retention.RetentionTime)
			require.NoError(t, live.queues.CreateQueue(t.Context(), cfg))

			_, err := live.channel(t, "user").QueueDeclare(foreignQueue, true, false, false, false, tc.args)
			if tc.allowed {
				require.NoError(t, err)
			} else {
				requireAccessRefused(t, err)
			}
			got, err := live.queues.GetQueue(t.Context(), foreignQueue)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got.Retention.RetentionTime)
		})
	}
}

func TestDeclaringNewQueueNeedsNoPublishPermission(t *testing.T) {
	live := newLiveBroker(t)
	live.SetAuthEngine(corebroker.NewAuthEngine(publishACL{}, publishACL{}))
	_, err := live.channel(t, "user").QueueDeclare(ownQueue, true, false, false, false, nil)
	require.NoError(t, err)
}
