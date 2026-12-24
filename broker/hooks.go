// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import "context"

// EventHook receives lifecycle and messaging events from the broker.
// Implementations should be non-blocking; slow hooks degrade broker throughput.
type EventHook interface {
	OnConnect(ctx context.Context, clientID, username, protocol string) error
	OnDisconnect(ctx context.Context, clientID, reason string) error
	OnSubscribe(ctx context.Context, clientID, topic string, qos byte) error
	OnUnsubscribe(ctx context.Context, clientID, topic string) error
	OnPublish(ctx context.Context, clientID, topic string, qos byte, payload []byte) error
	Close() error
}
