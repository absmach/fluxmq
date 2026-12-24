---
title: Protocol Reference
description: Supported protocols, transport options, and how each protocol adapter maps to FluxMQ queue semantics
---

# Protocol Reference

**Last Updated:** 10th February 2026

FluxMQ supports multiple protocols and transports. Each protocol adapter translates protocol-specific concepts into FluxMQ's shared queue primitives. Delivery semantics depend on the [queue type](/concepts/queues), not the protocol.

## Supported Protocols

| Protocol       | Transport      | Queue Publish                              | Queue Consume                      | Ack Support                       |
| -------------- | -------------- | ------------------------------------------ | ---------------------------------- | --------------------------------- |
| **MQTT 3.1.1** | TCP, WebSocket | `$queue/` prefix                           | `$queue/` prefix                   | No (no user properties)           |
| **MQTT 5.0**   | TCP, WebSocket | `$queue/` prefix                           | `$queue/` prefix + user properties | Yes (`$ack/$nack/$reject` topics) |
| **AMQP 0.9.1** | TCP            | `$queue/` routing key or exchange bindings | `basic.consume`                    | Yes (`basic.ack/nack/reject`)     |
| **AMQP 1.0**   | TCP            | Link to `$queue/` address                  | Link from `$queue/` address        | Yes (dispositions)                |
| **HTTP**       | HTTP POST      | `/publish` endpoint                        | No                                 | No                                |
| **CoAP**       | UDP, DTLS      | CoAP POST                                  | No                                 | No                                |

Protocol listeners are configured under `server.*` in the YAML config. See [Server configuration](/configuration/server).

## Protocol Adapter Design

Protocol adapters are **translators, not abstractions**. Each adapter maps its native concepts to FluxMQ queue primitives without fabricating behavior that the underlying queue type doesn't support.

Key principles:

- **Routing is shared.** All protocols route through the same queue manager and topic index. An MQTT publish and an AMQP 0.9.1 publish to the same `$queue/` topic land in the same queue log.
- **Delivery semantics come from the queue type.** A durable queue delivers with PEL tracking and ack/nack/reject regardless of whether the consumer is MQTT or AMQP. A stream queue delivers with cursor semantics regardless of protocol.
- **Protocol-specific features are scoped to the adapter.** AMQP 0.9.1 exchanges exist only as per-connection routing tables. MQTT shared subscriptions use a separate code path from queue consumer groups. AMQP 1.0 link capabilities map to queue properties.
- **The `_flux.` property namespace is reserved.** Properties with that prefix carry broker-internal state between first-party services. Clients may not set or read them on any protocol; see [Reserved Message Properties](/configuration/security#reserved-message-properties).

## MQTT (3.1.1 / 5.0)

- Queue traffic is activated by the `$queue/` topic prefix
- Consumer groups are set via `consumer-group` user property on SUBSCRIBE (MQTT v5 only)
- MQTT v3 clients can publish and subscribe to queue topics, but cannot set consumer groups or send acknowledgments (requires user properties)
- Acknowledgments use special topics: `$queue/<queue>/$ack`, `$queue/<queue>/$nack`, `$queue/<queue>/$reject`
- Shared subscriptions (`$share/<group>/<filter>`) are a separate pub/sub feature — they are not queue consumer groups. Each message reaches one member of the group, across the whole cluster; see [Shared Subscriptions](/concepts/shared-subscriptions)

See [MQTT client](/clients/mqtt) for usage examples.

## AMQP 0.9.1

- Direct queue publish: use `$queue/` prefix, or the name of a declared queue, as routing key with the default exchange
- Stream queue publish: use queue name as routing key (without `$queue/` prefix) after declaring with `x-queue-type: stream`
- Exchange-based routing: declare an exchange, bind a queue, and publish via the exchange — the channel translates this to `$queue/<queue>/<routing-key>`
- Consumer groups: set via `x-consumer-group` argument on `basic.consume`
- Stream cursor positioning: set via `x-stream-offset` argument on `basic.consume`
- Acknowledgments: `basic.ack`, `basic.nack`, `basic.reject` map directly to queue Ack/Nack/Reject

- `queue.declare` reports the messages that wait for a consumer and the number of consumers
- `queue.purge` removes the messages that wait for a consumer. Messages that a consumer holds unacknowledged stay. Streams cannot be purged
- `queue.delete` deletes the queue with its messages and cancels its consumers. `if-unused` and `if-empty` are supported
- `basic.get` takes the next message of a queue on the node that the client is connected to. It shares the messages with the consumers that name the queue and no group. Streams and routing key filters are refused with 540 (not implemented). A fetched message counts towards the prefetch limit of its channel until it is settled
- `basic.recover` returns every message that the channel has not settled to its queue. `requeue=false` is refused with 540 (not implemented)
- When a channel closes or a consumer is cancelled, messages that it can no longer deliver or settle go back to the queue

With external authorization, `basic.get` and `queue.purge` need permission to subscribe to `$queue/<queue>`, and `queue.delete` needs permission to publish and to subscribe.

In a cluster, a queue without replication keeps its messages on the node that took the publish. `basic.get`, `queue.purge` and `queue.delete` act on the node that the client is connected to.

### Exchanges and Bindings

**Exchanges and bindings are per-connection state.** They are not shared across connections, not visible to other clients, and not persisted — even when declared as `durable`. This is a deliberate design choice: FluxMQ's routing layer is topic-based on queues, and exchanges are a compatibility shim that translates AMQP 0.9.1 routing concepts into FluxMQ topic semantics.

Clients must re-declare exchanges and bindings on every new connection. If your application depends on exchanges being shared across connections, use direct `$queue/` routing keys with the default exchange instead.

Binding a queue requires permission to publish to it, by name or as `$queue/<queue>`. So does redeclaring an existing queue with different settings, since that changes the queue for everyone. Without it the channel is closed with `ACCESS_REFUSED`.

See [Durable Queues — AMQP 0.9.1](/messaging/durable-queues#amqp-091) for full details.

## AMQP 1.0

- Queue addressing: link to `$queue/<name>` address, or use `queue` capability in source/target
- Consumer groups: set via `consumer-group` in link properties
- Cursor positioning: set via `cursor` link property (`earliest`, `latest`, or a specific offset)
- Settle modes: settled-on-send (fire-and-forget) vs settled-on-ack (at-least-once)
- Dispositions map to queue acknowledgments:

| AMQP 1.0 Disposition | Queue Action |
| -------------------- | ------------ |
| `Accepted`           | Ack          |
| `Released`           | Nack (retry) |
| `Rejected`           | Reject (DLQ) |

## HTTP Bridge

- Publish-only: `POST /publish` with JSON body (`topic`, `payload`, `qos`, `retain`)
- No subscription or acknowledgment support
- Useful for integrating HTTP services that need to push messages into queues

See [HTTP client](/clients/http) for usage.

## CoAP Bridge

- Publish: CoAP POST to a topic path
- Subscribe: CoAP Observe (RFC 7641) on a topic filter; notifications are confirmable
- GET on a topic returns its retained message
- No queue consumption or acknowledgment support

See [CoAP client](/clients/coap) for usage.

## Learn More

- [Queue Types](/concepts/queues)
- [Server configuration](/configuration/server)
- [MQTT client](/clients/mqtt)
- [WebSocket client](/clients/websocket)
- [HTTP client](/clients/http)
