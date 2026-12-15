---
title: CoAP
description: Publish and observe topics over CoAP
---

# CoAP

FluxMQ includes a CoAP bridge over UDP and DTLS. A CoAP client publishes to
topics and observes them (RFC 7641) like any other subscriber, so it receives
what MQTT, AMQP and HTTP clients publish, and they receive what it publishes.

## Enable

Set `server.coap.plain.addr` (or `dtls`/`mdtls`) in your config, for example
`:5683`.

## Paths and credentials

The request path is the topic: `coap://host:5683/sensors/room1/temp` names the
topic `sensors/room1/temp`. The legacy form `/mqtt/publish/<topic>` still works
for publishing.

Credentials go in query parameters: `client_id`, `username` and `password`
(`authorization` is accepted for `password`). They are checked by the
configured authenticator and authorizer, exactly as for an MQTT client.

## Publish

`POST` (or `PUT`) to a topic publishes the payload at QoS 0. The reply is
`2.04 Changed`.

```bash
coap-client -m post -e '22.5' 'coap://localhost:5683/sensors/room1/temp?username=u&password=p'
```

## Read

`GET` on a topic returns its retained message, or `4.04 Not Found` when there
is none.

## Observe

`GET` with the Observe option set to `0` registers an observation. The path
is a topic filter, so `+` and `#` wildcards work, and observing needs the same
subscribe permission as an MQTT subscription to that filter.

The first response carries the topic's retained message, if any. After that
every message published on a matching topic arrives as a notification: a
confirmable `2.05 Content` with the observation's token and an increasing
Observe sequence number.

```bash
coap-client -m get -s 3600 'coap://localhost:5683/sensors/+/temp?username=u&password=p'
```

An observation ends when the client:

- sends `GET` with Observe `1` and the same token,
- answers a notification with a Reset, or
- stops acknowledging notifications.

Notes:

- Observers that fall behind keep the latest 8 notifications and lose older
  ones: an observation reports the current state of a resource, not every
  change.
- One endpoint can hold up to 32 observations.
- When the server cannot register an observation, for example because the
  cluster cannot record it, it answers as to a plain `GET`, without the
  Observe option, and sends no notifications.
- Cancelling with Observe `1` needs the same credentials as registering.
- On a cluster, an observation lives no longer than the node serving it. If
  that node goes down or loses contact with the cluster, its observations
  end without a notification; the client registers again when it notices.
- A session that holds observations is kept open while the client is silent.
  The server pings it after two minutes of silence and closes it only when
  the ping goes unanswered. Sessions without observations close after 16
  seconds of silence.
- Notifications carry no Content-Format option.

## Health

`GET /health` returns `healthy`.

## Learn More

- [Protocol reference](/reference/protocol-reference)
- [Server configuration](/configuration/server)
