// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"

	"github.com/absmach/fluxmq/message"
	core "github.com/absmach/fluxmq/mqtt"
	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
	"github.com/absmach/fluxmq/mqtt/session"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/require"
)

const (
	ingressTestTopic  = "metrics/test"
	ingressTestClient = "ingress-client"
)

type ingressWebSocketConn struct{ mockConnection }

func (*ingressWebSocketConn) Transport() core.Transport { return core.TransportWebSocket }

func newIngressClient(t *testing.T, b *Broker, clientID string, version byte, conn core.Connection) *connCtx {
	t.Helper()
	s, _, err := b.CreateSession(clientID, version, session.Options{CleanStart: true})
	require.NoError(t, err)
	ctx, bound, cancel := bindConnectionContext(context.Background(), conn)
	t.Cleanup(cancel)
	epoch, _ := s.ConnectWithOptions(bound, session.ConnectOptions{Version: version, ReceiveMaximum: 65535, MaxQoS: 2})
	return newConnCtx(ctx, s, bound, epoch)
}

func publishAsClient(t *testing.T, b *Broker, cc *connCtx, version, qos byte, payload string) {
	t.Helper()
	header := packets.FixedHeader{PacketType: packets.PublishType, QoS: qos}
	if version == 5 {
		h := newV5Handler(b)
		require.NoError(t, h.HandlePublish(cc, &v5.Publish{FixedHeader: header, TopicName: ingressTestTopic, Payload: []byte(payload), ID: 1}))
		if qos == 2 {
			require.NoError(t, h.HandlePubRel(cc, &v5.PubRel{ID: 1}))
		}
		return
	}
	h := newV3Handler(b)
	require.NoError(t, h.HandlePublish(cc, &v3.Publish{FixedHeader: header, TopicName: ingressTestTopic, Payload: []byte(payload), ID: 1}))
	if qos == 2 {
		require.NoError(t, h.HandlePubRel(cc, &v3.PubRel{ID: 1}))
	}
}

func TestClientPublishCountedOnceByTransport(t *testing.T) {
	const payload = "data"
	for name, tc := range map[string]struct {
		version byte
		qos     byte
	}{
		"v3/qos0": {4, 0}, "v3/qos1": {4, 1}, "v3/qos2": {4, 2},
		"v5/qos0": {5, 0}, "v5/qos1": {5, 1}, "v5/qos2": {5, 2},
	} {
		for transport, conn := range map[core.Transport]core.Connection{
			core.TransportTCP:       &mockConnection{},
			core.TransportWebSocket: &ingressWebSocketConn{},
		} {
			t.Run(name+"/"+string(transport), func(t *testing.T) {
				b := NewBroker(memory.New(), nil)
				t.Cleanup(func() { b.Close() }) //nolint:errcheck // best-effort teardown

				cc := newIngressClient(t, b, ingressTestClient, tc.version, conn)
				publishAsClient(t, b, cc, tc.version, tc.qos, payload)

				counted, other := ingressSourceNames[ingressMQTT], ingressSourceNames[ingressWebSocket]
				if transport == core.TransportWebSocket {
					counted, other = other, counted
				}
				got := b.Stats().IngressStats()
				require.Equal(t, IngressCounters{Publishes: 1, PayloadBytes: uint64(len(payload))}, got[counted])
				require.Zero(t, got[other])
			})
		}
	}
}

// QoS 2 belongs to the connection that sent the PUBLISH, however often it is
// repeated and wherever the PUBREL arrives.
func TestQoS2IngressCountedOnAcceptance(t *testing.T) {
	const payload = "data"
	for name, version := range map[string]byte{"v3": 4, "v5": 5} {
		t.Run(name, func(t *testing.T) {
			b := NewBroker(memory.New(), nil)
			t.Cleanup(func() { b.Close() }) //nolint:errcheck // best-effort teardown
			v3h, v5h := newV3Handler(b), newV5Handler(b)
			publish := func(cc *connCtx) {
				t.Helper()
				header := packets.FixedHeader{PacketType: packets.PublishType, QoS: 2}
				if version == 5 {
					require.NoError(t, v5h.HandlePublish(cc, &v5.Publish{FixedHeader: header, TopicName: ingressTestTopic, Payload: []byte(payload), ID: 1}))
					return
				}
				require.NoError(t, v3h.HandlePublish(cc, &v3.Publish{FixedHeader: header, TopicName: ingressTestTopic, Payload: []byte(payload), ID: 1}))
			}
			release := func(cc *connCtx) {
				t.Helper()
				if version == 5 {
					require.NoError(t, v5h.HandlePubRel(cc, &v5.PubRel{ID: 1}))
					return
				}
				require.NoError(t, v3h.HandlePubRel(cc, &v3.PubRel{ID: 1}))
			}
			requireCounted := func(want uint64) {
				t.Helper()
				got := b.Stats().IngressStats()
				require.Equal(t, IngressCounters{Publishes: want, PayloadBytes: want * uint64(len(payload))}, got[ingressSourceNames[ingressWebSocket]])
				require.Zero(t, got[ingressSourceNames[ingressMQTT]])
			}

			ws := newIngressClient(t, b, ingressTestClient, version, &ingressWebSocketConn{})
			publish(ws)
			requireCounted(1)

			// The client resumes over TCP, repeating the PUBLISH and the PUBREL.
			_, conn, cancel := bindConnectionContext(context.Background(), &mockConnection{})
			t.Cleanup(cancel)
			epoch, _ := ws.ConnectWithOptions(conn, session.ConnectOptions{Version: version, ReceiveMaximum: 65535, MaxQoS: 2})
			tcp := newConnCtx(ws.ctx, ws.Session, conn, epoch)
			publish(tcp)
			release(tcp)
			release(tcp)
			requireCounted(1)
			require.Equal(t, uint64(1), b.Stats().GetPublishReceived())
		})
	}
}

func TestBridgeAndForwardedPublishIngress(t *testing.T) {
	b := NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() }) //nolint:errcheck // best-effort teardown

	for _, protocol := range []message.Protocol{message.ProtocolHTTP, message.ProtocolCoAP} {
		msg := message.New(ingressTestTopic, []byte("bridge"))
		msg.BrokerMeta.Source.Protocol = protocol
		require.NoError(t, b.Publish(context.Background(), msg))
	}
	got := b.Stats().IngressStats()
	require.Equal(t, map[string]IngressCounters{
		ingressSourceNames[ingressMQTT]:      {},
		ingressSourceNames[ingressWebSocket]: {},
		ingressSourceNames[ingressHTTP]:      {Publishes: 1, PayloadBytes: 6},
		ingressSourceNames[ingressCoAP]:      {Publishes: 1, PayloadBytes: 6},
	}, got)

	// Local cross-protocol/cluster deliveries must not become new ingress.
	forwarded := message.New(ingressTestTopic, []byte("forwarded"))
	defer message.Release(forwarded)
	require.NoError(t, b.ForwardPublish(context.Background(), forwarded))
	require.Equal(t, got, b.Stats().IngressStats())
}

func TestSessionSnapshotReportsCurrentTransport(t *testing.T) {
	b := NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() }) //nolint:errcheck // best-effort teardown

	cc := newIngressClient(t, b, "transport-client", 5, &ingressWebSocketConn{})
	snap, err := b.GetSessionSnapshot(context.Background(), cc.ID)
	require.NoError(t, err)
	require.Equal(t, string(core.TransportWebSocket), snap.Transport)

	_, tcp, cancel := bindConnectionContext(context.Background(), &mockConnection{})
	t.Cleanup(cancel)
	_, err = cc.Connect(tcp)
	require.NoError(t, err)
	snap, err = b.GetSessionSnapshot(context.Background(), cc.ID)
	require.NoError(t, err)
	require.Equal(t, string(core.TransportTCP), snap.Transport)
}

func BenchmarkClientPublishIngress(b *testing.B) {
	broker := createBenchBroker(b)
	defer broker.Close()
	payload := make([]byte, 100)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			msg := message.NewDelivery(ingressTestTopic, payload, 0, false)
			msg.BrokerMeta.Source.ClientID = ingressTestClient
			msg.BrokerMeta.Source.Protocol = message.ProtocolMQTT
			broker.publishFromClient(ingressMQTT, msg) //nolint:errcheck // best-effort
		}
	})
}
