// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"testing"

	"github.com/absmach/fluxmq/cluster"
	"github.com/absmach/fluxmq/message"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/absmach/fluxmq/storage"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const presentClient = "session-present"

func emptyStore(*testing.T) storage.Store { return memory.New() }

// storedSession is what a previous process left behind: a session with one
// unacknowledged message.
func storedSession(t *testing.T) storage.Store {
	t.Helper()
	store := memory.New()
	require.NoError(t, store.Sessions().Save(&storage.Session{ClientID: presentClient, ExpiryInterval: 300}))
	msg := message.NewDelivery("t", []byte("unacknowledged"), 1, false)
	defer message.Release(msg)
	msg.BrokerMeta.Delivery.PacketID = 7
	require.NoError(t, store.Messages().Store(presentClient+inflightPrefix+"0/7", msg))
	return store
}

func TestConnAckReportsRestoredSession(t *testing.T) {
	envelope, err := message.MarshalBinary(message.NewDelivery("t", []byte("unacknowledged"), 1, false))
	require.NoError(t, err)
	moved := &takeoverCluster{state: &clusterv1.SessionState{
		ExpiryInterval:   300,
		InflightMessages: []*clusterv1.InflightMessage{{PacketId: 7, Envelope: envelope}},
	}}

	for _, tc := range []struct {
		name       string
		store      func(*testing.T) storage.Store
		cluster    cluster.Cluster
		cleanStart bool
		want       bool
	}{
		{name: "nothing to resume", store: emptyStore},
		{name: "restored from storage", store: storedSession, want: true},
		{name: "taken over from another node", store: emptyStore, cluster: moved, want: true},
		{name: "clean start discards the stored session", store: storedSession, cleanStart: true},
	} {
		for version, connect := range map[string]func(*Broker, *syncConn){
			"v3": func(b *Broker, conn *syncConn) {
				pkt := v3Connect(presentClient)
				pkt.CleanSession = tc.cleanStart
				newV3Handler(b).HandleConnect(context.Background(), conn, pkt) //nolint:errcheck // ends when the test closes conn
			},
			"v5": func(b *Broker, conn *syncConn) {
				pkt := v5Connect(presentClient, "", nil)
				pkt.CleanStart = tc.cleanStart
				newV5Handler(b).HandleConnect(context.Background(), conn, pkt) //nolint:errcheck // ends when the test closes conn
			},
		} {
			t.Run(tc.name+"/"+version, func(t *testing.T) {
				b := NewBroker(tc.store(t), tc.cluster)
				defer b.Close()
				conn := newSyncConn()
				done := make(chan struct{})
				go func() {
					defer close(done)
					connect(b, conn)
				}()
				defer func() {
					conn.Close()
					<-done
				}()

				var present, resent bool
				waitFor(t, func() bool {
					acked := false
					for _, pkt := range conn.writtenPackets() {
						switch p := pkt.(type) {
						case *v3.ConnAck:
							acked, present = true, p.SessionPresent
						case *v5.ConnAck:
							acked, present = true, p.SessionPresent
						case *v3.Publish, *v5.Publish:
							resent = true
						}
					}
					return acked && (resent || !tc.want)
				}, "CONNACK, and the unacknowledged message of a resumed session")
				assert.Equal(t, tc.want, present)
				assert.Equal(t, tc.want, resent)
			})
		}
	}
}
