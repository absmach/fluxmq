// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/broker/authcallout"
	mqttbroker "github.com/absmach/fluxmq/mqtt/broker"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// policyWrapper embeds a callout client and layers its own publish policy on
// top, a pattern custom authorizers use to add local rules to the remote one.
type policyWrapper struct {
	*authcallout.HTTPClient
	allow bool
}

func (w *policyWrapper) CanPublish(ctx context.Context, clientID, topic string) bool {
	if !w.allow {
		return false
	}
	return w.HTTPClient.CanPublish(ctx, clientID, topic)
}

// A wrapper's CanPublish is its policy, and the bridge publish must be decided
// by it, never by a method the embedded client happens to have. When the
// wrapper delegates, the remote callout still learns the request was HTTP.
func TestBridgePublishHonoursWrappedAuthorizerPolicy(t *testing.T) {
	cases := []struct {
		name          string
		allow         bool
		wantCode      int
		wantProtocols []string
	}{
		{name: "wrapper denies/remote not consulted", allow: false, wantCode: http.StatusForbidden},
		{name: "wrapper delegates/remote told http", allow: true, wantCode: http.StatusOK, wantProtocols: []string{"http"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var remoteProtocols []string
			remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					Protocol string `json:"protocol"`
				}
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				mu.Lock()
				remoteProtocols = append(remoteProtocols, body.Protocol)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]bool{"authorized": true}))
			}))
			t.Cleanup(remote.Close)

			b := mqttbroker.NewBroker(memory.New(), nil)
			t.Cleanup(func() { b.Close() })
			client := authcallout.NewHTTPClient(remote.Client(), remote.URL,
				authcallout.WithProtocol(authcallout.ProtocolMQTT),
				authcallout.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
			b.SetAuthEngine(corebroker.NewAuthEngine(nil, &policyWrapper{HTTPClient: client, allow: tc.allow}))
			srv := New(Config{}, b, slog.New(slog.NewTextHandler(io.Discard, nil)))
			req := httptest.NewRequest(http.MethodPost, "/m/ws/c/ch", bytes.NewReader([]byte("payload")))
			req.SetBasicAuth("device-id", "shared-key")
			rec := httptest.NewRecorder()

			srv.handleLegacyPublish(rec, req)

			require.Equal(t, tc.wantCode, rec.Code)
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, tc.wantProtocols, remoteProtocols)
		})
	}
}
