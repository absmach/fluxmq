// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	corebroker "github.com/absmach/fluxmq/broker"
	mqttbroker "github.com/absmach/fluxmq/mqtt/broker"
	"github.com/absmach/fluxmq/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// protocolRecorder records the protocol each publish was authorized for; a
// publish authorized through plain CanPublish records an empty protocol.
type protocolRecorder struct {
	protocols []string
}

func (r *protocolRecorder) CanPublish(context.Context, string, string) bool {
	r.protocols = append(r.protocols, "")
	return true
}

func (r *protocolRecorder) CanSubscribe(context.Context, string, string) bool { return true }

func (r *protocolRecorder) CanPublishForProtocol(_ context.Context, _, _, protocol string) bool {
	r.protocols = append(r.protocols, protocol)
	return true
}

// The HTTP bridge publishes through the MQTT broker and its MQTT authorizer,
// but the authorizer must be told the request came over HTTP.
func TestPublishIsAuthorizedAsHTTP(t *testing.T) {
	b := mqttbroker.NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() })
	authz := &protocolRecorder{}
	b.SetAuthEngine(corebroker.NewAuthEngine(nil, authz))
	srv := New(Config{}, b, slog.New(slog.NewTextHandler(io.Discard, nil)))
	req := httptest.NewRequest(http.MethodPost, "/m/ws/c/ch", bytes.NewReader([]byte("payload")))
	req.SetBasicAuth("device-id", "shared-key")
	rec := httptest.NewRecorder()

	srv.handleLegacyPublish(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, []string{corebroker.HookProtocolHTTP}, authz.protocols)
}
