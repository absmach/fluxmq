// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package authcallout

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAuthorizeLogLevel(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{name: "allowed is quiet", status: http.StatusOK, body: `{"authorized":true}`, want: ""},
		{name: "denied", status: http.StatusOK, body: `{"authorized":false}`, want: "level=INFO msg=auth_callout_authorize external_id=user topic=a/b action=publish status=ok authorized=false\n"},
		{name: "failed", status: http.StatusBadRequest, want: "level=WARN msg=auth_callout_authorize external_id=user topic=a/b action=publish status=error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(srv.Close)
			var log bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
				if a.Key == slog.TimeKey {
					return slog.Attr{}
				}
				return a
			}}))
			client := NewHTTPClient(srv.Client(), srv.URL, WithLogger(logger))

			client.CanPublish(context.Background(), "user", "a/b")

			if tc.want == "" {
				assert.Empty(t, log.String())
			} else {
				assert.Contains(t, log.String(), tc.want)
			}
		})
	}
}
