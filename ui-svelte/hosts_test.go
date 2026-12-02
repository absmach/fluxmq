// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestHostGuard(t *testing.T) {
	h := hostGuard([]string{"console.example.com", " Broker:3002 "}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	for name, tc := range map[string]struct {
		host string
		want int
	}{
		"loopback address":        {"127.0.0.1:3002", http.StatusNoContent},
		"ipv6 loopback":           {"[::1]:3002", http.StatusNoContent},
		"ipv6 without port":       {"[::1]", http.StatusNoContent},
		"lan address":             {"192.168.1.10:3002", http.StatusNoContent},
		"localhost":               {"localhost:3002", http.StatusNoContent},
		"localhost subdomain":     {"console.localhost", http.StatusNoContent},
		"configured name":         {"console.example.com", http.StatusNoContent},
		"configured with port":    {"CONSOLE.example.com.:8443", http.StatusNoContent},
		"configured normalized":   {"broker", http.StatusNoContent},
		"rebound domain":          {"attacker.example:3002", http.StatusForbidden},
		"localhost lookalike":     {"localhost.attacker.example", http.StatusForbidden},
		"address lookalike":       {"127.0.0.1.attacker.example", http.StatusForbidden},
		"subdomain of configured": {"x.console.example.com", http.StatusForbidden},
		"empty":                   {"", http.StatusForbidden},
	} {
		t.Run(name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/console-api/queues", nil)
			r.Host = tc.host
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("host %q: got %d, want %d", tc.host, w.Code, tc.want)
			}
		})
	}
}

// blockedWriter stands in for a client that has stopped reading.
type blockedWriter struct {
	http.ResponseWriter
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (w *blockedWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	<-w.release
	return len(p), nil
}

func (w *blockedWriter) Flush() {}

func TestStalledReaderDoesNotBlockCollection(t *testing.T) {
	for name, serve := range map[string]func(*collector) http.HandlerFunc{
		"snapshot": func(c *collector) http.HandlerFunc { return c.snapshotHandler },
		"stream":   func(c *collector) http.HandlerFunc { return c.stream },
	} {
		t.Run(name, func(t *testing.T) {
			c := newCollector(nil, true)
			c.publish(snapshot{Mode: "demo", Points: map[string]point{"all": {Time: 1}}})
			w := &blockedWriter{ResponseWriter: httptest.NewRecorder(), entered: make(chan struct{}), release: make(chan struct{})}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx)
			done := make(chan struct{})
			go func() {
				defer close(done)
				serve(c)(w, r)
			}()
			<-w.entered
			if !c.mu.TryLock() {
				t.Error("collector lock held while writing to a client")
			} else {
				c.mu.Unlock()
			}
			cancel()
			close(w.release)
			<-done
		})
	}
}
