// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// hostGuard rejects requests addressed to a host name this console was not told
// it is served under. The console has no authentication and commonly listens on
// loopback, so without this check a web page could rebind its own domain to the
// console's address and read queue payloads through the visitor's browser.
// Rebinding needs a DNS name, so IP literals and localhost are always accepted.
func hostGuard(allowed []string, next http.Handler) http.Handler {
	names := make(map[string]struct{}, len(allowed))
	for _, name := range allowed {
		if name = normalizeHost(name); name != "" {
			names[name] = struct{}{}
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := normalizeHost(r.Host)
		_, listed := names[host]
		if !listed && !rebindingSafe(host) {
			http.Error(w, "host not allowed; see -allowed-hosts", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func rebindingSafe(host string) bool {
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	_, err := netip.ParseAddr(host)
	return err == nil
}

// normalizeHost strips the port, IPv6 brackets and trailing dot from a Host
// header or configured name.
func normalizeHost(value string) string {
	value = strings.TrimSpace(value)
	if host, _, err := net.SplitHostPort(value); err == nil {
		value = host
	}
	value = strings.TrimSuffix(strings.TrimPrefix(value, "["), "]")
	return strings.ToLower(strings.TrimSuffix(value, "."))
}
