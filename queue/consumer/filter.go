// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

// Package consumer provides consumer group management with routing key filtering
// and work stealing support for the log-based queue model.
package consumer

import "github.com/absmach/fluxmq/topics"

// Filter matches routing keys, the part of a topic after the queue name,
// against the pattern of a subscription.
type Filter struct {
	pattern string
}

// NewFilter creates a filter from a pattern with MQTT wildcards. An empty
// pattern matches everything, as "#" does.
func NewFilter(pattern string) *Filter {
	return &Filter{pattern: "/" + pattern}
}

// Matches returns true if the routing key matches the filter pattern.
func (f *Filter) Matches(routingKey string) bool {
	if f.pattern == "/" || f.pattern == "/#" {
		return true
	}
	// Both have a leading slash because a routing key is the end of a topic: a
	// "$" at its start is not special, as it is at the start of a topic.
	return routingKey != "" && topics.TopicMatch(f.pattern, "/"+routingKey)
}
