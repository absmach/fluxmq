// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package topics

import "strings"

// AMQPFilterToMQTT translates an AMQP topic filter to MQTT canonical form.
//
//	'.' -> '/'
//	'*' -> '+'
//	'#' -> '#'
func AMQPFilterToMQTT(filter string) string {
	if filter == "" {
		return ""
	}
	if !strings.ContainsAny(filter, ".*") {
		return filter
	}

	var b strings.Builder
	b.Grow(len(filter))
	for i := 0; i < len(filter); i++ {
		switch filter[i] {
		case '.':
			b.WriteByte('/')
		case '*':
			b.WriteByte('+')
		default:
			b.WriteByte(filter[i])
		}
	}
	return b.String()
}

// AMQPTopicToMQTT translates an AMQP routing key to MQTT topic canonical form.
//
//	'.' -> '/'
func AMQPTopicToMQTT(topic string) string {
	if topic == "" {
		return ""
	}
	if !strings.Contains(topic, ".") {
		return topic
	}
	return strings.ReplaceAll(topic, ".", "/")
}

// MQTTTopicToAMQP translates an MQTT topic to AMQP routing-key form.
//
//	'/' -> '.'
func MQTTTopicToAMQP(topic string) string {
	if topic == "" {
		return ""
	}
	if !strings.Contains(topic, "/") {
		return topic
	}
	return strings.ReplaceAll(topic, "/", ".")
}

// AMQPTopicMatch reports whether an AMQP topic binding key admits a routing
// key. Words are separated by '.'; '*' stands for one word and '#', which may
// be anywhere in the key, for any number of them.
func AMQPTopicMatch(bindingKey, routingKey string) bool {
	pattern, words := strings.Split(bindingKey, "."), strings.Split(routingKey, ".")
	p, w := 0, 0
	// The last '#' passed, and the first word after what it stands for so far.
	hash, resume := -1, 0
	for w < len(words) {
		switch {
		case p < len(pattern) && pattern[p] == "#":
			hash, resume = p, w
			p++
		case p < len(pattern) && (pattern[p] == "*" || pattern[p] == words[w]):
			p++
			w++
		case hash >= 0:
			resume++
			p, w = hash+1, resume
		default:
			return false
		}
	}
	for p < len(pattern) && pattern[p] == "#" {
		p++
	}
	return p == len(pattern)
}
