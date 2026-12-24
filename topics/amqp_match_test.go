// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package topics

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAMQPTopicMatch(t *testing.T) {
	const line, line1, line1x, pair = "line", "line.1", "line.1.x", "a.b"
	cases := []struct {
		binding string
		matches []string
		rejects []string
	}{
		{line1, []string{line1}, []string{line, "line.2", line1x}},
		{"line.*", []string{line1, "line."}, []string{line, line1x}},
		{"*.error", []string{"pump.error"}, []string{"error", "a.b.error"}},
		{"*", []string{line}, []string{line1}},
		{"#", []string{"", line, line1x}, nil},
		{"line.#", []string{line, line1, line1x}, []string{"other.1"}},
		{"#.error", []string{"error", "a.error", "a.b.error"}, []string{"error.a"}},
		{"a.#.b", []string{pair, "a.x.b", "a.b.b", "a.x.y.b"}, []string{"a", "a.x", "a.b.c"}},
		{"#.*", []string{"a", pair}, nil},
		{"#.a.#.b.#", []string{pair, "x.a.y.b.z"}, []string{"b.a"}},
		{strings.Repeat("#.a.", 30) + "b", nil, []string{strings.Repeat("a.", 60) + "c"}},
	}
	for _, tc := range cases {
		for _, key := range tc.matches {
			assert.True(t, AMQPTopicMatch(tc.binding, key), "%s should admit %q", tc.binding, key)
		}
		for _, key := range tc.rejects {
			assert.False(t, AMQPTopicMatch(tc.binding, key), "%s should not admit %q", tc.binding, key)
		}
	}
}
