// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package consumer

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFilterMatches(t *testing.T) {
	const parent, child = "images", "images/png"
	cases := []struct {
		pattern string
		match   []string
		differ  []string
	}{
		{pattern: "", match: []string{"", parent, "$sys/a"}},
		{pattern: "#", match: []string{"", parent, child, "$sys/a"}},
		{pattern: parent, match: []string{parent}, differ: []string{"", child, "image"}},
		{pattern: "images/#", match: []string{parent, child, "images/a/b"}, differ: []string{"", "imagesx", "photos/png"}},
		{pattern: "images/+", match: []string{child}, differ: []string{parent, "images/a/b"}},
		{pattern: "+", match: []string{parent}, differ: []string{"", child}},
		{pattern: "+/png", match: []string{child, "$sys/png"}, differ: []string{"png", "a/b/png"}},
		{pattern: "+/a/#", match: []string{"x/a", "x/a/b/c"}, differ: []string{"x", "x/b"}},
		{pattern: "a.b/+", match: []string{"a.b/c"}, differ: []string{"axb/c"}},
	}
	for _, tc := range cases {
		t.Run(tc.pattern, func(t *testing.T) {
			f := NewFilter(tc.pattern)
			for _, key := range tc.match {
				assert.True(t, f.Matches(key), "%q", key)
			}
			for _, key := range tc.differ {
				assert.False(t, f.Matches(key), "%q", key)
			}
		})
	}
}

func BenchmarkFilter(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		NewFilter("images/+/#").Matches("images/png/large")
	}
}
