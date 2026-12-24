// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestOriginOffsetRoundTrip(t *testing.T) {
	const largest = 1<<originLocalBits - 1
	for _, offset := range []uint64{0, 1, 42, largest} {
		origin := originOffset(testNode2, offset)
		tag, got, ok := splitOriginOffset(origin)

		assert.True(t, ok)
		assert.Equal(t, nodeTag(testNode2), tag)
		assert.Equal(t, offset, got)
		assert.LessOrEqual(t, origin, uint64(math.MaxInt64), "clients may read the offset as a signed integer")
	}
}

func TestPlainOffsetHasNoOrigin(t *testing.T) {
	const tooLarge = 1 << originLocalBits
	for _, offset := range []uint64{0, 42, tooLarge} {
		_, got, ok := splitOriginOffset(offset)
		assert.False(t, ok)
		assert.Equal(t, offset, got)
	}
	assert.Equal(t, uint64(tooLarge), originOffset(testNode2, tooLarge), "an offset that does not fit stays plain")
}

// Nodes of different versions must agree on these values.
func TestOriginOffsetFormatIsStable(t *testing.T) {
	assert.Equal(t, uint16(0x273a), nodeTag("node1"))
	assert.Equal(t, uint64(0x49ce800000000007), originOffset("node1", 7))
}
