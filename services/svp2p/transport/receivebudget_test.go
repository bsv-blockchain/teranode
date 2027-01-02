package transport

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReceiveBudget(t *testing.T) {
	b := NewReceiveBudget(100, 60)
	one, two := &peerShare{budget: b}, &peerShare{budget: b}

	first := one.newCharge(50, false)
	require.Zero(t, b.Outstanding(), "an empty charge reserves nothing")
	require.True(t, first.grow(20))
	require.True(t, first.grow(30))

	second := one.newCharge(20, false)
	require.False(t, second.grow(11), "one peer must not pass its share")
	require.True(t, second.grow(10))

	third := two.newCharge(50, false)
	require.False(t, third.grow(41), "all peers together must not pass the limit")
	require.True(t, third.grow(40))
	require.Equal(t, int64(100), b.Outstanding())

	moved := first.Take()
	first.Release()
	require.Equal(t, int64(100), b.Outstanding(), "a taken charge belongs to its new owner only")

	moved.Release()
	moved.Release()
	second.Release()
	third.Release()
	require.Zero(t, b.Outstanding(), "a second release must not return the bytes twice")
	require.Zero(t, one.used)
	require.Zero(t, two.used)

	unlimited := (&peerShare{}).newCharge(1<<40, false)
	require.True(t, unlimited.grow(1<<40), "no budget means no bound")
	unlimited.Take().Release()
}

// One body that can never fit a share is taken at a time, outside the limit, so
// its owner cannot keep the other peers from their own shares.
func TestReceiveBudgetOversizeSlot(t *testing.T) {
	b := NewReceiveBudget(100, 60)
	one, two := &peerShare{budget: b}, &peerShare{budget: b}

	fitting := one.newCharge(60, true)
	require.True(t, fitting.grow(60))
	require.False(t, fitting.grow(1), "a body that fits the share never takes the slot")
	fitting.Release()

	oversize := one.newCharge(500, true)
	require.True(t, oversize.grow(60))
	require.True(t, oversize.grow(440))
	require.Equal(t, int64(500), b.Outstanding())

	other := two.newCharge(500, true)
	require.True(t, other.grow(40), "the slot holder must leave the rest of the limit")
	require.False(t, other.grow(1), "there is one slot")

	moved := oversize.Take()
	oversize.Release()
	require.False(t, other.grow(1), "the slot moves with the charge")

	moved.Release()
	require.True(t, other.grow(460), "a released slot is free again")

	other.Release()
	require.Zero(t, b.Outstanding())
}
