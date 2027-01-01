package transport

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReceiveBudget(t *testing.T) {
	b := NewReceiveBudget(100)

	charge := func(n int64) *Charge {
		c, ok := b.TryCharge(n)
		require.True(t, ok)

		return c
	}

	refused := func(n int64, why string) {
		_, ok := b.TryCharge(n)
		require.False(t, ok, why)
	}

	first := charge(60)
	refused(41, "a charge past the limit is refused while bytes are outstanding")

	second := charge(40)
	require.Equal(t, int64(100), b.Outstanding())

	moved := first.Take()
	first.Release()
	require.Equal(t, int64(100), b.Outstanding(), "a taken charge belongs to its new owner only")

	moved.Release()
	moved.Release()
	second.Release()
	require.Zero(t, b.Outstanding(), "a second release must not return the bytes twice")

	oversized := charge(500)
	refused(1, "nothing is admitted beside one oversized charge")
	oversized.Release()
	require.Zero(t, b.Outstanding())

	unlimited, ok := (*ReceiveBudget)(nil).TryCharge(1 << 40)
	require.True(t, ok, "no budget means no bound")
	unlimited.Take().Release()
}
