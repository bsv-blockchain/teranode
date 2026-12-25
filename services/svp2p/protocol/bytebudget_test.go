package protocol

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestByteBudget(t *testing.T) {
	b := newByteBudget(100)

	require.True(t, b.tryCharge(60))
	require.False(t, b.tryCharge(41), "a charge past the limit is refused while bytes are outstanding")
	require.True(t, b.tryCharge(40))
	require.Equal(t, int64(100), b.outstanding())

	b.release(60)
	b.release(40)
	require.Zero(t, b.outstanding())

	require.True(t, b.tryCharge(500), "one oversized charge is admitted when nothing is outstanding")
	require.False(t, b.tryCharge(1), "nothing else is admitted beside it")
	b.release(500)
	require.Zero(t, b.outstanding())
}
