package utxo

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The store tells the rollback of a shed unwind from that of a failed create by the token alone.
func TestShedAttemptIsToldApart(t *testing.T) {
	first, err := NewShedAttempt()
	require.NoError(t, err)

	second, err := NewShedAttempt()
	require.NoError(t, err)

	require.NotEqual(t, first, second)
	require.True(t, IsShedAttempt(first))

	// The token of a create-first attempt is one byte shorter, so none is read as a shed one.
	require.False(t, IsShedAttempt(first[:len(first)-1]))
	require.False(t, IsShedAttempt(append(make([]byte, len(first)-1), 0)))
	require.False(t, IsShedAttempt(nil))
}
