package teraslab

import (
	"testing"

	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/stretchr/testify/require"
)

// TestStamperIsNoStamp pins that TeraSlab reports nothing to stamp: its UTXOs
// carry their block from the moment they are mined, so Stamper returns NoStamp
// (WindowBlocks zero), the signal the pruner service uses to skip the deep pass.
func TestStamperIsNoStamp(t *testing.T) {
	s := &Store{}

	require.Equal(t, pruner.NoStamp, s.Stamper())
	require.Zero(t, s.Stamper().WindowBlocks())
}
