package utxo

import (
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/require"
)

// A chained input is claimed with the hash its own data gives the output, so the claim write can
// check it as a spend does; one without a hash is spent instead, and a wrong one is refused for good.
func TestNettedClaimsCarryTheInputHash(t *testing.T) {
	script := bscript.NewFromBytes([]byte{0x51})

	for _, tc := range []struct {
		name          string
		noScript      bool
		wrongSatoshis bool
	}{
		{name: "an input with its previous output is claimed with its hash"},
		{name: "an input without its previous script is spent, not claimed", noScript: true},
		{name: "an input whose hash differs from its parent's output is refused for good", wrongSatoshis: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := bt.NewTx()
			parent.Inputs = append(parent.Inputs, &bt.Input{
				PreviousTxOutIndex: 0, PreviousTxSatoshis: 2000, PreviousTxScript: script,
				UnlockingScript: bscript.NewFromBytes([]byte{0x00}), SequenceNumber: 0xffffffff,
			})
			require.NoError(t, parent.Inputs[0].PreviousTxIDAdd(&chainhash.Hash{0x01}))
			parent.AddOutput(&bt.Output{Satoshis: 1000, LockingScript: script})

			child := bt.NewTx()
			in := &bt.Input{
				PreviousTxOutIndex: 0, PreviousTxSatoshis: 1000, PreviousTxScript: script,
				UnlockingScript: bscript.NewFromBytes([]byte{0x00}), SequenceNumber: 0xffffffff,
			}
			require.NoError(t, in.PreviousTxIDAdd(parent.TxIDChainHash()))

			if tc.noScript {
				in.PreviousTxScript = nil
			}

			if tc.wrongSatoshis {
				in.PreviousTxSatoshis = 999
			}

			child.Inputs = append(child.Inputs, in)
			child.AddOutput(&bt.Output{Satoshis: 900, LockingScript: script})

			txs := []*bt.Tx{parent, child}
			txids := []chainhash.Hash{*parent.TxIDChainHash(), *child.TxIDChainHash()}
			results := []SpendAndCreateMultiResult{{Status: MultiTxCreated}, {Status: MultiTxCreated}}

			refused := make([]bool, len(txs))
			_, claims, _, inputs := nettedClaims(txs, txids, []uint8{nettedChained, nettedChained}, results, nil, refused)

			if tc.wrongSatoshis {
				require.Empty(t, claims)
				require.True(t, refused[1])
				require.Equal(t, MultiTxFailed, results[1].Status)
				require.ErrorIs(t, results[1].Err, errors.ErrUtxoHashMismatch)
				require.False(t, anyInput(inputs[1]))

				return
			}

			require.False(t, refused[1])

			if tc.noScript {
				require.Empty(t, claims)
				require.Equal(t, []bool{true}, inputs[1])

				return
			}

			require.Len(t, claims, 1)
			require.Len(t, claims[0], 1)
			require.NotNil(t, claims[0][0].UTXOHash)
			require.Equal(t, []bool{false}, inputs[1])
		})
	}
}
