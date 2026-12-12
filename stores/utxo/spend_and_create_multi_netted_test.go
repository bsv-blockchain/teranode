package utxo

import (
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/stretchr/testify/require"
)

// A chained input is claimed with the hash its own data gives the output, so the claim write can
// check it as a spend does; an input whose hash cannot be computed is spent instead.
func TestNettedClaimsCarryTheInputHash(t *testing.T) {
	script := bscript.NewFromBytes([]byte{0x51})

	for _, tc := range []struct {
		name     string
		noScript bool
	}{
		{name: "an input with its previous output is claimed with its hash"},
		{name: "an input without its previous script is spent, not claimed", noScript: true},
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

			child.Inputs = append(child.Inputs, in)
			child.AddOutput(&bt.Output{Satoshis: 900, LockingScript: script})

			txs := []*bt.Tx{parent, child}
			txids := []chainhash.Hash{*parent.TxIDChainHash(), *child.TxIDChainHash()}
			results := []SpendAndCreateMultiResult{{Status: MultiTxCreated}, {Status: MultiTxCreated}}

			_, claims, _, inputs := nettedClaims(txs, txids, []uint8{nettedChained, nettedChained}, results, nil)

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
