package validator

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// Test_getUtxoBlockHeightsAndExtendTx_Prefetched is the Phase-1 parity test:
// when the per-level bulk reader has already fetched a tx's parents, supplying
// their answers via PrefetchedOutputs must yield IDENTICAL block heights to the
// store path AND perform ZERO reads against the store. This is the core
// correctness contract — the bulk read is a pure read-source swap, not a change
// in what the validator computes (bitcoin-expert invariants #2/#4: the data and
// the unconfirmed-parent sentinel logic are unchanged; only the source differs).
func Test_getUtxoBlockHeightsAndExtendTx_Prefetched(t *testing.T) {
	ctx := context.Background()

	// Same extended 3-parent tx used by Test_getUtxoBlockHeights.
	tx, err := bt.NewTxFromString("010000000000000000ef03fe1a25c8774c1e827f9ebdae731fe609ff159d6f7c15094e1d467a99a01e03100000000002012affffffffa086010000000000018253a080075d834402e916390940782236b29d23db6f52dfc940a12b3eff99159c0000000000ffffffffa086010000000000100f5468616e6b7320456c69676975732161e4ed95239756bbb98d11dcf973146be0c17cc1cc94340deb8bc4d44cd88e92000000000a516352676a675168948cffffffff40548900000000000763516751676a680220aa4400000000001976a9149bc0bbdd3024da4d0c38ed1aecf5c68dd1d3fa1288ac20aa4400000000001976a914169ff4804fd6596deb974f360c21584aa1e19c9788ac00000000")
	require.NoError(t, err)

	parent0, err := chainhash.NewHashFromStr("10031ea0997a461d4e09157c6f9d15ff09e61f73aebd9e7f821e4c77c8251afe")
	require.NoError(t, err)
	parent1, err := chainhash.NewHashFromStr("9c1599ff3e2ba140c9df526fdb239db236227840093916e90244835d0780a053")
	require.NoError(t, err)
	parent2, err := chainhash.NewHashFromStr("928ed84cd4c48beb0d3494ccc17cc1e06b1473f9dc118db9bb56972395ede461")
	require.NoError(t, err)

	// Identical data to the "mined parent txs" subtest of Test_getUtxoBlockHeights:
	// parent1 has empty BlockHeights (unconfirmed → sentinel).
	//
	prefetched := map[chainhash.Hash]*meta.Data{
		*parent0: {BlockHeights: []uint32{125, 126}, Tx: prefetchParentTx(1000000)},
		*parent1: {BlockHeights: []uint32{}, Tx: prefetchParentTx(2000000)},
		*parent2: {BlockHeights: []uint32{768, 769}, Tx: prefetchParentTx(3000000)},
	}

	mockUtxoStore := &utxostore.MockUtxostore{}
	v := &Validator{settings: settings.NewSettings(), utxoStore: mockUtxoStore}

	utxoHeights, err := v.getUtxoBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), prefetchedOutputs(tx, prefetched))
	require.NoError(t, err)

	require.Equal(t, []uint32{125, unconfirmedParentHeight, 768}, utxoHeights,
		"prefetched heights must match the per-parent store path exactly")

	mockUtxoStore.AssertNotCalled(t, "ParentOutputsForValidation", mock.Anything, mock.Anything)
}

// Test_getUtxoBlockHeightsAndExtendTx_PartialPrefetchFallsBackToStore proves the
// safety invariant: an outpoint absent from PrefetchedOutputs is read from the
// store, so a partial prefetch never reduces correctness — the heights are identical
// to the all-store path, and only the missing parent is read.
func Test_getUtxoBlockHeightsAndExtendTx_PartialPrefetchFallsBackToStore(t *testing.T) {
	ctx := context.Background()

	tx, err := bt.NewTxFromString("010000000000000000ef03fe1a25c8774c1e827f9ebdae731fe609ff159d6f7c15094e1d467a99a01e03100000000002012affffffffa086010000000000018253a080075d834402e916390940782236b29d23db6f52dfc940a12b3eff99159c0000000000ffffffffa086010000000000100f5468616e6b7320456c69676975732161e4ed95239756bbb98d11dcf973146be0c17cc1cc94340deb8bc4d44cd88e92000000000a516352676a675168948cffffffff40548900000000000763516751676a680220aa4400000000001976a9149bc0bbdd3024da4d0c38ed1aecf5c68dd1d3fa1288ac20aa4400000000001976a914169ff4804fd6596deb974f360c21584aa1e19c9788ac00000000")
	require.NoError(t, err)

	parent0, err := chainhash.NewHashFromStr("10031ea0997a461d4e09157c6f9d15ff09e61f73aebd9e7f821e4c77c8251afe")
	require.NoError(t, err)
	parent1, err := chainhash.NewHashFromStr("9c1599ff3e2ba140c9df526fdb239db236227840093916e90244835d0780a053")
	require.NoError(t, err)
	parent2, err := chainhash.NewHashFromStr("928ed84cd4c48beb0d3494ccc17cc1e06b1473f9dc118db9bb56972395ede461")
	require.NoError(t, err)

	// Prefetch covers only parent0 and parent2; parent1 must fall back to the store.
	prefetched := map[chainhash.Hash]*meta.Data{
		*parent0: {BlockHeights: []uint32{125, 126}, Tx: prefetchParentTx(1000000)},
		*parent2: {BlockHeights: []uint32{768, 769}, Tx: prefetchParentTx(3000000)},
	}

	mockUtxoStore := &utxostore.MockUtxostore{}
	v := &Validator{settings: settings.NewSettings(), utxoStore: mockUtxoStore}

	// Only parent1 should ever be read from the store.
	mockUtxoStore.On("ParentOutputsForValidation", mock.Anything, mock.MatchedBy(func(ops []utxostore.Outpoint) bool {
		return len(ops) == 1 && ops[0].TxID.IsEqual(parent1)
	})).Return([]utxostore.ParentOutput{{Status: utxostore.ParentOutputNotMined, Satoshis: 2000000, LockingScript: bscript.NewFromBytes([]byte{0x51})}}, nil).Once()

	utxoHeights, err := v.getUtxoBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), prefetchedOutputs(tx, prefetched))
	require.NoError(t, err)

	require.Equal(t, []uint32{125, unconfirmedParentHeight, 768}, utxoHeights)
	// parent0 and parent2 came from the prefetch; only parent1 hit the store.
	mockUtxoStore.AssertNumberOfCalls(t, "ParentOutputsForValidation", 1)
}

// A child spending a vout past the prefetched parent's outputs, or a nil output slot, is
// prefetched as NoSuchIndex and must get TX_INVALID, not a panic or a retried processing error.
func Test_getUtxoBlockHeightsAndExtendTx_PrefetchedVoutOutOfRange(t *testing.T) {
	ctx := context.Background()

	parentHash := chainhash.Hash{}
	spendable := bscript.NewFromBytes([]byte{0x51})

	// Parent exists and is confirmed, with 2 output slots. Slot 0 is nil, as the
	// external outputs read leaves an output it classes as unspendable.
	for _, tc := range []struct {
		name    string
		vout    uint32
		invalid string
	}{
		{"vout past the parent's outputs", 99, "has no output 99"},
		{"vout at a nil output slot", 0, "has no output 0"},
		{"vout at a spendable output", 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			childTx := &bt.Tx{Inputs: []*bt.Input{{PreviousTxOutIndex: tc.vout}}}
			require.NoError(t, childTx.Inputs[0].PreviousTxIDAdd(&parentHash))

			prefetched := map[chainhash.Hash]*meta.Data{
				parentHash: {BlockHeights: []uint32{100}, Tx: &bt.Tx{Outputs: []*bt.Output{nil, {Satoshis: 7, LockingScript: spendable}}}},
			}

			v := &Validator{}

			_, err := v.getUtxoBlockHeightsAndExtendTx(ctx, childTx, "child", prefetchedOutputs(childTx, prefetched))
			if tc.invalid == "" {
				require.NoError(t, err)
				require.Equal(t, uint64(7), childTx.Inputs[0].PreviousTxSatoshis)
				require.Equal(t, spendable, childTx.Inputs[0].PreviousTxScript)

				return
			}

			require.ErrorIs(t, err, errors.ErrTxInvalid)
			require.NotErrorIs(t, err, errors.ErrProcessing)
			require.Contains(t, err.Error(), tc.invalid)
		})
	}
}

// prefetchParentTx builds the minimal parent metadata the unconditional
// re-extension path needs: a single spendable output at vout 0.
func prefetchParentTx(satoshis uint64) *bt.Tx {
	return &bt.Tx{
		Outputs: []*bt.Output{{Satoshis: satoshis, LockingScript: bscript.NewFromBytes([]byte{0x51})}},
	}
}

// prefetchedOutputs is what subtree validation's prefetch hands the validator for tx when
// the store holds parents: each input's ParentOutputsForValidation answer, the lowest
// recorded height for a mined parent, and NoSuchIndex for an output the parent lacks.
func prefetchedOutputs(tx *bt.Tx, parents map[chainhash.Hash]*meta.Data) map[utxostore.Outpoint]utxostore.ParentOutput {
	if parents == nil {
		return nil
	}

	answers := make(map[utxostore.Outpoint]utxostore.ParentOutput, len(tx.Inputs))

	for _, in := range tx.Inputs {
		parent, ok := parents[*in.PreviousTxIDChainHash()]
		if !ok {
			continue
		}

		vout := in.PreviousTxOutIndex
		answer := utxostore.ParentOutput{Status: utxostore.ParentOutputNoSuchIndex, LanePosition: parent.LanePosition, IsCoinbase: parent.IsCoinbase}

		if parent.Tx != nil && int(vout) < len(parent.Tx.Outputs) && parent.Tx.Outputs[vout] != nil {
			answer.Status = utxostore.ParentOutputNotMined
			answer.Satoshis = parent.Tx.Outputs[vout].Satoshis
			answer.LockingScript = parent.Tx.Outputs[vout].LockingScript

			for i, height := range parent.BlockHeights {
				if i == 0 || height < answer.Height {
					answer.Height = height
				}

				answer.Status = utxostore.ParentOutputMined
			}
		}

		answers[utxostore.Outpoint{TxID: *in.PreviousTxIDChainHash(), Vout: vout}] = answer
	}

	return answers
}
