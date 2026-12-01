package aerospike_test

import (
	"fmt"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// TestGetOutputsProjection pins the narrow previous-output projection the
// validator uses to re-extend transactions (GHSA-v76m-6vc7-g7c7).
//
// For an inline parent, fields.Outputs skips the inputs bin. Externally stored
// parents have no outputs bin, so this projection rebuilds their outputs from the
// blob and drops the inputs.
//
// Fails before the fix: the Get switch had no fields.Outputs case, so the bin
// was fetched as a dependency of fields.Tx but never decoded on its own, and
// Data.Tx came back nil.
func TestGetOutputsProjection(t *testing.T) {
	t.Parallel()

	fx := newTxFixtures(t)

	tSettings := test.CreateBaseTestSettings(t)
	logger := ulogger.NewErrorTestLogger(t)

	_, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	defer deferFn()

	_, err := store.Create(ctx, fx.tx, 0)
	require.NoError(t, err)

	resp, err := store.Get(ctx, fx.tx.TxIDChainHash(), fields.Outputs)
	require.NoError(t, err)
	require.NotNil(t, resp.Tx, "fields.Outputs must decode into Data.Tx, as fields.Inputs does")
	require.Len(t, resp.Tx.Outputs, len(fx.tx.Outputs))

	for i, want := range fx.tx.Outputs {
		require.NotNil(t, resp.Tx.Outputs[i], "output %d must be decoded", i)
		require.Equal(t, want.Satoshis, resp.Tx.Outputs[i].Satoshis, "output %d satoshis", i)
		require.Equal(t, []byte(*want.LockingScript), []byte(*resp.Tx.Outputs[i].LockingScript), "output %d script", i)
	}

	// The point of the projection: the inputs bin is not fetched. An externally
	// stored parent has no outputs bin at all, so it rebuilds the outputs from the
	// blob instead and drops the inputs; see the external case below.
	require.Empty(t, resp.Tx.Inputs, "fields.Outputs must not pull the inputs bin for an inline parent")
}

// TestGetOutputsProjection_ExternalParent: an external parent's fields.Outputs read keeps every
// spendable output but drops the inputs and an OP_FALSE OP_RETURN payload, which the level prefetch
// would otherwise hold whole (mainnet block 706,729: 54 GB); fields.Tx takes the full-transaction read.
func TestGetOutputsProjection_ExternalParent(t *testing.T) {
	t.Parallel()

	tSettings := test.CreateBaseTestSettings(t)
	// Small batch size so a modest fixture spills past one record, which is what
	// makes create.go store it externally.
	tSettings.UtxoStore.UtxoBatchSize = 2

	logger := ulogger.NewErrorTestLogger(t)

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	defer deferFn()

	// More outputs than UtxoBatchSize => multiple records => external. Output 0 is a
	// data carrier, the shape of the Metanet parents that block 706,729 spends.
	bigTx := createTransactionWithOutputs(tSettings.UtxoStore.UtxoBatchSize + 1)
	dataCarrier := bscript.Script(append([]byte{bscript.OpFALSE, bscript.OpRETURN, bscript.OpPUSHDATA2, 0x00, 0x80}, make([]byte, 0x8000)...))
	bigTx.Outputs = append([]*bt.Output{{Satoshis: 0, LockingScript: &dataCarrier}}, bigTx.Outputs...)

	_, err := store.Create(ctx, bigTx, 0)
	require.NoError(t, err)

	requireSpendableOutputsOnly := func(t *testing.T, got *bt.Tx) {
		t.Helper()
		require.NotNil(t, got, "an external parent must still resolve its outputs")
		require.Len(t, got.Outputs, len(bigTx.Outputs), "output indexes must line up with the parent's")
		require.Nil(t, got.Outputs[0], "the OP_FALSE OP_RETURN payload must not be kept")
		require.Empty(t, got.Inputs, "an outputs-only read must not keep the parent's inputs")

		for i, want := range bigTx.Outputs[1:] {
			require.NotNil(t, got.Outputs[i+1], "output %d must be decoded", i+1)
			require.Equal(t, want.Satoshis, got.Outputs[i+1].Satoshis, "output %d satoshis", i+1)
			require.Equal(t, []byte(*want.LockingScript), []byte(*got.Outputs[i+1].LockingScript), "output %d script", i+1)
		}
	}

	t.Run("Get", func(t *testing.T) {
		resp, err := store.Get(ctx, bigTx.TxIDChainHash(), fields.Outputs)
		require.NoError(t, err)
		requireSpendableOutputsOnly(t, resp.Tx)
	})

	t.Run("BatchDecorate with the prefetch fields", func(t *testing.T) {
		items := []*utxo.UnresolvedMetaData{{Hash: *bigTx.TxIDChainHash()}}
		require.NoError(t, store.BatchDecorate(ctx, items, fields.BlockIDs, fields.BlockHeights, fields.Outputs))
		require.NoError(t, items[0].Err)
		requireSpendableOutputsOnly(t, items[0].Data.Tx)
	})

	// A read naming fields.Tx, or fields.Inputs with fields.Outputs, takes the full
	// transaction read. fields.Inputs alone does not fetch the external bin.
	for _, requested := range [][]fields.FieldName{{fields.Tx}, {fields.Inputs, fields.Outputs}} {
		t.Run(fmt.Sprintf("%v keeps the full body", requested), func(t *testing.T) {
			items := []*utxo.UnresolvedMetaData{{Hash: *bigTx.TxIDChainHash()}}
			require.NoError(t, store.BatchDecorate(ctx, items, requested...))
			require.NoError(t, items[0].Err)

			got := items[0].Data.Tx
			require.NotNil(t, got)
			require.Len(t, got.Inputs, len(bigTx.Inputs))
			require.Equal(t, bigTx.Inputs[0].PreviousTxIDChainHash(), got.Inputs[0].PreviousTxIDChainHash())
			require.Equal(t, bigTx.Inputs[0].PreviousTxSatoshis, got.Inputs[0].PreviousTxSatoshis)
			require.Equal(t, []byte(*bigTx.Inputs[0].PreviousTxScript), []byte(*got.Inputs[0].PreviousTxScript))
			require.NotNil(t, got.Outputs[0])
			require.Equal(t, []byte(dataCarrier), []byte(*got.Outputs[0].LockingScript))
		})
	}

	// The era comes from the parent's mined height: a bare OP_RETURN is unspendable
	// before Genesis and spendable after it.
	genesis := tSettings.ChainCfgParams.GenesisActivationHeight
	for _, era := range []struct {
		name        string
		minedHeight uint32
		keepBare    bool
	}{
		{"mined before Genesis drops a bare OP_RETURN", genesis - 1, false},
		{"mined after Genesis keeps a bare OP_RETURN", genesis + 1, true},
	} {
		t.Run(era.name, func(t *testing.T) {
			parent := createTransactionWithOutputs(tSettings.UtxoStore.UtxoBatchSize + 1)
			bare := bscript.Script(append([]byte{bscript.OpRETURN}, []byte(era.name)...))
			parent.Outputs = append([]*bt.Output{{Satoshis: 0, LockingScript: &bare}}, parent.Outputs...)

			_, err := store.Create(ctx, parent, era.minedHeight, utxo.WithMinedBlockInfo(
				utxo.MinedBlockInfo{BlockID: 1, BlockHeight: era.minedHeight, SubtreeIdx: 0, OnLongestChain: true}))
			require.NoError(t, err)

			items := []*utxo.UnresolvedMetaData{{Hash: *parent.TxIDChainHash()}}
			require.NoError(t, store.BatchDecorate(ctx, items, fields.BlockIDs, fields.BlockHeights, fields.Outputs))
			require.NoError(t, items[0].Err)
			require.Len(t, items[0].Data.Tx.Outputs, len(parent.Outputs))

			if era.keepBare {
				require.NotNil(t, items[0].Data.Tx.Outputs[0])
				require.Equal(t, []byte(bare), []byte(*items[0].Data.Tx.Outputs[0].LockingScript))
			} else {
				require.Nil(t, items[0].Data.Tx.Outputs[0])
			}
		})
	}

	// The outpoint cache holds one copy per era, whichever era is read first, and a read
	// that asks for no heights takes the post-Genesis copy.
	for _, tc := range []struct {
		name  string
		reads []uint32 // creation heights, in read order; 0 reads through Get without heights
		kept  []bool   // whether the bare OP_RETURN survives each read
	}{
		{"pre-Genesis read first, then post-Genesis", []uint32{genesis - 1, genesis + 1}, []bool{false, true}},
		{"post-Genesis read first, then pre-Genesis", []uint32{genesis + 1, genesis - 1}, []bool{true, false}},
		{"a read without heights keeps the bare OP_RETURN", []uint32{0}, []bool{true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := createTransactionWithOutputs(tSettings.UtxoStore.UtxoBatchSize + 1)
			bare := bscript.Script(append([]byte{bscript.OpRETURN}, []byte(tc.name)...))
			parent.Outputs = append([]*bt.Output{{Satoshis: 0, LockingScript: &bare}}, parent.Outputs...)

			_, err := store.Create(ctx, parent, genesis-1, utxo.WithMinedBlockInfo(
				utxo.MinedBlockInfo{BlockID: 1, BlockHeight: genesis - 1, SubtreeIdx: 0, OnLongestChain: true}))
			require.NoError(t, err)

			for i, height := range tc.reads {
				var got *bt.Tx

				if height == 0 {
					resp, err := store.Get(ctx, parent.TxIDChainHash(), fields.Outputs)
					require.NoError(t, err)
					got = resp.Tx
				} else {
					got, err = store.GetOutpointsFromExternalStore(ctx, *parent.TxIDChainHash(), height)
					require.NoError(t, err)
				}

				require.Equal(t, tc.kept[i], got.Outputs[0] != nil, "read %d at height %d", i, height)
			}
		})
	}

	// Heights asked for but missing or malformed fail the read before any post-Genesis
	// fallback is cached for the parent.
	for _, broken := range []struct {
		name  string
		value aerospike.Value
	}{
		{"a malformed heights bin fails the read and caches no fallback", aerospike.NewListValue([]interface{}{"bad"})},
		{"a missing heights bin fails the read and caches no fallback", aerospike.NewNullValue()},
	} {
		t.Run(broken.name, func(t *testing.T) {
			parent := createTransactionWithOutputs(tSettings.UtxoStore.UtxoBatchSize + 1)
			bare := bscript.Script(append([]byte{bscript.OpRETURN}, []byte(broken.name)...))
			parent.Outputs = append([]*bt.Output{{Satoshis: 0, LockingScript: &bare}}, parent.Outputs...)

			_, err := store.Create(ctx, parent, genesis-1, utxo.WithMinedBlockInfo(
				utxo.MinedBlockInfo{BlockID: 1, BlockHeight: genesis - 1, SubtreeIdx: 0, OnLongestChain: true}))
			require.NoError(t, err)

			hash := parent.TxIDChainHash()
			key, aErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), hash[:])
			require.Nil(t, aErr)
			require.Nil(t, client.PutBins(nil, key, aerospike.NewBin(fields.BlockHeights.String(), broken.value)))

			items := []*utxo.UnresolvedMetaData{{Hash: *hash}}
			require.NoError(t, store.BatchDecorate(ctx, items, fields.BlockIDs, fields.BlockHeights, fields.Outputs))
			require.Error(t, items[0].Err)

			// A post-Genesis fallback cached by the failed read would keep the bare OP_RETURN here.
			got, err := store.GetOutpointsFromExternalStore(ctx, *hash, genesis-1)
			require.NoError(t, err)
			require.Nil(t, got.Outputs[0])
		})
	}
}

// Both requested field orders must retain both projections of an inline parent.
func TestGetOutputsProjection_WithInputs(t *testing.T) {
	t.Parallel()

	fx := newTxFixtures(t)

	settings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, settings, ulogger.NewErrorTestLogger(t))
	defer cleanup()
	_, err := store.Create(ctx, fx.tx, 0)
	require.NoError(t, err)
	for _, order := range [][]fields.FieldName{{fields.Inputs, fields.Outputs}, {fields.Outputs, fields.Inputs}} {
		t.Run(order[0].String()+"_first", func(t *testing.T) {
			items := []*utxo.UnresolvedMetaData{{Hash: *fx.tx.TxIDChainHash(), Fields: order}}
			require.NoError(t, store.BatchDecorate(ctx, items))
			require.NoError(t, items[0].Err)
			got := items[0].Data.Tx
			require.NotNil(t, got)
			require.Len(t, got.Inputs, len(fx.tx.Inputs))
			require.Len(t, got.Outputs, len(fx.tx.Outputs))
			for i, want := range fx.tx.Inputs {
				require.Equal(t, want.PreviousTxIDChainHash(), got.Inputs[i].PreviousTxIDChainHash())
				require.Equal(t, want.PreviousTxOutIndex, got.Inputs[i].PreviousTxOutIndex)
				require.Equal(t, want.PreviousTxSatoshis, got.Inputs[i].PreviousTxSatoshis)
				require.Equal(t, *want.UnlockingScript, *got.Inputs[i].UnlockingScript)
				require.Equal(t, *want.PreviousTxScript, *got.Inputs[i].PreviousTxScript)
			}
			for i, want := range fx.tx.Outputs {
				require.Equal(t, want.Satoshis, got.Outputs[i].Satoshis)
				require.Equal(t, *want.LockingScript, *got.Outputs[i].LockingScript)
			}
		})
	}
}
