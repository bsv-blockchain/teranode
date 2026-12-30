package aerospike

import (
	"context"
	"fmt"
	"io"
	"slices"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// trimTestCheckpoint is the highest checkpoint the trim tests give the store, and
// trimTestGenesis its Genesis activation height.
const (
	trimTestCheckpoint = 1000
	trimTestGenesis    = 300
)

// trimTestCheckpoints is the network's checkpoint list, all of it on the stored chain.
var trimTestCheckpoints = []chaincfg.Checkpoint{{Height: trimTestCheckpoint, Hash: &chainhash.Hash{}}}

// newTrimTestStore is a store on the shared server whose network has one checkpoint at
// trimTestCheckpoint, with utxostore_trimExternalBelowCheckpoint set to trimAtCreate.
func newTrimTestStore(t *testing.T, trimAtCreate bool, adjust ...func(*settings.Settings)) *Store {
	t.Helper()

	// Set before New: the store starts goroutines that read its settings.
	tSettings := test.CreateBaseTestSettings(t)
	params := *tSettings.ChainCfgParams
	params.Checkpoints = trimTestCheckpoints
	params.GenesisActivationHeight = trimTestGenesis
	tSettings.ChainCfgParams = &params
	tSettings.UtxoStore.TrimExternalBelowCheckpoint = trimAtCreate

	for _, apply := range adjust {
		apply(tSettings)
	}

	// A directory of its own: lock times restart with each test process, so txids repeat across runs.
	store, _ := newSharedTestStore(t, ulogger.NewErrorTestLogger(t), tSettings, "&externalStore=file://"+t.TempDir()+"&block_retention=100")

	return store
}

// trimOutput is one output of a test transaction.
type trimOutput int

const (
	dataOutput   trimOutput = iota // 40 KB OP_FALSE OP_RETURN: never spendable
	payOutput                      // pay to address: always spendable
	bareOPReturn                   // OP_RETURN: spendable only from Genesis on
	bigSpendable                   // 40 KB push, OP_DROP, OP_TRUE: spendable and as large as a data output
)

// trimLayout is a transaction shape and the outputs a trimmed file keeps at a height.
type trimLayout struct {
	name    string
	outputs []trimOutput
	height  uint32
	kept    []int
	pageOf  int // utxoBatchSize to force page records; 0 keeps the default
}

var trimLayouts = []trimLayout{
	{"data first, then spendable outputs", []trimOutput{dataOutput, payOutput, payOutput, bareOPReturn}, 500, []int{1, 2, 3}, 0},
	{"data output last, mined at the checkpoint", []trimOutput{payOutput, dataOutput}, trimTestCheckpoint, []int{0}, 0},
	{"no spendable output", []trimOutput{dataOutput}, 500, nil, 0},
	{"before Genesis a bare OP_RETURN is not kept", []trimOutput{dataOutput, payOutput, bareOPReturn}, 200, []int{1}, 0},
	{"paged record", []trimOutput{dataOutput, payOutput, payOutput, bareOPReturn}, 500, []int{1, 2, 3}, 2},
}

// largeTx builds a transaction with the given outputs. Each layout has a data output, so the
// transaction is over MaxTxSizeInStoreInBytes and stored externally.
func largeTx(t *testing.T, outputs []trimOutput) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	tx.LockTime = NextUniqueLockTime()

	require.NoError(t, tx.From("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 0, "76a914000000000000000000000000000000000000000088ac", 100000))

	for i, kind := range outputs {
		switch kind {
		case dataOutput:
			require.NoError(t, tx.AddOpReturnOutput(make([]byte, 40*1024)))
		case payOutput:
			require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", uint64(1000+i)))
		case bareOPReturn:
			tx.AddOutput(&bt.Output{Satoshis: 0, LockingScript: bscript.NewFromBytes([]byte{bscript.OpRETURN, 0x01, 0x07})})
		case bigSpendable:
			script := &bscript.Script{}
			require.NoError(t, script.AppendPushData(make([]byte, 40*1024)))
			require.NoError(t, script.AppendOpcodes(bscript.OpDROP, bscript.OpTRUE))
			tx.AddOutput(&bt.Output{Satoshis: 1, LockingScript: script})
		}
	}

	return tx
}

// largeCoinbase is largeTx with its one input replaced by a coinbase input.
func largeCoinbase(t *testing.T, outputs []trimOutput) *bt.Tx {
	t.Helper()

	tx := largeTx(t, outputs)
	input := &bt.Input{PreviousTxOutIndex: 0xffffffff, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x03, 0x01, 0x02, 0x03})}
	require.NoError(t, input.PreviousTxIDAdd(&chainhash.Hash{}))
	tx.Inputs = []*bt.Input{input}
	require.True(t, tx.IsCoinbase())

	return tx
}

func requireExternalFiles(t *testing.T, store *Store, hash *chainhash.Hash, wantTx, wantOutputs bool) {
	t.Helper()

	ctx := context.Background()

	txExists, err := store.externalStore.Exists(ctx, hash[:], fileformat.FileTypeTx)
	require.NoError(t, err)
	require.Equal(t, wantTx, txExists, ".tx present")

	outputsExist, err := store.externalStore.Exists(ctx, hash[:], fileformat.FileTypeOutputs)
	require.NoError(t, err)
	require.Equal(t, wantOutputs, outputsExist, ".outputs present")
}

// requireTrimmedShape checks what readers get from a trimmed transaction: the spend path's parent
// outputs hold exactly the kept outputs, sized to the highest kept index as for a seeded record,
// and fields.Tx has no inputs.
func requireTrimmedShape(t *testing.T, store *Store, tx *bt.Tx, height uint32, kept []int) {
	t.Helper()

	ctx := context.Background()
	hash := tx.TxIDChainHash()

	parent, err := store.ExternalParentOutputsForTest(ctx, *hash, height)
	require.NoError(t, err)

	wantLen := 1 // an outputs file with nothing in it still reads as one empty slot
	if len(kept) > 0 {
		wantLen = kept[len(kept)-1] + 1
	}

	require.Len(t, parent.Outputs, wantLen)

	keptSet := make(map[int]bool, len(kept))
	for _, i := range kept {
		keptSet[i] = true
	}

	for i := range tx.Outputs {
		if !keptSet[i] {
			require.True(t, i >= len(parent.Outputs) || parent.Outputs[i] == nil, "output %d is not kept", i)
			continue
		}

		require.NotNil(t, parent.Outputs[i], "output %d", i)
		require.Equal(t, tx.Outputs[i].Satoshis, parent.Outputs[i].Satoshis)
		require.Equal(t, *tx.Outputs[i].LockingScript, *parent.Outputs[i].LockingScript)
	}

	// The file records the transaction's creation height and whether it is a coinbase.
	blob, err := store.externalStore.Get(ctx, hash[:], fileformat.FileTypeOutputs)
	require.NoError(t, err)

	wrapper, err := utxopersister.NewUTXOWrapperFromBytes(blob)
	require.NoError(t, err)
	require.Equal(t, height, wrapper.Height)
	require.Equal(t, tx.IsCoinbase(), wrapper.Coinbase)

	// The spend path: a kept output answers as mined, any other index as no such output.
	outpoints := make([]utxo.Outpoint, len(tx.Outputs)+1)
	for i := range outpoints {
		outpoints[i] = utxo.Outpoint{TxID: *hash, Vout: uint32(i)} // nolint:gosec
	}

	answers, err := store.ParentOutputsForValidation(ctx, outpoints)
	require.NoError(t, err)

	for i, answer := range answers {
		if !keptSet[i] {
			require.Equal(t, utxo.ParentOutputNoSuchIndex, answer.Status, "output %d", i)
			continue
		}

		require.Equal(t, utxo.ParentOutputMined, answer.Status, "output %d", i)
		require.Equal(t, tx.Outputs[i].Satoshis, answer.Satoshis)
		require.Equal(t, *tx.Outputs[i].LockingScript, *answer.LockingScript)
	}

	data, err := store.Get(ctx, hash, fields.Tx)
	require.NoError(t, err)
	require.NotNil(t, data.Tx)
	require.Empty(t, data.Tx.Inputs, "a trimmed transaction keeps no inputs")
	require.False(t, data.TxIsSerializable())

	_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*hash}, true)
	require.ErrorIs(t, err, errors.ErrProcessing, "a trimmed transaction cannot be marked conflicting")

	metadata := &meta.Data{}
	require.NoError(t, store.GetMeta(ctx, hash, metadata))

	inpointsOnly, err := store.Get(ctx, hash, fields.TxInpoints)
	require.NoError(t, err)

	bins := rawBins(t, store, hash)
	if len(tx.Inputs) > store.trimInputLimit() {
		require.True(t, bodyNotRetained(bins), "past the reference limit: no inputs bin, and the marker")
		require.Empty(t, metadata.TxInpoints.GetParentTxHashes(), "past the reference limit the parents are not kept")
		require.Empty(t, inpointsOnly.TxInpoints.GetParentTxHashes())

		return
	}

	require.Nil(t, bins[binBodySkipped], "within the reference limit there is no marker")

	wantInpoints, err := subtree.NewTxInpointsFromTx(tx)
	require.NoError(t, err)
	require.Equal(t, wantInpoints.GetTxInpoints(), metadata.TxInpoints.GetTxInpoints(), "trimmed metadata keeps the parents needed by DAH grace")
	require.Equal(t, wantInpoints.GetTxInpoints(), inpointsOnly.TxInpoints.GetTxInpoints())
}

func createMined(t *testing.T, store *Store, outputs []trimOutput, height uint32) *bt.Tx {
	t.Helper()

	tx := largeTx(t, outputs)
	_, err := store.Create(context.Background(), tx, height, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: height}), utxo.WithCheckpointProven())
	require.NoError(t, err)

	return tx
}

// TestTrimExternalAtCreate pins which large creates keep only spendable outputs (the setting on,
// a block attached, at or below the highest checkpoint) and what they keep.
// trimGuardCases are stores on which neither create nor the converter trims a transaction whose
// data output is first and payment second, mined below the checkpoint.
var trimGuardCases = []struct {
	name    string
	adjust  []func(*settings.Settings)
	bound   uint64
	outcome TrimExternalOutcome
}{
	{"catch-up checkpoint override set", []func(*settings.Settings){func(s *settings.Settings) {
		s.BlockValidation.CatchupCheckpointHash = "00"
		s.BlockValidation.CatchupCheckpointHeight = 5
	}}, 0, TrimExternalOverridden},
	{"a kept output index at the reader bound", nil, 1, TrimExternalBeyondReadBound},
}

func TestTrimExternalAtCreate(t *testing.T) {
	t.Parallel()

	// Limit 1: the transaction's one input is exactly at the limit and keeps its reference.
	// Limit 0: past it, the record gets the marker instead.
	for _, layout := range trimLayouts {
		for _, limit := range []int{1, -1} {
			t.Run(fmt.Sprintf("trims: %s, input limit %d", layout.name, max(limit, 0)), func(t *testing.T) {
				store := newTrimTestStore(t, true)
				store.trimInputLimitForTest = limit
				if layout.pageOf > 0 {
					store.utxoBatchSize = layout.pageOf
				}

				tx := createMined(t, store, layout.outputs, layout.height)

				requireExternalFiles(t, store, tx.TxIDChainHash(), false, true)
				requireTrimmedShape(t, store, tx, layout.height, layout.kept)
			})
		}
	}

	// A creating record's inputs are not spent yet, and the roll-forward that completes it reads its
	// body back, so it keeps .tx. A data output before a spendable one would read back as a nil slot.
	t.Run("keeps .tx for a creating record", func(t *testing.T) {
		store := newTrimTestStore(t, true)
		tx := largeTx(t, []trimOutput{dataOutput, payOutput})

		_, err := store.Create(context.Background(), tx, 500, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 500}), utxo.WithCheckpointProven(), utxo.WithCreating(true))
		require.NoError(t, err)

		requireExternalFiles(t, store, tx.TxIDChainHash(), true, false)

		readBack, err := store.Get(context.Background(), tx.TxIDChainHash(), fields.Tx)
		require.NoError(t, err)
		require.Equal(t, tx.TxIDChainHash().String(), readBack.Tx.TxIDChainHash().String(), "the roll-forward finds the record by the hash of what it reads")
		require.Len(t, readBack.Tx.Inputs, len(tx.Inputs))
	})

	// The real limit: 1,024 inputs keep their references, 1,025 get the marker.
	for _, inputs := range []int{maxTrimmedInputReferences, maxTrimmedInputReferences + 1} {
		t.Run(fmt.Sprintf("trims: %d inputs", inputs), func(t *testing.T) {
			store := newTrimTestStore(t, true)
			tx := largeTx(t, []trimOutput{dataOutput, payOutput})

			for i := 1; i < inputs; i++ {
				require.NoError(t, tx.From(fmt.Sprintf("%064x", i), 0, "76a914000000000000000000000000000000000000000088ac", 100000))
			}

			_, err := store.Create(context.Background(), tx, 500, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 500}), utxo.WithCheckpointProven())
			require.NoError(t, err)

			requireExternalFiles(t, store, tx.TxIDChainHash(), false, true)
			requireTrimmedShape(t, store, tx, 500, []int{1})
		})
	}

	// Past the reference limit the checkpoint bound is unchanged: at the checkpoint the record
	// gets the marker, one block above it keeps .tx.
	for _, height := range []uint32{trimTestCheckpoint, trimTestCheckpoint + 1} {
		t.Run(fmt.Sprintf("input limit 0, mined at %d", height), func(t *testing.T) {
			store := newTrimTestStore(t, true)
			store.trimInputLimitForTest = -1
			tx := createMined(t, store, []trimOutput{payOutput, dataOutput}, height)

			trimmed := height <= trimTestCheckpoint
			requireExternalFiles(t, store, tx.TxIDChainHash(), !trimmed, trimmed)

			if trimmed {
				requireTrimmedShape(t, store, tx, height, []int{0})
			} else {
				require.Nil(t, rawBins(t, store, tx.TxIDChainHash())[binBodySkipped])
			}
		})
	}

	// A file a UTXO snapshot seed left holds only the outputs unspent at the snapshot; readers do
	// not re-hash .outputs, so the create must replace it. Both write sites: one record and pages.
	for _, layout := range []trimLayout{trimLayouts[0], trimLayouts[4]} {
		t.Run("trims: replaces an .outputs file already there, "+layout.name, func(t *testing.T) {
			store := newTrimTestStore(t, true)
			store.trimInputLimitForTest = 1
			if layout.pageOf > 0 {
				store.utxoBatchSize = layout.pageOf
			}

			tx := largeTx(t, layout.outputs)
			stale := utxopersister.UTXOWrapper{TxID: *tx.TxIDChainHash(), Height: layout.height}
			require.NoError(t, store.externalStore.Set(context.Background(), tx.TxIDChainHash()[:], fileformat.FileTypeOutputs, stale.Bytes()))

			_, err := store.Create(context.Background(), tx, layout.height, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: layout.height}), utxo.WithCheckpointProven())
			require.NoError(t, err)

			requireExternalFiles(t, store, tx.TxIDChainHash(), false, true)
			requireTrimmedShape(t, store, tx, layout.height, layout.kept)
		})

		// A create without inputs, as the seeder writes, must leave an .outputs file already there as it is.
		t.Run("keeps an .outputs file already there for a create without inputs, "+layout.name, func(t *testing.T) {
			store := newTrimTestStore(t, true)
			if layout.pageOf > 0 {
				store.utxoBatchSize = layout.pageOf
			}

			tx := largeTx(t, layout.outputs)
			tx.Inputs = nil
			kept := utxopersister.UTXOWrapper{TxID: *tx.TxIDChainHash(), Height: layout.height}
			require.NoError(t, store.externalStore.Set(context.Background(), tx.TxIDChainHash()[:], fileformat.FileTypeOutputs, kept.Bytes()))

			_, err := store.Create(context.Background(), tx, layout.height)
			require.NoError(t, err)

			got, err := store.externalStore.Get(context.Background(), tx.TxIDChainHash()[:], fileformat.FileTypeOutputs)
			require.NoError(t, err)
			require.Equal(t, kept.Bytes(), got)
		})
	}

	keeps := []struct {
		name        string
		setting     bool
		mined       bool
		conflicting bool
		unproven    bool
		height      uint32
	}{
		{"setting on, mined above the checkpoint", true, true, false, false, trimTestCheckpoint + 1},
		{"setting on, unmined", true, false, false, false, 500},
		{"setting off, mined below the checkpoint", false, true, false, false, 500},
		{"setting on, conflicting, mined below the checkpoint", true, true, true, false, 500},
		{"setting on, mined below the checkpoint on a block not proven on the checkpointed chain", true, true, false, true, 500},
	}

	for _, tc := range keeps {
		t.Run("keeps .tx: "+tc.name, func(t *testing.T) {
			store := newTrimTestStore(t, tc.setting)
			tx := largeTx(t, trimLayouts[0].outputs)

			var opts []utxo.CreateOption
			if tc.mined {
				opts = append(opts, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: tc.height}))
			}

			if tc.conflicting {
				opts = append(opts, utxo.WithConflicting(true))
			}

			if !tc.unproven {
				opts = append(opts, utxo.WithCheckpointProven())
			}

			_, err := store.Create(context.Background(), tx, tc.height, opts...)
			require.NoError(t, err)

			requireExternalFiles(t, store, tx.TxIDChainHash(), true, false)
		})
	}

	for _, tc := range trimGuardCases {
		t.Run("keeps .tx: "+tc.name, func(t *testing.T) {
			store := newTrimTestStore(t, true, tc.adjust...)
			store.trimOutputBoundForTest = tc.bound
			tx := createMined(t, store, []trimOutput{dataOutput, payOutput}, 500)

			requireExternalFiles(t, store, tx.TxIDChainHash(), true, false)
		})
	}

	t.Run("keeps .tx: no checkpoints, mined at height 0", func(t *testing.T) {
		store := newTrimTestStore(t, true, func(s *settings.Settings) { s.ChainCfgParams.Checkpoints = nil })
		tx := createMined(t, store, []trimOutput{dataOutput, payOutput}, 0)

		requireExternalFiles(t, store, tx.TxIDChainHash(), true, false)
	})

	t.Run("trims: a coinbase keeps its coinbase flag", func(t *testing.T) {
		store := newTrimTestStore(t, true)
		tx := largeCoinbase(t, []trimOutput{dataOutput, payOutput})
		_, err := store.Create(context.Background(), tx, 500, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 500}), utxo.WithCheckpointProven())
		require.NoError(t, err)

		requireExternalFiles(t, store, tx.TxIDChainHash(), false, true)
		requireTrimmedShape(t, store, tx, 500, []int{1})
	})

	t.Run("keeps .tx: the spendable outputs are not smaller", func(t *testing.T) {
		store := newTrimTestStore(t, true)
		tx := createMined(t, store, []trimOutput{bigSpendable, payOutput}, 500)

		requireExternalFiles(t, store, tx.TxIDChainHash(), true, false)
	})

	t.Run("keeps .tx: at the checkpoint, but also on a block above it", func(t *testing.T) {
		store := newTrimTestStore(t, true)
		tx := largeTx(t, trimLayouts[0].outputs)

		_, err := store.Create(context.Background(), tx, trimTestCheckpoint, utxo.WithMinedBlockInfo(
			utxo.MinedBlockInfo{BlockID: 7, BlockHeight: trimTestCheckpoint},
			utxo.MinedBlockInfo{BlockID: 8, BlockHeight: trimTestCheckpoint + 1},
		), utxo.WithCheckpointProven())
		require.NoError(t, err)

		requireExternalFiles(t, store, tx.TxIDChainHash(), true, false)
	})

	// Quick validation writes a block as a SpendAndCreateMulti list; the proof must reach each
	// transaction's create, which WithBelowCheckpoint does not.
	for _, proven := range []bool{true, false} {
		t.Run(fmt.Sprintf("list write, proven %v", proven), func(t *testing.T) {
			store := newTrimTestStore(t, true)

			parent := bt.NewTx()
			parent.LockTime = NextUniqueLockTime()
			require.NoError(t, parent.From("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", 0, "76a914000000000000000000000000000000000000000088ac", 100000))
			require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 90000))
			_, _, err := store.SpendAndCreate(context.Background(), parent, 400, utxo.WithCreateOnly())
			require.NoError(t, err)

			child := largeTx(t, []trimOutput{dataOutput, payOutput})
			child.Inputs = nil
			require.NoError(t, child.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), 90000))

			opts := []utxo.CreateOption{utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 500}), utxo.WithBelowCheckpoint()}
			if proven {
				opts = append(opts, utxo.WithCheckpointProven())
			}

			results, err := store.SpendAndCreateMulti(context.Background(), []*bt.Tx{child}, 500, opts...)
			require.NoError(t, err)
			require.Len(t, results, 1)
			require.NoError(t, results[0].Err)

			requireExternalFiles(t, store, child.TxIDChainHash(), !proven, proven)
		})
	}
}

// TestTrimExternalTx converts a .tx written before the setting was on to what the setting writes,
// and refuses the records it must leave alone.
func TestTrimExternalTx(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	for _, layout := range trimLayouts {
		for _, limit := range []int{1, -1} {
			t.Run(fmt.Sprintf("converts: %s, input limit %d", layout.name, max(limit, 0)), func(t *testing.T) {
				store := newTrimTestStore(t, false)
				store.trimInputLimitForTest = limit
				if layout.pageOf > 0 {
					store.utxoBatchSize = layout.pageOf
				}

				tx := createMined(t, store, layout.outputs, layout.height)
				hash := tx.TxIDChainHash()
				requireExternalFiles(t, store, hash, true, false)

				outcome, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, true)
				require.NoError(t, err)
				require.Equal(t, TrimExternalWouldTrim, outcome)
				requireExternalFiles(t, store, hash, true, false)

				writes := &optionsRecordingStore{Store: store.externalStore}
				writes.beforeDel = func(fileType fileformat.FileType) {
					key, keyErr := aerospike.NewKey(store.namespace, store.setName, hash[:])
					require.NoError(t, keyErr)

					rec, aErr := store.client.Get(util.GetAerospikeReadPolicy(store.settings), key, fields.Inputs.String(), binBodySkipped)
					require.NoError(t, aErr)
					require.True(t, rec.Bins[fields.Inputs.String()] != nil || rec.Bins[binBodySkipped] != nil,
						"parent references or the marker are stored before %s is deleted", fileType)
				}
				store.externalStore = writes

				outcome, err = store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
				require.NoError(t, err)
				require.Equal(t, TrimExternalTrimmed, outcome)
				requireExternalFiles(t, store, hash, false, true)
				requireTrimmedShape(t, store, tx, layout.height, layout.kept)
				require.Len(t, writes.sets, 1)
				require.True(t, writes.sets[0].RequireDurable, ".outputs is written durably before .tx goes")
				require.True(t, writes.sets[0].AllowOverwrite, "an .outputs file left by an earlier run is replaced")
				require.Zero(t, writes.sets[0].DAH, ".outputs lives as long as the record")
				require.Equal(t, fileformat.FormatVersion2, writes.sets[0].FormatVersion, ".outputs carries an output index")
				requireCallOrder(t, writes.calls, "set "+fileformat.FileTypeOutputs.String(), "get "+fileformat.FileTypeOutputs.String(), "del "+fileformat.FileTypeTx.String())

				outcome, err = store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
				require.NoError(t, err)
				require.Equal(t, TrimExternalAlreadyTrimmed, outcome)
			})
		}
	}

	// Past the reference limit the checkpoint bound is unchanged: at the checkpoint the converter
	// writes the marker, one block above it keeps .tx.
	for _, height := range []uint32{trimTestCheckpoint, trimTestCheckpoint + 1} {
		t.Run(fmt.Sprintf("input limit 0, mined at %d", height), func(t *testing.T) {
			store := newTrimTestStore(t, false)
			store.trimInputLimitForTest = -1
			tx := createMined(t, store, []trimOutput{payOutput, dataOutput}, height)
			hash := tx.TxIDChainHash()

			outcome, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
			require.NoError(t, err)

			if height > trimTestCheckpoint {
				require.Equal(t, TrimExternalAboveCheckpoint, outcome)
				requireExternalFiles(t, store, hash, true, false)
				require.Nil(t, rawBins(t, store, hash)[binBodySkipped])

				return
			}

			require.Equal(t, TrimExternalTrimmed, outcome)
			requireExternalFiles(t, store, hash, false, true)
			requireTrimmedShape(t, store, tx, height, []int{0})
		})
	}

	for _, tc := range trimGuardCases {
		t.Run("keeps .tx: "+tc.name, func(t *testing.T) {
			store := newTrimTestStore(t, false, tc.adjust...)
			store.trimOutputBoundForTest = tc.bound
			tx := createMined(t, store, []trimOutput{dataOutput, payOutput}, 500)
			hash := tx.TxIDChainHash()

			outcome, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
			require.NoError(t, err)
			require.Equal(t, tc.outcome, outcome)
			requireExternalFiles(t, store, hash, true, false)
		})
	}

	t.Run("keeps .tx when an output does not match the record", func(t *testing.T) {
		store := newTrimTestStore(t, false)
		tx := createMined(t, store, trimLayouts[0].outputs, 500)
		hash := tx.TxIDChainHash()

		key, keyErr := aerospike.NewKey(store.namespace, store.setName, hash[:])
		require.NoError(t, keyErr)

		rec, aErr := store.client.Get(util.GetAerospikeReadPolicy(store.settings), key, fields.Utxos.String())
		require.NoError(t, aErr)

		slots := rec.Bins[fields.Utxos.String()].([]interface{})
		wrong := make([]byte, chainhash.HashSize)
		wrong[0] = 1
		slots[1] = wrong
		require.NoError(t, store.client.Put(nil, key, aerospike.BinMap{fields.Utxos.String(): slots}))

		_, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
		require.Error(t, err)
		requireExternalFiles(t, store, hash, true, false)
	})

	// A paged record whose page count or page slots are not what its outputs need keeps .tx.
	pageFaults := []struct {
		name      string
		recordNum uint32
		bins      aerospike.BinMap
	}{
		{"lost its page count", 0, aerospike.BinMap{fields.TotalExtraRecs.String(): nil}},
		{"a page holds too few slots", 1, aerospike.BinMap{fields.Utxos.String(): []interface{}{}}},
	}

	for _, tc := range pageFaults {
		t.Run("keeps .tx when a paged record "+tc.name, func(t *testing.T) {
			store := newTrimTestStore(t, false)
			store.utxoBatchSize = 2
			tx := createMined(t, store, []trimOutput{dataOutput, payOutput, payOutput}, 500)
			hash := tx.TxIDChainHash()

			keySource := hash[:]
			if tc.recordNum > 0 {
				keySource = uaerospike.CalculateKeySourceInternal(hash, tc.recordNum)
			}

			key, keyErr := aerospike.NewKey(store.namespace, store.setName, keySource)
			require.NoError(t, keyErr)
			require.NoError(t, store.client.Put(nil, key, tc.bins))

			_, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
			require.Error(t, err)
			requireExternalFiles(t, store, hash, true, false)
		})
	}

	t.Run("converts a coinbase, keeping its coinbase flag", func(t *testing.T) {
		store := newTrimTestStore(t, false)
		tx := largeCoinbase(t, []trimOutput{dataOutput, payOutput})
		_, err := store.Create(ctx, tx, 500, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 500}))
		require.NoError(t, err)

		outcome, err := store.TrimExternalTx(ctx, tx.TxIDChainHash(), trimTestCheckpoints, false)
		require.NoError(t, err)
		require.Equal(t, TrimExternalTrimmed, outcome)
		requireTrimmedShape(t, store, tx, 500, []int{1})
	})

	t.Run("fails when .tx cannot be deleted", func(t *testing.T) {
		store := newTrimTestStore(t, false)
		tx := createMined(t, store, trimLayouts[0].outputs, 500)
		hash := tx.TxIDChainHash()

		store.externalStore = &optionsRecordingStore{Store: store.externalStore, delErr: errors.NewStorageError("disk")}

		_, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
		require.Error(t, err)
	})

	t.Run("keeps .tx when .outputs reads back other bytes", func(t *testing.T) {
		store := newTrimTestStore(t, false)
		tx := createMined(t, store, trimLayouts[0].outputs, 500)
		hash := tx.TxIDChainHash()

		fileStore := store.externalStore
		store.externalStore = &optionsRecordingStore{Store: fileStore, outputsRead: []byte("not these outputs")}

		_, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
		require.Error(t, err)

		store.externalStore = fileStore
		requireExternalFiles(t, store, hash, true, true)
	})

	t.Run("finishes a conversion stopped before .tx was deleted", func(t *testing.T) {
		store := newTrimTestStore(t, false)
		tx := createMined(t, store, trimLayouts[0].outputs, 500)
		hash := tx.TxIDChainHash()

		outcome, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
		require.NoError(t, err)
		require.Equal(t, TrimExternalTrimmed, outcome)

		// Both files, as after a crash between writing .outputs and deleting .tx.
		require.NoError(t, store.externalStore.Set(ctx, hash[:], fileformat.FileTypeTx, tx.ExtendedBytes()))
		requireExternalFiles(t, store, hash, true, true)

		outcome, err = store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
		require.NoError(t, err)
		require.Equal(t, TrimExternalTrimmed, outcome)
		requireExternalFiles(t, store, hash, false, true)
		requireTrimmedShape(t, store, tx, 500, trimLayouts[0].kept)
	})

	// A record converted before trimmed records kept their input references has only .outputs,
	// like a seeded record: its metadata reads with no parents, not an error.
	t.Run("metadata of a record trimmed without input references", func(t *testing.T) {
		store := newTrimTestStore(t, false)
		tx := createMined(t, store, trimLayouts[0].outputs, 500)
		hash := tx.TxIDChainHash()

		outcome, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
		require.NoError(t, err)
		require.Equal(t, TrimExternalTrimmed, outcome)

		key, keyErr := aerospike.NewKey(store.namespace, store.setName, hash[:])
		require.NoError(t, keyErr)
		require.NoError(t, store.client.Put(nil, key, aerospike.BinMap{fields.Inputs.String(): nil}))

		metadata := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, hash, metadata))
		require.Empty(t, metadata.TxInpoints.GetTxInpoints(), "no parents are known")
		require.NotEmpty(t, metadata.BlockIDs, "the rest of the metadata still reads")
	})

	t.Run("fails when the record is external but neither file exists", func(t *testing.T) {
		store := newTrimTestStore(t, false)
		tx := createMined(t, store, trimLayouts[0].outputs, 500)
		hash := tx.TxIDChainHash()

		require.NoError(t, store.externalStore.Del(ctx, hash[:], fileformat.FileTypeTx))

		_, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
		require.Error(t, err)
	})

	t.Run("replaces an .outputs file with other bytes", func(t *testing.T) {
		store := newTrimTestStore(t, false)
		tx := createMined(t, store, trimLayouts[0].outputs, 500)
		hash := tx.TxIDChainHash()

		require.NoError(t, store.externalStore.Set(ctx, hash[:], fileformat.FileTypeOutputs, []byte("not these outputs")))

		outcome, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
		require.NoError(t, err)
		require.Equal(t, TrimExternalTrimmed, outcome)
		requireExternalFiles(t, store, hash, false, true)
		requireTrimmedShape(t, store, tx, 500, trimLayouts[0].kept)
	})

	skips := []struct {
		name    string
		create  func(t *testing.T, store *Store) *chainhash.Hash
		outcome TrimExternalOutcome
	}{
		{"above the checkpoint", func(t *testing.T, store *Store) *chainhash.Hash {
			return createMined(t, store, trimLayouts[0].outputs, trimTestCheckpoint+1).TxIDChainHash()
		}, TrimExternalAboveCheckpoint},
		{"unmined", func(t *testing.T, store *Store) *chainhash.Hash {
			tx := largeTx(t, trimLayouts[0].outputs)
			_, err := store.Create(ctx, tx, 500)
			require.NoError(t, err)

			return tx.TxIDChainHash()
		}, TrimExternalNotMined},
		{"when the spendable outputs are not smaller", func(t *testing.T, store *Store) *chainhash.Hash {
			return createMined(t, store, []trimOutput{bigSpendable, payOutput}, 500).TxIDChainHash()
		}, TrimExternalNoSaving},
		{"no record", func(t *testing.T, _ *Store) *chainhash.Hash {
			return largeTx(t, trimLayouts[0].outputs).TxIDChainHash()
		}, TrimExternalNoRecord},
	}

	for _, tc := range skips {
		t.Run("skips "+tc.name, func(t *testing.T) {
			store := newTrimTestStore(t, false)
			hash := tc.create(t, store)

			outcome, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
			require.NoError(t, err)
			require.Equal(t, tc.outcome, outcome)
		})
	}
}

// TestTrimExternalRecordChecks pins the record checks that run before any file is touched: which
// records are skipped, and the malformed slots and mismatches that stop a conversion.
func TestTrimExternalRecordChecks(t *testing.T) {
	hash := chainhash.HashH([]byte("trim-check"))

	t.Run("skips", func(t *testing.T) {
		cases := []struct {
			name    string
			bins    aerospike.BinMap
			outcome TrimExternalOutcome
		}{
			{"not external", aerospike.BinMap{}, TrimExternalNotExternal},
			{"mid-create", aerospike.BinMap{fields.External.String(): true, fields.Creating.String(): true}, TrimExternalCreating},
			{"conflicting", aerospike.BinMap{fields.External.String(): true, fields.Conflicting.String(): true}, TrimExternalConflicting},
			{"no block", aerospike.BinMap{fields.External.String(): true}, TrimExternalNotMined},
			{"unmined since set", aerospike.BinMap{fields.External.String(): true, fields.BlockHeights.String(): []interface{}{500}, fields.UnminedSince.String(): 600}, TrimExternalNotMined},
		}

		for _, tc := range cases {
			outcome, skip := trimExternalSkip(tc.bins, trimTestCheckpoints)
			require.True(t, skip, tc.name)
			require.Equal(t, tc.outcome, outcome, tc.name)
		}

		// A block below the checkpoint is trimmed only when the checkpoint is on the stored chain,
		// and a block at height 0 never is.
		minedBelow := aerospike.BinMap{fields.External.String(): true, fields.BlockHeights.String(): []interface{}{500}}
		_, skip := trimExternalSkip(minedBelow, trimTestCheckpoints)
		require.False(t, skip, "checkpoint on the stored chain")

		outcome, skip := trimExternalSkip(minedBelow, nil)
		require.True(t, skip, "no checkpoint on the stored chain")
		require.Equal(t, TrimExternalAboveCheckpoint, outcome, "no checkpoint on the stored chain")

		outcome, skip = trimExternalSkip(aerospike.BinMap{fields.External.String(): true, fields.BlockHeights.String(): []interface{}{0}}, trimTestCheckpoints)
		require.True(t, skip, "height 0")
		require.Equal(t, TrimExternalAboveCheckpoint, outcome, "height 0")
	})

	// The converter deletes .tx only when the inputs bin it reads back is the one it wrote.
	t.Run("input references read back", func(t *testing.T) {
		want := []interface{}{[]byte{1, 2}, []byte{3}}

		require.True(t, sameInputReferences([]interface{}{[]byte{1, 2}, []byte{3}}, want))
		require.False(t, sameInputReferences([]interface{}{[]byte{1, 2}}, want), "one missing")
		require.False(t, sameInputReferences([]interface{}{[]byte{1, 2}, []byte{4}}, want), "one changed")
		require.False(t, sameInputReferences(nil, want), "no bin")

		require.True(t, sameTrimmedBin(true, true), "the marker")
		require.False(t, sameTrimmedBin(nil, true), "no marker")
		require.False(t, sameTrimmedBin(false, true), "the marker unset")
		require.True(t, sameTrimmedBin([]interface{}{[]byte{1, 2}, []byte{3}}, want), "references")
		require.False(t, sameTrimmedBin(true, want), "the marker where references were written")
	})

	t.Run("utxo slots", func(t *testing.T) {
		hashBytes := make([]byte, chainhash.HashSize)
		hashBytes[0] = 7
		spent := append(append([]byte{}, hashBytes...), make([]byte, 36)...)

		slots := make([][]byte, 3)
		require.NoError(t, fillUtxoHashes(&hash, aerospike.BinMap{fields.Utxos.String(): []interface{}{nil, hashBytes, spent}}, 0, slots, 3))
		require.Nil(t, slots[0])
		require.Equal(t, hashBytes, slots[1])
		require.Equal(t, hashBytes, slots[2], "a spent slot keeps only its utxo hash")

		bad := []struct {
			name string
			bins aerospike.BinMap
		}{
			{"no utxos bin", aerospike.BinMap{}},
			{"more slots than the record should hold", aerospike.BinMap{fields.Utxos.String(): []interface{}{nil, nil, nil, nil}}},
			{"fewer slots than the record should hold", aerospike.BinMap{fields.Utxos.String(): []interface{}{nil, nil}}},
			{"a slot shorter than a hash", aerospike.BinMap{fields.Utxos.String(): []interface{}{[]byte{1, 2, 3}}}},
		}

		for _, tc := range bad {
			require.Error(t, fillUtxoHashes(&hash, tc.bins, 0, make([][]byte, 3), 3), tc.name)
		}
	})

	t.Run("record slot counts", func(t *testing.T) {
		store := &Store{utxoBatchSize: 2}
		bad := []struct {
			name string
			bins aerospike.BinMap
		}{
			{"no totalUtxos", aerospike.BinMap{fields.Utxos.String(): []interface{}{nil}}},
			{"negative totalUtxos", aerospike.BinMap{fields.TotalUtxos.String(): -1, fields.Utxos.String(): []interface{}{}}},
			{"master holds a malformed slot", aerospike.BinMap{fields.TotalUtxos.String(): 1, fields.Utxos.String(): []interface{}{[]byte{1}}}},
		}

		for _, tc := range bad {
			_, err := store.recordUtxoHashes(&hash, tc.bins)
			require.Error(t, err, tc.name)
		}
	})

	t.Run("reader bound", func(t *testing.T) {
		wrapper := &utxopersister.UTXOWrapper{UTXOs: []*utxopersister.UTXO{{Index: 3}, {Index: 9}}}
		require.True(t, outputsFileReadable(&utxopersister.UTXOWrapper{}, 10), "no kept output")
		require.True(t, outputsFileReadable(wrapper, 10), "highest index below the bound")
		require.False(t, outputsFileReadable(wrapper, 9), "highest index at the bound")
	})

	t.Run("record and transaction disagree", func(t *testing.T) {
		tx := bt.NewTx()
		tx.Outputs = []*bt.Output{nil}

		_, err := spendableOutputsFromRecord(&hash, tx, make([][]byte, 2), 500, false)
		require.Error(t, err, "slot count differs from output count")

		_, err = spendableOutputsFromRecord(&hash, tx, [][]byte{make([]byte, chainhash.HashSize)}, 500, false)
		require.Error(t, err, "a hash for an output the transaction lacks")
	})
}

// At lanes an unmined record carries no unminedSince; the empty block list still keeps its files.
func TestTrimExternalLeavesAnUnminedRecordAtLanes(t *testing.T) {
	ctx := context.Background()
	store := newTrimTestStore(t, false, func(s *settings.Settings) { s.UtxoStore.LaneMigration = settings.LaneMigrationLanes })

	tx := largeTx(t, trimLayouts[0].outputs)
	_, err := store.Create(ctx, tx, 500)
	require.NoError(t, err)

	spender := bt.NewTx()
	require.NoError(t, spender.FromUTXOs(&bt.UTXO{TxIDHash: tx.TxIDChainHash(), Vout: 1, Satoshis: tx.Outputs[1].Satoshis, LockingScript: tx.Outputs[1].LockingScript}))
	spender.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{})
	require.NoError(t, spender.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))
	_, err = store.Spend(ctx, spender, 501)
	require.NoError(t, err)

	hash := tx.TxIDChainHash()
	require.False(t, hasBinInRecord(t, store.client, store, hash, fields.UnminedSince))

	outcome, err := store.TrimExternalTx(ctx, hash, trimTestCheckpoints, false)
	require.NoError(t, err)
	require.Equal(t, TrimExternalNotMined, outcome)
	requireExternalFiles(t, store, hash, true, false)
}

// requireCallOrder checks that each call in want was made, after the one before it.
func requireCallOrder(t *testing.T, calls []string, want ...string) {
	t.Helper()

	from := 0

	for _, call := range want {
		at := slices.Index(calls[from:], call)
		require.GreaterOrEqual(t, at, 0, "%q after %v in %v", call, want, calls)
		from += at + 1
	}
}

// optionsRecordingStore records the options of each .outputs write it passes on, and each Set, Get
// and Del in order. When set, outputsRead answers a read of .outputs, beforeDel runs before a
// delete and delErr answers it.
type optionsRecordingStore struct {
	blob.Store
	sets        []*options.Options
	calls       []string
	beforeDel   func(fileType fileformat.FileType)
	outputsRead []byte
	delErr      error
}

func (s *optionsRecordingStore) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error {
	s.calls = append(s.calls, "del "+fileType.String())

	if s.beforeDel != nil {
		s.beforeDel(fileType)
	}

	if s.delErr != nil {
		return s.delErr
	}

	return s.Store.Del(ctx, key, fileType, opts...)
}

func (s *optionsRecordingStore) Get(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) ([]byte, error) {
	s.calls = append(s.calls, "get "+fileType.String())

	if fileType == fileformat.FileTypeOutputs && s.outputsRead != nil {
		return s.outputsRead, nil
	}

	return s.Store.Get(ctx, key, fileType, opts...)
}

// SetFromReader records as Set does: the store streams a 2.0 file through it.
func (s *optionsRecordingStore) SetFromReader(ctx context.Context, key []byte, fileType fileformat.FileType, reader io.ReadCloser, opts ...options.FileOption) error {
	s.calls = append(s.calls, "set "+fileType.String())

	if fileType == fileformat.FileTypeOutputs {
		s.sets = append(s.sets, options.NewFileOptions(opts...))
	}

	return s.Store.SetFromReader(ctx, key, fileType, reader, opts...)
}

func (s *optionsRecordingStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	s.calls = append(s.calls, "set "+fileType.String())

	if fileType == fileformat.FileTypeOutputs {
		s.sets = append(s.sets, options.NewFileOptions(opts...))
	}

	return s.Store.Set(ctx, key, fileType, value, opts...)
}
