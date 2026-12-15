package aerospike

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// bodyTestCheckpoint is the highest checkpoint the body-skip tests give the store.
const bodyTestCheckpoint = 1000

// bodyTestSettings are settings whose network has one checkpoint at bodyTestCheckpoint, with
// utxostore_skipTxBodyBelowCheckpoint set to skip.
func bodyTestSettings(t *testing.T, skip bool, adjust ...func(*settings.Settings)) *settings.Settings {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	params := *tSettings.ChainCfgParams
	params.Checkpoints = []chaincfg.Checkpoint{{Height: bodyTestCheckpoint, Hash: &chainhash.Hash{}}}
	tSettings.ChainCfgParams = &params
	tSettings.UtxoStore.SkipTxBodyBelowCheckpoint = skip

	for _, apply := range adjust {
		apply(tSettings)
	}

	return tSettings
}

// newBodyTestStore is a store on the shared server with bodyTestSettings.
func newBodyTestStore(t *testing.T, skip bool, adjust ...func(*settings.Settings)) *Store {
	t.Helper()

	// Set before New: the store starts goroutines that read its settings.
	store, _ := newSharedTestStore(t, ulogger.NewErrorTestLogger(t), bodyTestSettings(t, skip, adjust...), "&externalStore=file://"+t.TempDir())

	return store
}

// bodyTestTx is a small transaction with a spendable output, a data output no spend can read, and
// a second spendable output.
func bodyTestTx(t *testing.T) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	tx.LockTime = NextUniqueLockTime()

	require.NoError(t, tx.From("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 0, "76a914000000000000000000000000000000000000000088ac", 100000))
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))
	require.NoError(t, tx.AddOpReturnOutput([]byte("data no spend can read")))
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 2000))

	return tx
}

func TestBatchDecorateBoundedCheckpointTx(t *testing.T) {
	InitPrometheusMetrics()
	s := &Store{settings: bodyTestSettings(t, true), namespace: "test-ns", setName: "test-set"}
	s.settings.Aerospike.UseDefaultPolicies = true
	tx := bodyTestTx(t)
	hash := *tx.TxIDChainHash()
	projection := []fields.FieldName{
		fields.Tx, fields.BoundedTx, fields.SizeInBytes, fields.IsCoinbase, fields.BlockIDs, fields.BlockHeights,
		fields.UnminedSince, fields.Conflicting, fields.Locked,
	}
	bins := aerospike.BinMap{
		binBodySkipped:               true,
		fields.SizeInBytes.String():  tx.Size(),
		fields.Outputs.String():      []any{tx.Outputs[0].Bytes(), nil, tx.Outputs[2].Bytes()},
		fields.IsCoinbase.String():   false,
		fields.BlockIDs.String():     []any{8},
		fields.BlockHeights.String(): []any{7},
		fields.SubtreeIdxs.String():  []any{0},
	}
	s.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, rec := range records {
			require.Contains(t, binNamesOf(t, rec), binBodySkipped)
			require.Contains(t, binNamesOf(t, rec), fields.Outputs.String())
			rec.BatchRec().Record = &aerospike.Record{Bins: bins}
		}
		return nil
	}

	items := []*utxo.UnresolvedMetaData{{Hash: hash, Fields: projection}, {Hash: hash, Fields: []fields.FieldName{fields.Tx}}}
	require.NoError(t, s.BatchDecorate(t.Context(), items))
	require.NoError(t, items[0].Err)
	data := items[0].Data
	require.Equal(t, []uint32{7}, data.BlockHeights)
	require.False(t, data.BodyReadLimited)
	require.False(t, data.TxIsSerializable())
	require.NotNil(t, data.Tx)
	require.Len(t, data.Tx.Outputs, 3)
	require.Equal(t, tx.Outputs[0], data.Tx.Outputs[0])
	require.Nil(t, data.Tx.Outputs[1])
	require.Equal(t, tx.Outputs[2], data.Tx.Outputs[2])
	require.NoError(t, items[1].Err)
	require.Nil(t, items[1].Data.Tx)
	require.False(t, items[1].Data.BodyReadLimited)

	delete(bins, fields.Outputs.String())
	items = []*utxo.UnresolvedMetaData{{Hash: hash, Fields: projection}}
	require.NoError(t, s.BatchDecorate(t.Context(), items))
	require.NoError(t, items[0].Err)
	require.Nil(t, items[0].Data.Tx)
	require.True(t, items[0].Data.BodyReadLimited)
}

func minedAt(heights ...uint32) utxo.CreateOption {
	mined := minedAtUnproven(heights...)
	proven := utxo.WithCheckpointProven()

	return func(o *utxo.CreateOptions) {
		mined(o)
		proven(o)
	}
}

// minedAtUnproven is minedAt without the caller's checkpoint proof, as block assembly's reorg
// restore creates.
func minedAtUnproven(heights ...uint32) utxo.CreateOption {
	infos := make([]utxo.MinedBlockInfo, len(heights))
	for i, h := range heights {
		infos[i] = utxo.MinedBlockInfo{BlockID: h + 10_000, BlockHeight: h, OnLongestChain: true}
	}

	return utxo.WithMinedBlockInfo(infos...)
}

// rawBins reads a record's bins straight from the server.
func rawBins(t *testing.T, store *Store, hash *chainhash.Hash) aerospike.BinMap {
	t.Helper()

	key, err := aerospike.NewKey(store.namespace, store.setName, hash[:])
	require.NoError(t, err)

	rec, err := store.client.Get(nil, key)
	require.NoError(t, err)

	return rec.Bins
}

// requireBodyShape checks the stored record: no inputs bin and an empty outputs slot wherever the
// utxos slot is empty when the body was skipped, the whole body otherwise.
func requireBodyShape(t *testing.T, store *Store, tx *bt.Tx, skipped bool) {
	t.Helper()

	bins := rawBins(t, store, tx.TxIDChainHash())

	outputs, ok := bins[fields.Outputs.String()].([]interface{})
	require.True(t, ok, "outputs bin")
	require.Len(t, outputs, len(tx.Outputs))

	utxos, ok := bins[fields.Utxos.String()].([]interface{})
	require.True(t, ok, "utxos bin")

	if !skipped {
		require.NotNil(t, bins[fields.Inputs.String()], "inputs bin")

		for i := range tx.Outputs {
			require.NotNil(t, outputs[i], "output %d", i)
		}

		return
	}

	require.Nil(t, bins[fields.Inputs.String()], "inputs bin")

	for i := range tx.Outputs {
		require.Equal(t, utxos[i] == nil, outputs[i] == nil, "output %d and its utxo slot", i)
	}

	require.Nil(t, outputs[1], "the data output")
	require.Equal(t, tx.Outputs[0].Bytes(), outputs[0])
	require.Equal(t, tx.Outputs[2].Bytes(), outputs[2])
}

// TestSkipTxBodyAtCreate pins which creates drop the body: only an inline, non-conflicting create the
// setting covers, with the caller's checkpoint proof, whose height and every block pass
// model.BelowCheckpoint.
func TestSkipTxBodyAtCreate(t *testing.T) {
	overridden := func(s *settings.Settings) {
		s.BlockValidation.CatchupCheckpointHash = "000000000000000000000000000000000000000000000000000000000000beef"
		s.BlockValidation.CatchupCheckpointHeight = 500
	}
	heightOnly := func(s *settings.Settings) { s.BlockValidation.CatchupCheckpointHeight = 500 }

	cases := []struct {
		name    string
		skip    bool
		height  uint32
		opts    []utxo.CreateOption
		adjust  []func(*settings.Settings)
		skipped bool
	}{
		{"below the checkpoint", true, 500, []utxo.CreateOption{minedAt(500)}, nil, true},
		{"at the checkpoint", true, bodyTestCheckpoint, []utxo.CreateOption{minedAt(bodyTestCheckpoint)}, nil, true},
		{"setting off", false, 500, []utxo.CreateOption{minedAt(500)}, nil, false},
		{"above the checkpoint", true, bodyTestCheckpoint + 1, []utxo.CreateOption{minedAt(bodyTestCheckpoint + 1)}, nil, false},
		{"unmined", true, 500, nil, nil, false},
		{"created above the checkpoint into a block below it", true, bodyTestCheckpoint + 1, []utxo.CreateOption{minedAt(500)}, nil, false},
		{"a second block above the checkpoint", true, 500, []utxo.CreateOption{minedAt(500, bodyTestCheckpoint+1)}, nil, false},
		{"conflicting", true, 500, []utxo.CreateOption{minedAt(500), utxo.WithConflicting(true)}, nil, false},
		{"catch-up checkpoint configured", true, 500, []utxo.CreateOption{minedAt(500)}, []func(*settings.Settings){overridden}, false},
		{"a catch-up height without its hash", true, 500, []utxo.CreateOption{minedAt(500)}, []func(*settings.Settings){heightOnly}, true},
		{"no checkpoint proof from the caller", true, 500, []utxo.CreateOption{minedAtUnproven(500)}, nil, false},
		{"creating", true, 500, []utxo.CreateOption{minedAt(500), utxo.WithCreating(true)}, nil, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newBodyTestStore(t, tc.skip, tc.adjust...)
			tx := bodyTestTx(t)

			_, err := store.Create(context.Background(), tx, tc.height, tc.opts...)
			require.NoError(t, err)

			requireBodyShape(t, store, tx, tc.skipped)
		})
	}

	// An external transaction keeps its file and reads back whole; trimming it is another setting's job.
	t.Run("external", func(t *testing.T) {
		store := newBodyTestStore(t, true)
		tx := bodyTestTx(t)
		require.NoError(t, tx.AddOpReturnOutput(make([]byte, 40*1024)))

		_, err := store.Create(context.Background(), tx, 500, minedAt(500))
		require.NoError(t, err)

		bins := rawBins(t, store, tx.TxIDChainHash())
		require.Equal(t, true, bins[fields.External.String()])

		data, err := store.Get(context.Background(), tx.TxIDChainHash(), fields.Tx)
		require.NoError(t, err)
		require.Equal(t, tx.TxIDChainHash(), data.Tx.TxIDChainHash())
	})

	// A create without parent outputs that splits into page records keeps its file, so it keeps the
	// marker that reads its inputs back without a parent output.
	t.Run("paged create without parent outputs", func(t *testing.T) {
		store := newBodyTestStore(t, true, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = 2 })
		tx := bodyTestTx(t)
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 3000))
		tx.Inputs[0].PreviousTxScript = nil
		tx.Inputs[0].PreviousTxSatoshis = 0

		_, err := store.Create(context.Background(), tx, 500, minedAt(500), utxo.WithSkipExtendedInputs(true))
		require.NoError(t, err)

		bins := rawBins(t, store, tx.TxIDChainHash())
		require.Equal(t, true, bins[fields.External.String()])
		require.Equal(t, true, bins[binNoParentOutputs])

		data, err := store.Get(context.Background(), tx.TxIDChainHash(), fields.Tx)
		require.NoError(t, err)
		require.Nil(t, data.Tx.Inputs[0].PreviousTxScript)
	})
}

// TestBodylessRecordReaders pins what a body-less record answers: Tx nil and no inpoints without an
// error, as utxoset answers, while every spendable output stays readable for a spend above the
// checkpoint. A record written with its body reads as before in the same batch.
func TestBodylessRecordReaders(t *testing.T) {
	ctx := context.Background()
	store := newBodyTestStore(t, true)

	bodyless := bodyTestTx(t)
	_, err := store.Create(ctx, bodyless, 500, minedAt(500))
	require.NoError(t, err)

	whole := bodyTestTx(t)
	_, err = store.Create(ctx, whole, bodyTestCheckpoint+1, minedAt(bodyTestCheckpoint+1))
	require.NoError(t, err)

	t.Run("fields.Tx", func(t *testing.T) {
		data, err := store.Get(ctx, bodyless.TxIDChainHash(), fields.Tx)
		require.NoError(t, err)
		require.Nil(t, data.Tx)

		data, err = store.Get(ctx, whole.TxIDChainHash(), fields.Tx)
		require.NoError(t, err)
		require.Equal(t, whole.TxIDChainHash(), data.Tx.TxIDChainHash())
	})

	t.Run("a missing inputs bin without the marker fails an inpoints read", func(t *testing.T) {
		damaged := bodyTestTx(t)
		_, err := store.Create(ctx, damaged, bodyTestCheckpoint+1, minedAt(bodyTestCheckpoint+1))
		require.NoError(t, err)

		key, err := aerospike.NewKey(store.namespace, store.setName, damaged.TxIDChainHash()[:])
		require.NoError(t, err)
		require.NoError(t, store.client.PutBins(nil, key, aerospike.NewBin(fields.Inputs.String(), nil)))
		require.Nil(t, rawBins(t, store, damaged.TxIDChainHash())[fields.Inputs.String()], "fixture: inputs bin removed")

		// As before this change: the inpoints read fails, and fields.Tx decodes no inputs.
		_, err = store.Get(ctx, damaged.TxIDChainHash(), fields.TxInpoints)
		require.Error(t, err)

		data, err := store.Get(ctx, damaged.TxIDChainHash(), fields.Tx)
		require.NoError(t, err)
		require.NotNil(t, data.Tx)
		require.Empty(t, data.Tx.Inputs)
	})

	t.Run("default fields", func(t *testing.T) {
		data, err := store.Get(ctx, bodyless.TxIDChainHash())
		require.NoError(t, err)
		require.Nil(t, data.Tx)
		require.Empty(t, data.TxInpoints.ParentTxHashes)
		require.Equal(t, []uint32{500}, data.BlockHeights)
		require.Equal(t, uint64(bodyless.Size()), data.SizeInBytes)
	})

	t.Run("fields.TxInpoints", func(t *testing.T) {
		data, err := store.Get(ctx, bodyless.TxIDChainHash(), fields.TxInpoints)
		require.NoError(t, err)
		require.Empty(t, data.TxInpoints.ParentTxHashes)

		data, err = store.Get(ctx, whole.TxIDChainHash(), fields.TxInpoints)
		require.NoError(t, err)
		require.Len(t, data.TxInpoints.ParentTxHashes, 1)
	})

	t.Run("one batch holding both shapes", func(t *testing.T) {
		items := []*utxo.UnresolvedMetaData{{Hash: *bodyless.TxIDChainHash()}, {Hash: *whole.TxIDChainHash(), Idx: 1}}
		require.NoError(t, store.BatchDecorate(ctx, items, fields.Tx, fields.TxInpoints))

		require.NoError(t, items[0].Err)
		require.Nil(t, items[0].Data.Tx)
		require.NoError(t, items[1].Err)
		require.NotNil(t, items[1].Data.Tx)
		require.Len(t, items[1].Data.TxInpoints.ParentTxHashes, 1)
	})

	t.Run("fields.Outputs", func(t *testing.T) {
		items := []*utxo.UnresolvedMetaData{{Hash: *bodyless.TxIDChainHash()}}
		require.NoError(t, store.BatchDecorate(ctx, items, fields.Outputs))
		require.NoError(t, items[0].Err)

		outputs := items[0].Data.Tx.Outputs
		require.Len(t, outputs, 3)
		require.Equal(t, bodyless.Outputs[0].Bytes(), outputs[0].Bytes())
		require.Nil(t, outputs[1])
		require.Equal(t, bodyless.Outputs[2].Bytes(), outputs[2].Bytes())
	})

	t.Run("parent outputs for a spend", func(t *testing.T) {
		hash := *bodyless.TxIDChainHash()
		answers, err := store.ParentOutputsForValidation(ctx, []utxo.Outpoint{{TxID: hash, Vout: 0}, {TxID: hash, Vout: 1}, {TxID: hash, Vout: 2}, {TxID: hash, Vout: 3}})
		require.NoError(t, err)

		require.Equal(t, utxo.ParentOutputMined, answers[0].Status)
		require.Equal(t, bodyless.Outputs[0].Satoshis, answers[0].Satoshis)
		require.Equal(t, *bodyless.Outputs[0].LockingScript, *answers[0].LockingScript)
		require.Equal(t, uint32(500), answers[0].Height)
		require.Equal(t, utxo.ParentOutputNoSuchIndex, answers[1].Status)
		require.Equal(t, utxo.ParentOutputMined, answers[2].Status)
		require.Equal(t, utxo.ParentOutputNoSuchIndex, answers[3].Status)

		child := bt.NewTx()
		require.NoError(t, child.FromUTXOs(&bt.UTXO{TxIDHash: &hash, Vout: 2}))
		child.Inputs[0].PreviousTxScript = nil
		require.NoError(t, store.PreviousOutputsDecorate(ctx, child))
		require.Equal(t, bodyless.Outputs[2].Satoshis, child.Inputs[0].PreviousTxSatoshis)
		require.Equal(t, *bodyless.Outputs[2].LockingScript, *child.Inputs[0].PreviousTxScript)
	})

	t.Run("a seeded record without inputs keeps its outputs-only transaction", func(t *testing.T) {
		seeded := bt.NewTx()
		seeded.LockTime = NextUniqueLockTime()
		require.NoError(t, seeded.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 3000))

		_, err := store.Create(ctx, seeded, 500, minedAt(500))
		require.NoError(t, err)

		data, err := store.Get(ctx, seeded.TxIDChainHash(), fields.Tx)
		require.NoError(t, err)
		require.NotNil(t, data.Tx)
		require.Empty(t, data.Tx.Inputs)
		require.Len(t, data.Tx.Outputs, 1)
	})

	t.Run("stays body-less when its blocks change", func(t *testing.T) {
		tx := bodyTestTx(t)
		_, err := store.Create(ctx, tx, 500, minedAt(500))
		require.NoError(t, err)

		hashes := []*chainhash.Hash{tx.TxIDChainHash()}
		requireBodyless := func(stage string) {
			data, err := store.Get(ctx, tx.TxIDChainHash(), fields.Tx, fields.TxInpoints)
			require.NoError(t, err, stage)
			require.Nil(t, data.Tx, stage)
			require.Empty(t, data.TxInpoints.ParentTxHashes, stage)
		}

		_, err = store.SetMinedMulti(ctx, hashes, utxo.MinedBlockInfo{BlockID: 20_001, BlockHeight: bodyTestCheckpoint + 1, OnLongestChain: true})
		require.NoError(t, err)
		requireBodyless("a block above the checkpoint added")

		for _, block := range []utxo.MinedBlockInfo{{BlockID: 20_001, BlockHeight: bodyTestCheckpoint + 1}, {BlockID: 10_500, BlockHeight: 500}} {
			block.UnsetMined = true
			_, err = store.SetMinedMulti(ctx, hashes, block)
			require.NoError(t, err)
		}

		require.Empty(t, rawBins(t, store, tx.TxIDChainHash())[fields.BlockHeights.String()], "fixture: every block removed")
		requireBodyless("every block removed")
	})
}

// TestBodylessRecordSpendAndMine runs the record writes on a body-less record through the Lua
// package and, where the server is the BSV fork, the native module: neither reads the body bins.
func TestBodylessRecordSpendAndMine(t *testing.T) {
	for _, native := range []bool{false, true} {
		name := "lua"
		if native {
			name = "native"
		}

		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := newBodyTestStore(t, true, func(s *settings.Settings) { s.Aerospike.UseNativeTeranodeOps = native })

			parent := bodyTestTx(t)
			_, err := store.Create(ctx, parent, 500, minedAt(500))
			require.NoError(t, err)

			blockIDs, err := store.SetMinedMulti(ctx, []*chainhash.Hash{parent.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: 20_500, BlockHeight: 501, OnLongestChain: true})
			require.NoError(t, err)
			require.ElementsMatch(t, []uint32{10_500, 20_500}, blockIDs[*parent.TxIDChainHash()])

			child := bt.NewTx()
			require.NoError(t, child.FromUTXOs(&bt.UTXO{TxIDHash: parent.TxIDChainHash(), Vout: 2, Satoshis: parent.Outputs[2].Satoshis, LockingScript: parent.Outputs[2].LockingScript}))
			require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1500))

			spends, err := store.Spend(ctx, child, 502)
			require.NoError(t, err)
			require.Len(t, spends, 1)

			spend, err := store.GetSpend(ctx, spends[0])
			require.NoError(t, err)
			require.NotNil(t, spend.SpendingData)
			require.Equal(t, child.TxIDChainHash(), spend.SpendingData.TxID)

			bins := rawBins(t, store, parent.TxIDChainHash())
			require.Nil(t, bins[fields.Inputs.String()], "a spend does not bring the inputs back")

			_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true)
			require.Error(t, err, "a body-less record names no parents to mark")

			_, err = store.SpendsMadeBy(ctx, *parent.TxIDChainHash())
			require.Error(t, err, "its spends are unknown")
			require.False(t, errors.Is(err, errors.ErrTxNotFound), "the record is present")
		})
	}
}

// TestUnminedBodylessRecordIsLeftOutOfTheLoad un-mines a record stored without its inputs: block
// assembly's scan leaves it out, the plain scan still fails, and the pruner warns that it cannot
// preserve its parents.
func TestUnminedBodylessRecordIsLeftOutOfTheLoad(t *testing.T) {
	for _, shape := range []struct {
		name     string
		external bool
	}{
		{"inline, stored without its body", false},
		{"external, trimmed with more inputs than it keeps references for", true},
	} {
		t.Run(shape.name, func(t *testing.T) {
			ctx := context.Background()
			tSettings := bodyTestSettings(t, !shape.external, func(s *settings.Settings) { s.UtxoStore.TrimExternalBelowCheckpoint = shape.external })

			// A server of its own: the scans read every unmined record in the set.
			server := acquireOwnTestServerForInternalTests(t)
			storeURL, err := url.Parse(fmt.Sprintf("aerospike://%s:%d/%s?set=%s&externalStore=file://%s", server.Host, server.Port, SharedTestNamespace, SharedTestSet, t.TempDir()))
			require.NoError(t, err)

			// Set before New: the store's background self-test reads the logger.
			logger := &capturingLogger{}

			store, err := New(ctx, logger, tSettings, storeURL)
			require.NoError(t, err)
			t.Cleanup(store.StopConflictingIndexSelfTest)

			tx := bodyTestTx(t)
			if shape.external {
				store.trimInputLimitForTest = -1
				tx = largeTx(t, []trimOutput{dataOutput, payOutput})
			}

			_, err = store.Create(ctx, tx, 500, minedAt(500))
			require.NoError(t, err)

			if shape.external {
				requireExternalFiles(t, store, tx.TxIDChainHash(), false, true)
				require.True(t, bodyNotRetained(rawBins(t, store, tx.TxIDChainHash())), "no inputs bin, and the marker")
			} else {
				requireBodyShape(t, store, tx, true)
			}

			_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{tx.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: 10_500, BlockHeight: 500, UnsetMined: true})
			require.NoError(t, err)

			// The unmined_since index is built asynchronously: scan until the record shows up. A scan error
			// fails at once rather than being retried.
			scan := func() (found, skip bool) {
				it, err := store.GetUnminedTxIteratorSkippingMissingExternal()
				require.NoError(t, err)

				defer func() { require.NoError(t, it.Close()) }()

				for {
					batch, err := it.Next(ctx)
					require.NoError(t, err)

					if len(batch) == 0 {
						return found, skip
					}

					for _, unmined := range batch {
						if unmined.Node != nil && unmined.Hash == *tx.TxIDChainHash() {
							found, skip = true, unmined.Skip
						}
					}
				}
			}

			found, skip := scan()
			for deadline := time.Now().Add(30 * time.Second); !found && time.Now().Before(deadline); found, skip = scan() {
				time.Sleep(200 * time.Millisecond)
			}

			require.True(t, found, "the scan returns the un-mined record")
			require.True(t, skip, "left out of the load")

			plain, err := store.GetUnminedTxIterator()
			require.NoError(t, err)

			var plainErr error
			for plainErr == nil {
				var batch []*utxo.UnminedTransaction
				if batch, plainErr = plain.Next(ctx); plainErr == nil && len(batch) == 0 {
					break
				}
			}

			require.Error(t, plainErr, "outside block assembly's load the record still fails the scan")
			require.NoError(t, plain.Close())

			// The pruner cannot preserve its parents: it leaves the record out, and says so.
			pruner, err := store.GetPrunableUnminedTxIterator(1_000_000)
			require.NoError(t, err)

			for {
				batch, err := pruner.Next(ctx)
				require.NoError(t, err)

				if len(batch) == 0 {
					break
				}

				for _, unmined := range batch {
					require.NotEqual(t, *tx.TxIDChainHash(), unmined.Hash)
				}
			}

			require.NoError(t, pruner.Close())

			logger.mu.Lock()
			defer logger.mu.Unlock()

			var preservationWarns []string

			for _, warn := range logger.warns {
				if strings.Contains(warn, "its parents cannot be preserved") {
					preservationWarns = append(preservationWarns, warn)
				}
			}

			require.Len(t, preservationWarns, 1)
			require.Contains(t, preservationWarns[0], tx.TxIDChainHash().String())
		})
	}
}

// TestBodylessRecordIsPruned prunes a spent body-less record the way it prunes a whole one: the
// pruner's delete pass reads no inputs from an inline record, so the missing bin must not hold it back.
func TestBodylessRecordIsPruned(t *testing.T) {
	ctx := context.Background()
	tSettings := bodyTestSettings(t, true, func(s *settings.Settings) {
		s.UtxoStore.DisableDAHCleaner = false
		s.Pruner.UTXODefensiveEnabled = false
	})

	// A server of its own: a prune pass deletes every due record in the set.
	server := acquireOwnTestServerForInternalTests(t)
	storeURL, err := url.Parse(fmt.Sprintf("aerospike://%s:%d/%s?set=%s&externalStore=file://%s", server.Host, server.Port, SharedTestNamespace, SharedTestSet, t.TempDir()))
	require.NoError(t, err)

	store, err := New(ctx, ulogger.NewErrorTestLogger(t), tSettings, storeURL)
	require.NoError(t, err)
	t.Cleanup(store.StopConflictingIndexSelfTest)
	require.NoError(t, store.SetBlockHeight(bodyTestCheckpoint+1))

	parents := map[string]*bt.Tx{}

	for _, tc := range []struct {
		name     string
		height   uint32
		bodyless bool
	}{
		{"body-less", 500, true},
		{"whole", bodyTestCheckpoint + 1, false},
	} {
		parent := bodyTestTx(t)
		_, err := store.Create(ctx, parent, tc.height, minedAt(tc.height))
		require.NoError(t, err)
		requireBodyShape(t, store, parent, tc.bodyless)

		child := bt.NewTx()
		for _, vout := range []uint32{0, 2} {
			require.NoError(t, child.FromUTXOs(&bt.UTXO{TxIDHash: parent.TxIDChainHash(), Vout: vout, Satoshis: parent.Outputs[vout].Satoshis, LockingScript: parent.Outputs[vout].LockingScript}))
		}

		require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 2500))

		_, err = store.Spend(ctx, child, bodyTestCheckpoint+2)
		require.NoError(t, err)
		require.NotNil(t, rawBins(t, store, parent.TxIDChainHash())[fields.DeleteAtHeight.String()], "%s: fully spent, so due for deletion", tc.name)

		parents[tc.name] = parent
	}

	UsePrunerServiceForTest(t)
	require.NoError(t, store.CreateIndexIfNotExists(ctx, pruner.IndexName, fields.DeleteAtHeight.String(), aerospike.NUMERIC))
	require.NoError(t, store.WaitForIndexReady(ctx, pruner.IndexName))

	svc, err := store.GetPrunerService()
	require.NoError(t, err)

	_, err = svc.(*pruner.Service).PruneWithPartitions(ctx, 5000, "bodyless-prune", 1)
	require.NoError(t, err)

	for name, parent := range parents {
		key, err := aerospike.NewKey(store.namespace, store.setName, parent.TxIDChainHash()[:])
		require.NoError(t, err)

		exists, err := store.client.Exists(nil, key)
		require.NoError(t, err)
		require.False(t, exists, "%s record is pruned", name)
	}
}
