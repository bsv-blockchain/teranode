package aerospike_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-batcher/v2"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/teranode/daemon"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranodeaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	testutil "github.com/bsv-blockchain/teranode/test"
	utxo2 "github.com/bsv-blockchain/teranode/test/longtest/stores/utxo"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// go test -v -tags test_aerospike ./test/...

func TestStore_GetBinsToStore(t *testing.T) {
	s := teranodeaerospike.Store{}
	s.SetUtxoBatchSize(100)
	s.SetSettings(test.CreateBaseTestSettings(t))

	t.Run("TestStore_GetBinsToStore empty", func(t *testing.T) {
		tx := &bt.Tx{}
		bins, err := s.GetBinsToStore(tx, 0, nil, nil, nil, false, tx.TxIDChainHash(), false, false, false, false, lane.None, nil)
		require.Error(t, err)
		require.Nil(t, bins)
	})

	t.Run("TestStore_GetBinsToStore", func(t *testing.T) {
		teranodeaerospike.InitPrometheusMetrics()

		// read a hex file from os
		txHex, err := os.ReadFile("testdata/fbebcc148e40cb6c05e57c6ad63abd49d5e18b013c82f704601bc4ba567dfb90.hex")
		require.NoError(t, err)

		tx, err := bt.NewTxFromString(string(txHex))
		require.NoError(t, err)

		bins, err := s.GetBinsToStore(tx, 0, nil, nil, nil, false, tx.TxIDChainHash(), false, false, false, false, lane.None, nil)
		require.NoError(t, err)
		require.NotNil(t, bins)

		// check the bins
		require.Equal(t, 1, len(bins))

		utxos, _ := utxo.GetUtxoHashes(tx)

		var blockIDs []uint32
		var blockHeights []uint32
		var subtreeIdxs []int

		expectedBinValues := map[string]aerospike.Value{
			fields.Version.String():        aerospike.NewIntegerValue(int(tx.Version)),
			fields.LockTime.String():       aerospike.NewIntegerValue(int(tx.LockTime)),
			fields.Fee.String():            aerospike.NewIntegerValue(187),
			fields.SizeInBytes.String():    aerospike.NewIntegerValue(tx.Size()),
			fields.ExtendedSize.String():   aerospike.NewIntegerValue(len(tx.ExtendedBytes())),
			fields.SpentUtxos.String():     aerospike.NewIntegerValue(0),
			fields.TotalUtxos.String():     aerospike.NewIntegerValue(2),
			fields.RecordUtxos.String():    aerospike.NewIntegerValue(2),
			fields.TotalExtraRecs.String(): aerospike.NewIntegerValue(0),
			fields.IsCoinbase.String():     aerospike.BoolValue(false),
			fields.Utxos.String(): aerospike.NewListValue([]interface{}{
				aerospike.BytesValue(utxos[0].CloneBytes()),
				aerospike.BytesValue(utxos[1].CloneBytes()),
			}),
			fields.Inputs.String(): aerospike.NewListValue([]interface{}{
				tx.Inputs[0].ExtendedBytes(false),
				tx.Inputs[1].ExtendedBytes(false),
			}),
			fields.Outputs.String(): aerospike.NewListValue([]interface{}{
				tx.Outputs[0].Bytes(),
				tx.Outputs[1].Bytes(),
			}),
			fields.BlockIDs.String():     aerospike.NewValue(blockIDs),
			fields.BlockHeights.String(): aerospike.NewValue(blockHeights),
			fields.SubtreeIdxs.String():  aerospike.NewValue(subtreeIdxs),
			fields.Conflicting.String():  aerospike.BoolValue(false),
			fields.Locked.String():       aerospike.BoolValue(false),
			fields.TxID.String():         aerospike.BytesValue(tx.TxIDChainHash().CloneBytes()),
		}

		// check the bin values
		for _, v := range bins[0] {
			if _, ok := expectedBinValues[v.Name]; ok {
				assert.Equal(t, expectedBinValues[v.Name], v.Value, "expected %v, got %v, for bin name: %s", expectedBinValues[v.Name], v.Value, v.Name)

				continue
			}

			if v.Name == fields.CreatedAt.String() {
				assert.GreaterOrEqual(t, v.Value, aerospike.NewIntegerValue(0))

				continue
			}

			if v.Name == fields.UnminedSince.String() {
				assert.Equal(t, v.Value, aerospike.NewIntegerValue(0))

				continue
			}

			t.Errorf("unexpected bin name: %s", v.Name)
		}
	})

	t.Run("TestStore_GetBinsToStore very large", func(t *testing.T) {
		t.Skip("Skipping test with missing tx.")

		// read a hex file from os
		txHex, err := os.ReadFile("testdata/337e211af7bcf90470ead4f92910b2990b635dcab8414bf5849f3b1e25800b0c_extended.hex")
		require.NoError(t, err)

		tx, err := bt.NewTxFromString(string(txHex))
		require.NoError(t, err)

		// external should be set by the aerospike create function for huge txs
		external := len(tx.ExtendedBytes()) > teranodeaerospike.MaxTxSizeInStoreInBytes

		bins, err := s.GetBinsToStore(tx, 0, nil, nil, nil, external, tx.TxIDChainHash(), false, false, false, false, lane.None, nil)
		require.NoError(t, err)
		require.NotNil(t, bins)
	})

	t.Run("coinbase tx with conflicting and locked", func(t *testing.T) {
		teranodeaerospike.InitPrometheusMetrics()

		// read a hex file from os
		txHex, err := os.ReadFile("testdata/fbebcc148e40cb6c05e57c6ad63abd49d5e18b013c82f704601bc4ba567dfb90.hex")
		require.NoError(t, err)

		tx, err := bt.NewTxFromString(string(txHex))
		require.NoError(t, err)

		// external should be set by the aerospike create function for huge txs
		external := len(tx.ExtendedBytes()) > teranodeaerospike.MaxTxSizeInStoreInBytes

		bins, err := s.GetBinsToStore(tx, 0, nil, nil, nil, external, tx.TxIDChainHash(), true, true, true, false, lane.None, nil)
		require.NoError(t, err)
		require.NotNil(t, bins)

		// check the bins
		require.Equal(t, 1, len(bins))
		require.Equal(t, 22, len(bins[0]))

		hasCoinbase := false
		hasConflicting := false
		hasLocked := false

		for _, bin := range bins[0] {
			if bin.Name == fields.IsCoinbase.String() {
				hasCoinbase = true
				assert.Equal(t, aerospike.BoolValue(true), bin.Value)
			}
			if bin.Name == fields.Conflicting.String() {
				hasConflicting = true
				assert.Equal(t, aerospike.BoolValue(true), bin.Value)
			}
			if bin.Name == fields.Locked.String() {
				hasLocked = true
				assert.Equal(t, aerospike.BoolValue(true), bin.Value)
			}
		}

		assert.True(t, hasCoinbase)
		assert.True(t, hasConflicting)
		assert.True(t, hasLocked)
	})
}

// TestStore_GetBinsToStore_UnspendableTransactionExpires verifies that a mined
// transaction with no spendable outputs (e.g. an OP_RETURN-only data-carrier
// transaction) is assigned a deleteAtHeight at creation time so the pruner can
// expire it after the retention window.
//
// Such transactions never transition to "all spent" via the spend path (there
// is nothing spendable to spend), and when they are created already-mined during
// block validation they also bypass setMined - the other place that assigns a
// deleteAtHeight. Without this, the record is never eligible for pruning and is
// retained in the UTXO store forever. We only want truly spendable outputs to be
// retained indefinitely.
func TestStore_GetBinsToStore_UnspendableTransactionExpires(t *testing.T) {
	teranodeaerospike.InitPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)

	retention := tSettings.GetUtxoStoreSpentDeleteRetention()
	require.Greater(t, retention, uint32(0), "test requires a non-zero block height retention")

	s := teranodeaerospike.Store{}
	s.SetUtxoBatchSize(100)
	s.SetSettings(tSettings)

	const minedHeight = uint32(1000)

	findBin := func(t *testing.T, bins [][]*aerospike.Bin, name string) (aerospike.Value, bool) {
		t.Helper()
		require.NotEmpty(t, bins)
		for _, b := range bins[0] {
			if b.Name == name {
				return b.Value, true
			}
		}

		return nil, false
	}

	// opReturnOnlyTx builds a transaction whose only output is an OP_RETURN data
	// output, i.e. a transaction with zero spendable outputs (recordUtxos == 0).
	opReturnOnlyTx := func(t *testing.T) *bt.Tx {
		t.Helper()
		txHex, err := os.ReadFile("testdata/fbebcc148e40cb6c05e57c6ad63abd49d5e18b013c82f704601bc4ba567dfb90.hex")
		require.NoError(t, err)
		tx, err := bt.NewTxFromString(string(txHex))
		require.NoError(t, err)

		tx.Outputs = []*bt.Output{}
		require.NoError(t, tx.AddOpReturnOutput([]byte("teranode op_return data carrier")))
		require.False(t, utxo.ShouldStoreOutputAsUTXO(tx.Outputs[0], minedHeight, tSettings.ChainCfgParams.GenesisActivationHeight),
			"sanity: the op_return output must be unspendable")

		return tx
	}

	t.Run("mined unspendable tx is given a deleteAtHeight", func(t *testing.T) {
		tx := opReturnOnlyTx(t)

		bins, err := s.GetBinsToStore(tx, minedHeight,
			[]uint32{1}, []uint32{minedHeight}, []int{0},
			false, tx.TxIDChainHash(), false, false, false, false, lane.None, nil)
		require.NoError(t, err)

		dah, ok := findBin(t, bins, fields.DeleteAtHeight.String())
		require.True(t, ok, "a mined tx with no spendable outputs must have a deleteAtHeight so the pruner can expire it")
		assert.Equal(t, aerospike.NewIntegerValue(int(minedHeight+retention)), dah)

		_, hasUnmined := findBin(t, bins, fields.UnminedSince.String())
		assert.False(t, hasUnmined, "a mined tx must not carry an unminedSince marker")
	})

	t.Run("unmined unspendable tx is not expired", func(t *testing.T) {
		tx := opReturnOnlyTx(t)

		bins, err := s.GetBinsToStore(tx, minedHeight,
			nil, nil, nil,
			false, tx.TxIDChainHash(), false, false, false, false, lane.None, nil)
		require.NoError(t, err)

		_, ok := findBin(t, bins, fields.DeleteAtHeight.String())
		assert.False(t, ok, "an unmined tx must not be given a deleteAtHeight - it is not in a block yet")

		_, hasUnmined := findBin(t, bins, fields.UnminedSince.String())
		assert.True(t, hasUnmined, "an unmined tx must carry an unminedSince marker")
	})

	t.Run("mined spendable tx is not expired at creation", func(t *testing.T) {
		txHex, err := os.ReadFile("testdata/fbebcc148e40cb6c05e57c6ad63abd49d5e18b013c82f704601bc4ba567dfb90.hex")
		require.NoError(t, err)
		tx, err := bt.NewTxFromString(string(txHex))
		require.NoError(t, err)

		bins, err := s.GetBinsToStore(tx, minedHeight,
			[]uint32{1}, []uint32{minedHeight}, []int{0},
			false, tx.TxIDChainHash(), false, false, false, false, lane.None, nil)
		require.NoError(t, err)

		_, ok := findBin(t, bins, fields.DeleteAtHeight.String())
		assert.False(t, ok, "a tx with spendable outputs must only get a deleteAtHeight once those outputs are spent, not at creation")
	})
}

// TestCreateMinedUnspendableGetsDAH is the end-to-end counterpart to
// TestStore_GetBinsToStore_UnspendableTransactionExpires: it drives the real
// Create path with a transaction that is created already-mined (as happens
// during block validation / catchup) and whose only output is an OP_RETURN, and
// asserts the persisted record carries a deleteAtHeight so the pruner can expire
// it. Before the fix this record had no deleteAtHeight and was retained forever.
func TestCreateMinedUnspendableGetsDAH(t *testing.T) {
	t.Parallel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	retention := tSettings.GetUtxoStoreSpentDeleteRetention()
	require.Greater(t, retention, uint32(0), "test requires a non-zero block height retention")

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	teranodeaerospike.InitPrometheusMetrics()

	// Build an OP_RETURN-only transaction: real inputs, a single unspendable
	// (zero spendable outputs) OP_RETURN output.
	txHex, err := os.ReadFile("testdata/fbebcc148e40cb6c05e57c6ad63abd49d5e18b013c82f704601bc4ba567dfb90.hex")
	require.NoError(t, err)
	tx, err := bt.NewTxFromString(string(txHex))
	require.NoError(t, err)
	tx.Outputs = []*bt.Output{}
	require.NoError(t, tx.AddOpReturnOutput([]byte("teranode op_return data carrier")))

	const minedHeight = uint32(1000)

	// Create the transaction already-mined, mirroring the block-validation path.
	_, err = store.Create(ctx, tx, minedHeight, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{
		BlockID: 1, BlockHeight: minedHeight, SubtreeIdx: 0, OnLongestChain: true,
	}))
	require.NoError(t, err)

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash().CloneBytes())
	require.NoError(t, err)

	response, err := client.Get(nil, key)
	require.NoError(t, err)
	require.NotNil(t, response)

	assert.Equal(t, 0, response.Bins[fields.RecordUtxos.String()], "tx must have no spendable outputs")
	assert.Equal(t, int(minedHeight+retention), response.Bins[fields.DeleteAtHeight.String()],
		"a mined unspendable tx must be assigned deleteAtHeight = minedHeight + retention so the pruner can expire it")
}

// A transaction stored as the loser of a double spend takes a delete height on its master at every
// lane step, on both create routes.
func TestCreateConflictingDAHByLaneStep(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 4

	retention := tSettings.GetUtxoStoreSpentDeleteRetention()
	require.Greater(t, retention, uint32(0))

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)
	require.NoError(t, store.SetBlockHeight(1000))

	seed := uint32(700)

	for _, step := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationLanes} {
		for route, outputs := range map[string]int{"one record": 1, "paged and external": 6} {
			seed++

			t.Run(fmt.Sprintf("%s at %s", route, step), func(t *testing.T) {
				atLaneStep(t, tSettings, step)

				// At lanes a conflicting create puts its name on each parent, so the parent is stored.
				parent := laneParent(t, seed, 6)
				_, err := store.Create(ctx, parent, 999, utxo.WithLanePosition(lane.Pack(6, uint64(seed))))
				require.NoError(t, err)

				tx := laneChild(t, parent, 0, 1, 2, 3, 4, 5)
				tx.Outputs = tx.Outputs[:0]
				for range outputs {
					require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))
				}

				_, err = store.Create(ctx, tx, 1000, utxo.WithConflicting(true), utxo.WithLanePosition(lane.Pack(7, uint64(seed))))
				require.NoError(t, err)

				dah, ok := recordBin(t, client, store, tx, 0, fields.DeleteAtHeight)

				require.True(t, ok, "a delete height")
				require.Equal(t, int(1000+retention), dah)

				if outputs > 4 {
					page, ok := recordBin(t, client, store, tx, 1, fields.DeleteAtHeight)
					require.False(t, ok, "a create stamps no page, has %v", page)
				}
			})
		}
	}
}

func TestStore_StoreTransactionExternally(t *testing.T) {
	t.Parallel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, db, ctx, deferFn := initAerospike(t, tSettings, logger)

	t.Cleanup(func() {
		deferFn()
	})

	t.Run("TestStore_StoreTransactionExternally", func(t *testing.T) {
		s := setupStore(t, client)

		tSettings := test.CreateBaseTestSettings(t)
		s.SetSettings(tSettings)

		teranodeaerospike.InitPrometheusMetrics()

		tx := uniqueTx(readTransaction(t, "testdata/fbebcc148e40cb6c05e57c6ad63abd49d5e18b013c82f704601bc4ba567dfb90.hex"))
		bItem, binsToStore := prepareBatchStoreItem(t, s, tx, 0, []uint32{}, []uint32{}, []int{})

		// bItem.RecvDone() returns as soon as StoreTransactionExternally signals
		// done, but the goroutine still has deferred cleanup to run (releaseLock
		// issues an Aerospike Delete). Wait for the goroutine itself so that
		// work finishes before the outer t.Cleanup closes the client — otherwise
		// Client.Close races with the in-flight Delete on the partition map.
		storeDone := make(chan struct{})
		go func() {
			defer close(storeDone)
			s.StoreTransactionExternally(ctx, bItem, binsToStore)
		}()

		err := bItem.RecvDone()
		require.NoError(t, err)

		key, err := aerospike.NewKey(db.GetNamespace(), db.GetName(), bItem.GetTxHash().CloneBytes())
		require.NoError(t, err)

		value, err := client.Get(util.GetAerospikeReadPolicy(tSettings), key)
		require.NoError(t, err)

		assert.Equal(t, true, value.Bins[fields.External.String()])
		assert.Nil(t, value.Bins[fields.Inputs.String()])
		assert.Nil(t, value.Bins[fields.Outputs.String()])

		exists, err := s.GetExternalStore().Exists(ctx, bItem.GetTxHash().CloneBytes(), fileformat.FileTypeTx)
		require.NoError(t, err)
		assert.True(t, exists)

		// DAH is now managed centrally by pruner service, not by blob stores

		<-storeDone
	})

	t.Run("TestStore_StoreTransactionExternally - no utxos", func(t *testing.T) {
		s := setupStore(t, client)

		teranodeaerospike.InitPrometheusMetrics()

		tSettings := test.CreateBaseTestSettings(t)
		s.SetSettings(tSettings)

		tx := uniqueTx(readTransaction(t, "testdata/fbebcc148e40cb6c05e57c6ad63abd49d5e18b013c82f704601bc4ba567dfb90.hex"))
		tx.Outputs = []*bt.Output{}
		_ = tx.AddOpReturnOutput([]byte("test"))
		bItem, binsToStore := prepareBatchStoreItem(t, s, tx, 0, []uint32{}, []uint32{}, []int{})

		storeDone := make(chan struct{})
		go func() {
			defer close(storeDone)
			s.StoreTransactionExternally(ctx, bItem, binsToStore)
		}()

		err := bItem.RecvDone()
		require.NoError(t, err)

		key, err := aerospike.NewKey(db.GetNamespace(), db.GetName(), bItem.GetTxHash().CloneBytes())
		require.NoError(t, err)

		value, err := client.Get(util.GetAerospikeReadPolicy(tSettings), key)
		require.NoError(t, err)

		assert.Equal(t, true, value.Bins[fields.External.String()])
		assert.Nil(t, value.Bins[fields.Inputs.String()])
		assert.Nil(t, value.Bins[fields.Outputs.String()])

		exists, err := s.GetExternalStore().Exists(ctx, bItem.GetTxHash().CloneBytes(), fileformat.FileTypeTx)
		require.NoError(t, err)
		assert.True(t, exists)

		// DAH is now managed centrally by pruner service, not by blob stores

		<-storeDone
	})
}

func TestStore_StorePartialTransactionExternally(t *testing.T) {
	t.Parallel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)

	t.Cleanup(func() {
		deferFn()
	})

	t.Run("TestStore_StorePartialTransactionExternally", func(t *testing.T) {
		s := setupStore(t, client)

		tSettings := test.CreateBaseTestSettings(t)
		s.SetSettings(tSettings)

		teranodeaerospike.InitPrometheusMetrics()

		tx := uniqueTx(readTransaction(t, "testdata/fbebcc148e40cb6c05e57c6ad63abd49d5e18b013c82f704601bc4ba567dfb90.hex"))
		bItem, binsToStore := prepareBatchStoreItem(t, s, tx, 0, []uint32{}, []uint32{}, []int{})

		storeDone := make(chan struct{})
		go func() {
			defer close(storeDone)
			s.StorePartialTransactionExternally(ctx, bItem, binsToStore)
		}()

		err := bItem.RecvDone()
		require.NoError(t, err)

		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), bItem.GetTxHash().CloneBytes())
		require.NoError(t, err)

		value, err := client.Get(util.GetAerospikeReadPolicy(tSettings), key)
		require.NoError(t, err)

		assert.Equal(t, true, value.Bins[fields.External.String()])
		assert.Nil(t, value.Bins[fields.Inputs.String()])
		assert.Nil(t, value.Bins[fields.Outputs.String()])

		exists, err := s.GetExternalStore().Exists(ctx, bItem.GetTxHash().CloneBytes(), fileformat.FileTypeOutputs)
		require.NoError(t, err)
		assert.True(t, exists)

		<-storeDone
	})
}

func BenchmarkStore_Create(b *testing.B) {
	benchmarkStoreCreate(b, nil)
}

// BatchStoreItem is allocated once per create, so a new field must not make it bigger.
// The create-first attempt token (attempt, 24 bytes) took it from 144 to 168 bytes. The creating
// flag beside it fits in the padding of the other flags.
func TestBatchStoreItemSize(t *testing.T) {
	// 176, the whole of the 176-byte size class it was already in at 168; createdAfter took the rest.
	require.Equal(t, uintptr(176), unsafe.Sizeof(teranodeaerospike.BatchStoreItem{}))
}

// BenchmarkStore_CreateLanePosition is BenchmarkStore_Create with the store taking a position from
// a source on every create. The batch send is stubbed, so this holds the option parse, Take and the
// hand-off to the batcher; the bin's own cost is BenchmarkStore_GetBinsToStoreLanePosition.
func BenchmarkStore_CreateLanePosition(b *testing.B) {
	benchmarkStoreCreate(b, benchLanePositions{})
}

type benchLanePositions struct{}

func (benchLanePositions) Next(context.Context) (uint64, error) { return lane.Pack(7, 41_000), nil }

func benchmarkStoreCreate(b *testing.B, source utxo.LanePositionSource) {
	teranodeaerospike.InitPrometheusMetrics()

	// read a hex file from os
	txHex, err := os.ReadFile("testdata/fbebcc148e40cb6c05e57c6ad63abd49d5e18b013c82f704601bc4ba567dfb90.hex")
	require.NoError(b, err)

	tx, err := bt.NewTxFromString(string(txHex))
	require.NoError(b, err)

	s := &teranodeaerospike.Store{}
	s.SetUtxoBatchSize(100)

	sendStoreBatch := func(batch []*teranodeaerospike.BatchStoreItem) {
		// do nothing
		for _, item := range batch {
			item.SendDone(nil)
		}
	}
	s.SetStoreBatcher(batcher.New(100, 1, sendStoreBatch, true))
	s.SetLanePositionSource(source)

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err = s.Create(context.Background(), tx, 0)
		require.NoError(b, err)
	}
}

// BenchmarkStore_GetBinsToStoreLanePosition builds a record's bins without and
// with a lane position: the flag-on cost of the one extra bin.
func BenchmarkStore_GetBinsToStoreLanePosition(b *testing.B) {
	txHex, err := os.ReadFile("testdata/fbebcc148e40cb6c05e57c6ad63abd49d5e18b013c82f704601bc4ba567dfb90.hex")
	require.NoError(b, err)

	tx, err := bt.NewTxFromString(string(txHex))
	require.NoError(b, err)

	s := &teranodeaerospike.Store{}
	s.SetUtxoBatchSize(100)
	s.SetSettings(test.CreateBaseTestSettings(b))

	for _, c := range []struct {
		name string
		pos  uint64
	}{{"off", lane.None}, {"on", lane.Pack(7, 41_000)}} {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				if _, err := s.GetBinsToStore(tx, 0, nil, nil, nil, false, tx.TxIDChainHash(), false, false, false, false, c.pos, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestStore_TwoPhaseCommit(t *testing.T) {
	var td *daemon.TestDaemon
	var err error

	// Retry up to 3 times with random delays to reduce port conflicts
	for attempt := 0; attempt < 3; attempt++ {
		// Add random delay to reduce the chance of simultaneous port allocation
		if attempt > 0 {
			cryptoRand := make([]byte, 2)
			_, err := rand.Read(cryptoRand)
			if err != nil {
				t.Fatalf("failed to generate random delay: %v", err)
			}
			delay := time.Duration(100+int(cryptoRand[0])%500) * time.Millisecond
			t.Logf("Retrying test setup after delay of %v (attempt %d)", delay, attempt+1)
			time.Sleep(delay)
		}

		// Try to create the test daemon
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Logf("Recovered from panic in TestStore_TwoPhaseCommit setup (attempt %d): %v", attempt+1, r)
				}
			}()

			td = daemon.NewTestDaemon(t, daemon.TestOptions{
				EnableRPC: true,
				SettingsOverrideFunc: testutil.ComposeSettings(
					testutil.SystemTestSettings(),
					func(s *settings.Settings) {
						s.Validator.UseLocalValidator = true
						s.TracingEnabled = true
						s.TracingSampleRate = 1.0
					},
				),
			})
		}()

		// If successful, break out of retry loop
		if td != nil {
			break
		}
	}

	// If all attempts failed, skip the test
	if td == nil {
		t.Skip("Failed to create test daemon after 3 attempts, likely due to port conflicts")
		return
	}

	defer td.Stop(t)

	// set run state
	err = td.BlockchainClient.Run(td.Ctx, "test")
	require.NoError(t, err)

	// Generate 11 blocks directly via BlockAssemblyClient (avoids RPC catchup issues)
	err = td.BlockAssemblyClient.GenerateBlocks(td.Ctx, &blockassembly_api.GenerateBlocksRequest{Count: 11})
	require.NoError(t, err)

	// Fetch block 1 for the coinbase transaction
	block1, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), block1.Height)

	tx := td.CreateTransaction(t, block1.CoinbaseTx)

	txMeta, _, err := td.UtxoStore.SpendAndCreate(td.Ctx, tx, 0, utxo.WithCreateOnly())
	require.NoError(t, err)

	// err = td.PropagationClient.ProcessTransaction(td.Ctx, tx)
	// require.NoError(t, err)

	// data, err := td.UtxoStore.Get(td.Ctx, tx.TxIDChainHash())
	// require.NoError(t, err)

	t.Logf("%v", txMeta)
}

// TestSpendAndCreateKeepsSpendsWhenCreateInDoubt keeps spends when the child
// write lands, and releases a lock-only write after an in-doubt timeout so a
// retry can safely create the child.
func TestSpendAndCreateKeepsSpendsWhenCreateInDoubt(t *testing.T) {
	t.Parallel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 4

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	// A copy of tests.Tx with a txid of its own: the server is shared with other tests.
	root := uniqueTx(tests.Tx.Clone())

	_, _, err := store.SpendAndCreate(ctx, root, 1000, utxo.WithCreateOnly())
	require.NoError(t, err)

	in := root.Outputs[0]

	child := uniqueTx(bt.NewTx())
	require.NoError(t, child.From(root.TxIDChainHash().String(), 0, in.LockingScript.String(), in.Satoshis))
	child.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00, 0x48, 0x30, 0x45})
	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", in.Satoshis-1_000))

	// Run every batch for real, then report a batch that writes a record as
	// in doubt. The spends go through as calls of a store function and are left alone.
	store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		realErr := client.BatchOperate(policy, records)

		for _, rec := range records {
			if _, isWrite := rec.(*aerospike.BatchWrite); isWrite && !isStoreCall(rec) {
				return &aerospike.AerospikeError{ResultCode: types.TIMEOUT, InDoubt: true}
			}
		}

		return realErr
	})
	t.Cleanup(func() { store.SetBatchOperateFn(nil) })

	_, spends, err := store.SpendAndCreate(ctx, child, store.GetBlockHeight()+1)
	require.Error(t, err)
	require.True(t, utxo.IsCreateOutcomeUnknown(err), "an in-doubt create must leave the outcome unknown: %v", err)
	require.Len(t, spends, 1, "the spends stay in effect and are returned")

	store.SetBatchOperateFn(nil)

	_, err = store.Get(ctx, child.TxIDChainHash())
	require.NoError(t, err, "the write landed, so the transaction is stored")

	utxoHash, err := util.UTXOHashFromOutput(root.TxIDChainHash(), in, 0)
	require.NoError(t, err)

	resp, err := store.GetSpend(ctx, &utxo.Spend{TxID: root.TxIDChainHash(), Vout: 0, UTXOHash: utxoHash})
	require.NoError(t, err)
	require.NotNil(t, resp.SpendingData, "the parent coin must stay spent by the stored transaction")
	require.Equal(t, child.TxIDChainHash().String(), resp.SpendingData.TxID.String())

	t.Run("lock write lands before timeout", func(t *testing.T) {
		root := uniqueTx(tests.Tx.Clone())
		_, _, err := store.SpendAndCreate(ctx, root, 1000, utxo.WithCreateOnly())
		require.NoError(t, err)

		in := root.Outputs[0]
		child := uniqueTx(bt.NewTx())
		require.NoError(t, child.From(root.TxIDChainHash().String(), 0, in.LockingScript.String(), in.Satoshis))
		child.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00, 0x48, 0x30, 0x45})
		for i := 0; i < 5; i++ {
			require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", (in.Satoshis-1_000)/5))
		}

		var lockWrites atomic.Int32
		var lockKey *aerospike.Key
		store.SetLockPutFn(func(policy *aerospike.WritePolicy, key *aerospike.Key, bins ...*aerospike.Bin) aerospike.Error {
			attempt := lockWrites.Add(1)
			lockKey = key
			err := client.PutBins(policy, key, bins...)
			if err == nil && attempt == 1 {
				return &aerospike.AerospikeError{ResultCode: types.TIMEOUT, InDoubt: true}
			}
			return err
		})
		t.Cleanup(func() { store.SetLockPutFn(nil) })

		_, spends, err := store.SpendAndCreate(ctx, child, 1001, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 1001}))
		require.Error(t, err)
		require.True(t, errors.IsTransientLocalError(err), "the timeout remains a storage fault: %v", err)
		require.True(t, errors.IsRetryableError(err), "quick validation retries the timeout: %v", err)
		require.False(t, utxo.IsCreateOutcomeUnknown(err), "the lock alone cannot commit the child: %v", err)
		require.Empty(t, spends, "the first attempt must unspend the parent")
		require.NotNil(t, lockKey)
		lockRec, getErr := client.Get(nil, lockKey)
		require.Nil(t, lockRec, "the timed-out attempt's lock must be released")
		require.Error(t, getErr)

		_, spends, err = store.SpendAndCreate(ctx, child, 1001, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 1001}))
		require.NoError(t, err, "the retry can acquire the released lock and create the child")
		require.Len(t, spends, 1, "the successful retry keeps the parent spent")
		require.Equal(t, int32(2), lockWrites.Load())

		_, err = store.Get(ctx, child.TxIDChainHash())
		require.NoError(t, err)
		utxoHash, err := util.UTXOHashFromOutput(root.TxIDChainHash(), in, 0)
		require.NoError(t, err)
		resp, err := store.GetSpend(ctx, &utxo.Spend{TxID: root.TxIDChainHash(), Vout: 0, UTXOHash: utxoHash})
		require.NoError(t, err)
		require.NotNil(t, resp.SpendingData, "the parent coin must be spent by the stored child")
		require.Equal(t, child.TxIDChainHash().String(), resp.SpendingData.TxID.String())
	})
}

// TestCreateMinedReportsCreatingNotCleared covers a paginated transaction
// created already mined, as quick validation creates every transaction of a
// block below the checkpoint, whose clear of the creating bin fails. Nothing
// repeats a create that returned success, and setMined does not run for a
// transaction created mined unless it is found existing, so a success there
// could leave the records with the creating bin and every output on them
// refused with CREATING. The create must return a retryable error and keep the
// spends; a repeat must finish the clear.
func TestCreateMinedReportsCreatingNotCleared(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	const (
		blockHeight = 604315
		blockID     = 11
		// The parent spends the zero hash, so the store takes it for a
		// coinbase; spend it well past maturity.
		spendHeight = blockHeight + 1_000
	)

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Batch size 4 and 10 outputs: the master holds vouts 0-3, extra record 1
	// holds 4-7, extra record 2 holds 8-9.
	tSettings.UtxoStore.UtxoBatchSize = 4

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	// failClears fails the next n clears of the creating bin. A clear is the
	// only UPDATE_ONLY batch write a create sends; it fails before anything
	// is sent, so the records keep the bin. The external write runs in its own
	// goroutine beside the store's other batches, so the count is atomic.
	failClears := func(n int32) {
		var left atomic.Int32

		left.Store(n)

		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if len(records) > 0 {
				if write, ok := records[0].(*aerospike.BatchWrite); ok && write.Policy != nil &&
					write.Policy.RecordExistsAction == aerospike.UPDATE_ONLY && left.Add(-1) >= 0 {
					return &aerospike.AerospikeError{ResultCode: types.SERVER_NOT_AVAILABLE}
				}
			}

			return client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })
	}

	hasCreatingBin := func(t *testing.T, tx *bt.Tx, recordIdx uint32) bool {
		t.Helper()

		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(tx.TxIDChainHash(), recordIdx))
		require.NoError(t, err)

		rec, err := client.Get(nil, key)
		require.NoError(t, err)
		require.NotNil(t, rec, "record %d of %s must exist", recordIdx, tx.TxIDChainHash())

		_, ok := rec.Bins[fields.Creating.String()]

		return ok
	}

	spendVout := func(parent *bt.Tx, vout uint32) error {
		out := parent.Outputs[vout]

		child := bt.NewTx()
		require.NoError(t, child.From(parent.TxIDChainHash().String(), vout, out.LockingScript.String(), out.Satoshis))
		child.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00, 0x48, 0x30, 0x45})
		require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", out.Satoshis-100))

		_, err := store.Spend(ctx, child, spendHeight)

		return err
	}

	mined := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: blockHeight})

	requireCreatingNotCleared := func(t *testing.T, err error) {
		t.Helper()

		require.Error(t, err)
		require.NotErrorIs(t, err, errors.ErrTxExists, "a failed clear must not read as a finished create")
		require.True(t, errors.IsRetryableError(err), "the caller must repeat the create: %v", err)
		require.True(t, utxo.IsCreateOutcomeUnknown(err), "the records are stored, so the spends must stay: %v", err)
	}

	requireAllCleared := func(t *testing.T, parent *bt.Tx) {
		t.Helper()

		for idx := uint32(0); idx <= 2; idx++ {
			require.Falsef(t, hasCreatingBin(t, parent, idx), "record %d must lose the creating bin", idx)
		}

		// One output on each record: master, extra 1, extra 2.
		for _, vout := range []uint32{0, 5, 9} {
			require.NoErrorf(t, spendVout(parent, vout), "vout %d must be spendable", vout)
		}
	}

	t.Run("repeat finishes the clear", func(t *testing.T) {

		parent := createTransactionWithOutputs(10)

		failClears(1)

		_, err := store.Create(ctx, parent, blockHeight, mined)
		requireCreatingNotCleared(t, err)
		require.ErrorContains(t, err, "failed to unlock child records", "the error carries the clear's own failure")

		require.True(t, hasCreatingBin(t, parent, 2), "the failed clear leaves the bin on the extra record")
		require.ErrorIs(t, spendVout(parent, 9), errors.ErrTxCreating, "an output on the extra record is refused until the clear is done")

		_, err = store.Create(ctx, parent, blockHeight, mined)
		require.ErrorIs(t, err, errors.ErrTxExists, "the repeat finds the records and finishes the clear")

		requireAllCleared(t, parent)
	})

	t.Run("repeat whose clear fails reports it again", func(t *testing.T) {

		parent := createTransactionWithOutputs(10)

		failClears(2)

		_, err := store.Create(ctx, parent, blockHeight, mined)
		requireCreatingNotCleared(t, err)

		// The repeat finds the master record; its failed clear must not come
		// back as ErrTxExists, which the caller reads as done.
		_, err = store.Create(ctx, parent, blockHeight, mined)
		requireCreatingNotCleared(t, err)

		_, err = store.Create(ctx, parent, blockHeight, mined)
		require.ErrorIs(t, err, errors.ErrTxExists)

		requireAllCleared(t, parent)
	})

	t.Run("create with no mined info still succeeds", func(t *testing.T) {

		parent := createTransactionWithOutputs(10)

		// A validator create keeps its recovery paths: the transaction is seen
		// again in a subtree, or setMined runs when its block is mined.
		failClears(1)

		_, err := store.Create(ctx, parent, blockHeight)
		require.NoError(t, err)
		require.True(t, hasCreatingBin(t, parent, 2))
	})

	t.Run("repeat with no mined info whose clear fails still reports exists", func(t *testing.T) {

		parent := createTransactionWithOutputs(10)

		failClears(2)

		_, err := store.Create(ctx, parent, blockHeight)
		require.NoError(t, err)

		// The repeat path keeps the same gate as the first write: only a
		// mined create turns a failed clear into an error.
		_, err = store.Create(ctx, parent, blockHeight)
		require.ErrorIs(t, err, errors.ErrTxExists)
		require.True(t, hasCreatingBin(t, parent, 2))
	})

	t.Run("held lock is not reported as exists to a mined create", func(t *testing.T) {

		parent := createTransactionWithOutputs(10)

		// A lock record left in place, as when an earlier attempt's release
		// failed: it lives out its TTL, and a repeat inside that window never
		// reaches the clear.
		lockKey, keyErr := aerospike.NewKey(store.GetNamespace(), store.GetName(),
			uaerospike.CalculateKeySourceInternal(parent.TxIDChainHash(), teranodeaerospike.LockRecordIndex))
		require.NoError(t, keyErr)
		require.NoError(t, client.PutBins(nil, lockKey, aerospike.NewBin("lock_token", "left-behind")))

		_, err := store.Create(ctx, parent, blockHeight, mined)
		requireCreatingNotCleared(t, err)
		require.ErrorContains(t, err, "transaction creation in progress or already exists", "the error carries the lock's own answer")

		// Control: a validator create keeps today's answer.
		_, err = store.Create(ctx, parent, blockHeight)
		require.ErrorIs(t, err, errors.ErrTxExists)

		deleted, delErr := client.Delete(nil, lockKey)
		require.Nil(t, delErr)
		require.True(t, deleted)

		_, err = store.Create(ctx, parent, blockHeight, mined)
		require.NoError(t, err, "once the lock is gone the repeat writes and clears the records")

		requireAllCleared(t, parent)
	})

	t.Run("held lock over a cleared transaction answers exists", func(t *testing.T) {

		parent := createTransactionWithOutputs(10)

		_, err := store.Create(ctx, parent, blockHeight, mined)
		require.NoError(t, err)
		requireAllCleared(t, parent)

		// The create finished but its lock release failed, so the lock waits out
		// its TTL over records that are already cleared.
		lockKey, keyErr := aerospike.NewKey(store.GetNamespace(), store.GetName(),
			uaerospike.CalculateKeySourceInternal(parent.TxIDChainHash(), teranodeaerospike.LockRecordIndex))
		require.NoError(t, keyErr)
		require.NoError(t, client.PutBins(nil, lockKey, aerospike.NewBin("lock_token", "left-behind")))

		_, err = store.Create(ctx, parent, blockHeight, mined)
		require.ErrorIs(t, err, errors.ErrTxExists, "a master with no creating bin means the clear finished")
		require.False(t, utxo.IsCreateOutcomeUnknown(err))
	})

	t.Run("held lock over a master still creating is reported", func(t *testing.T) {

		parent := createTransactionWithOutputs(10)

		failClears(1)

		_, err := store.Create(ctx, parent, blockHeight, mined)
		requireCreatingNotCleared(t, err)
		require.True(t, hasCreatingBin(t, parent, 0), "the failed clear leaves the bin on the master")

		lockKey, keyErr := aerospike.NewKey(store.GetNamespace(), store.GetName(),
			uaerospike.CalculateKeySourceInternal(parent.TxIDChainHash(), teranodeaerospike.LockRecordIndex))
		require.NoError(t, keyErr)
		require.NoError(t, client.PutBins(nil, lockKey, aerospike.NewBin("lock_token", "left-behind")))

		_, err = store.Create(ctx, parent, blockHeight, mined)
		requireCreatingNotCleared(t, err)
		require.ErrorContains(t, err, "transaction creation in progress or already exists", "the error carries the lock's own answer")
	})

	t.Run("lock write that fails for another reason is not outcome-unknown", func(t *testing.T) {

		parent := createTransactionWithOutputs(10)

		// The lock write fails before this call writes any record, so its error
		// is not marked outcome-unknown. Only a held lock turns into the
		// outcome-unknown error.
		var lockKey *aerospike.Key

		store.SetLockPutFn(func(policy *aerospike.WritePolicy, key *aerospike.Key, bins ...*aerospike.Bin) aerospike.Error {
			if policy == nil || key == nil || len(bins) == 0 {
				return &aerospike.AerospikeError{ResultCode: types.PARAMETER_ERROR}
			}

			lockKey = key

			return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
		})
		t.Cleanup(func() { store.SetLockPutFn(nil) })

		_, err := store.Create(ctx, parent, blockHeight, mined)
		require.Error(t, err)
		require.NotErrorIs(t, err, errors.ErrTxExists)
		require.False(t, utxo.IsCreateOutcomeUnknown(err), "nothing was written, so the outcome is known: %v", err)
		require.ErrorContains(t, err, "failed to acquire lock")
		require.True(t, errors.IsRetryableError(err), "a lock write that timed out is retried: %v", err)
		require.True(t, errors.IsTransientLocalError(err), "and is never a verdict on a block: %v", err)
		require.NotNil(t, lockKey, "the lock write went through the hook")

		lockRec, getErr := client.Get(nil, lockKey)
		require.Nil(t, lockRec, "acquireLock writes no lock of its own beside the hook")
		require.NotNil(t, getErr)

		store.SetLockPutFn(nil)

		_, err = store.Get(ctx, parent.TxIDChainHash())
		require.ErrorIs(t, err, errors.ErrTxNotFound, "the failed lock write stores nothing")
	})
}

// TestCreateMinedReportsCreatingNotCleared_WithCreateFirstOn is the repeat case of
// TestCreateMinedReportsCreatingNotCleared with utxostore_useCreateFirstOrder on. The records of
// a mined create carry no attempt token: no create-first attempt wrote them, and no healer of
// create-first reaches them. The repeat must clear them, and must report a clear that fails,
// whatever the setting says.
func TestCreateMinedReportsCreatingNotCleared_WithCreateFirstOn(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 4
	tSettings.UtxoStore.UseCreateFirstOrder = true

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)
	cleanDB(t, client)

	const (
		blockHeight = 604315
		blockID     = 11
		spendHeight = blockHeight + 1_000
	)

	var left atomic.Int32

	left.Store(2)

	store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		if write, ok := records[0].(*aerospike.BatchWrite); ok && write.Policy != nil &&
			write.Policy.RecordExistsAction == aerospike.UPDATE_ONLY && left.Add(-1) >= 0 {
			return &aerospike.AerospikeError{ResultCode: types.SERVER_NOT_AVAILABLE}
		}

		return client.BatchOperate(policy, records)
	})
	t.Cleanup(func() { store.SetBatchOperateFn(nil) })

	parent := createTransactionWithOutputs(10)
	mined := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: blockHeight})

	for try := 0; try < 2; try++ {
		_, err := store.Create(ctx, parent, blockHeight, mined)
		require.Error(t, err, "try %d", try)
		require.NotErrorIs(t, err, errors.ErrTxExists, "try %d: a failed clear must not read as a finished create", try)
		require.True(t, errors.IsRetryableError(err), "try %d: the caller must repeat the create: %v", try, err)
	}

	_, err := store.Create(ctx, parent, blockHeight, mined)
	require.ErrorIs(t, err, errors.ErrTxExists, "the repeat finds the records and finishes the clear")

	for idx := uint32(0); idx <= 2; idx++ {
		key, keyErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parent.TxIDChainHash(), idx))
		require.NoError(t, keyErr)

		rec, getErr := client.Get(nil, key)
		require.NoError(t, getErr)
		require.NotContains(t, rec.Bins, fields.Creating.String(), "record %d must lose the creating bin", idx)
	}

	out := parent.Outputs[9]

	child := bt.NewTx()
	require.NoError(t, child.From(parent.TxIDChainHash().String(), 9, out.LockingScript.String(), out.Satoshis))
	child.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00, 0x48, 0x30, 0x45})
	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", out.Satoshis-100))

	_, err = store.Spend(ctx, child, spendHeight)
	require.NoError(t, err, "an output on an extra record must be spendable")
}

// TestCreateWithoutParentOutputs: a below-checkpoint create (utxo.WithSkipExtendedInputs) needs no
// parent output. It writes fee 0 and the outputs' own utxo hashes, inline or external.
func TestCreateWithoutParentOutputs(t *testing.T) {
	t.Parallel()

	for _, external := range []bool{false, true} {
		t.Run(fmt.Sprintf("external %t", external), func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.ExternalizeAllTransactions = external

			_, store, ctx, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
			t.Cleanup(deferFn)

			fx := newTxFixtures(t)

			_, err := store.Create(ctx, fx.tx, 100)
			require.NoError(t, err)

			// A create with parent outputs reads back with them.
			parentBack, err := store.Get(ctx, fx.tx.TxIDChainHash(), fields.Tx)
			require.NoError(t, err)
			require.True(t, parentBack.Tx.IsExtended())

			child := fx.spendTx.Clone()
			for _, input := range child.Inputs {
				input.PreviousTxScript = nil
				input.PreviousTxSatoshis = 0
			}

			child.SetExtended(false)
			require.False(t, child.IsExtended())

			_, err = store.Create(ctx, child, 101)
			require.Error(t, err, "without the option a create needs the parent outputs")

			created, err := store.Create(ctx, child, 101, utxo.WithSkipExtendedInputs(true))
			require.NoError(t, err)
			require.Equal(t, uint64(0), created.Fee)

			stored, err := store.Get(ctx, child.TxIDChainHash(), fields.Fee)
			require.NoError(t, err)
			require.Equal(t, uint64(0), stored.Fee)

			// Read back, the inputs carry no parent output, so decorating fetches the real one
			// (rewind and conflict handling hash it), as on the SQL store.
			readBack, err := store.Get(ctx, child.TxIDChainHash(), fields.Tx)
			require.NoError(t, err)
			require.Nil(t, readBack.Tx.Inputs[0].PreviousTxScript)

			for _, read := range [][]fields.FieldName{{fields.Inputs, fields.Outputs}, {fields.Outputs, fields.Inputs}} {
				parts, partsErr := store.Get(ctx, child.TxIDChainHash(), read...)
				require.NoError(t, partsErr)
				require.NotEmpty(t, parts.Tx.Inputs, "read %v", read)
				require.Nil(t, parts.Tx.Inputs[0].PreviousTxScript, "read %v", read)
			}

			require.NoError(t, store.PreviousOutputsDecorate(ctx, readBack.Tx))
			require.Equal(t, fx.tx.Outputs[0].LockingScript.Bytes(), readBack.Tx.Inputs[0].PreviousTxScript.Bytes())
			require.Equal(t, fx.tx.Outputs[0].Satoshis, readBack.Tx.Inputs[0].PreviousTxSatoshis)

			// Conflict handling hashes the same parent output.
			madeBy, err := store.SpendsMadeBy(ctx, *child.TxIDChainHash())
			require.NoError(t, err)
			require.Equal(t, fx.utxoHash0, madeBy[0].UTXOHash)

			// A hashed spend of the child's output passes the hash check, so the record holds the
			// output's own utxo hash.
			_, err = store.Spend(ctx, utxo2.GetSpendingTx(child, 0), 102)
			require.NoError(t, err)

			affected, _, err := store.SetConflicting(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true)
			require.NoError(t, err)
			require.Equal(t, fx.utxoHash0, affected[0].UTXOHash)
		})
	}
}

// The create stamps createdAt after the parents' latest createdAt it is given, so a child sorts
// after its parent on the unmined reload even when the parent's stamp is ahead of this clock.
func TestCreateStampsAfterCreatedAfter(t *testing.T) {
	client, store, ctx, deferFn := initAerospike(t, test.CreateBaseTestSettings(t), ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	newTx := func(t *testing.T, vout uint32) *bt.Tx {
		tx := bt.NewTx()
		require.NoError(t, tx.FromUTXOs(&bt.UTXO{TxIDHash: tests.Tx.TxIDChainHash(), Vout: vout, LockingScript: tests.Tx.Inputs[0].PreviousTxScript, Satoshis: tests.Tx.Inputs[0].PreviousTxSatoshis}))
		tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00})
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5000))

		return tx
	}

	createdAt := func(t *testing.T, tx *bt.Tx) int64 {
		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash().CloneBytes())
		require.NoError(t, err)

		rec, aErr := client.Get(nil, key, fields.CreatedAt.String())
		require.NoError(t, aErr)

		return int64(rec.Bins[fields.CreatedAt.String()].(int))
	}

	ahead := time.Now().Add(time.Minute).UnixMilli()
	parent := newTx(t, 9)
	_, err := store.Create(ctx, parent, 0, utxo.WithCreatedAfter(ahead))
	require.NoError(t, err)
	require.Equal(t, ahead+1, createdAt(t, parent), "a floor ahead of this clock sets the stamp")

	answers, err := store.ParentOutputsForValidation(ctx, []utxo.Outpoint{{TxID: *parent.TxIDChainHash(), Vout: 0}})
	require.NoError(t, err)
	require.Equal(t, ahead+1, answers[0].CreatedAt, "the parent read returns the createdAt a child's create is given")

	before := time.Now().UnixMilli()
	other := newTx(t, 10)
	_, err = store.Create(ctx, other, 0, utxo.WithCreatedAfter(1))
	require.NoError(t, err)
	require.GreaterOrEqual(t, createdAt(t, other), before, "a floor in the past leaves this clock's stamp")
}

// A losing child whose create stalls while the pruner removes its due parent either ends up beside
// that parent or is refused with a retryable error: it is never readable without it.
func TestLosingChildCreateBesideThePrunerAtLanes(t *testing.T) {
	f := newLanesLosers(t)

	for _, tc := range []struct {
		name string
		// onName stalls at the write that adds the child's name, rather than at its record.
		onName, after bool
	}{
		{name: "before its record"},
		{name: "after its record", after: true},
		{name: "after its name", onName: true, after: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.use(t)

			_, loser, loserPosition := f.dueLoser(1)
			_, control, _ := f.dueLoser(1)

			child := loserSpending(t, loser, 1)
			position := f.position()

			keyOf := func(tx *bt.Tx) *aerospike.Key {
				key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), tx.TxIDChainHash().CloneBytes())
				require.NoError(t, err)

				return key
			}
			stallKey := keyOf(child)
			if tc.onName {
				stallKey = keyOf(loser)
			}

			var (
				stalled  atomic.Bool
				pruneErr error
			)

			f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				stall := false

				for _, record := range records {
					if write, ok := record.(*aerospike.BatchWrite); ok && write.Key.Equals(stallKey) &&
						(tc.onName || (write.Policy != nil && write.Policy.RecordExistsAction == aerospike.CREATE_ONLY)) {
						stall = stalled.CompareAndSwap(false, true)
					}
				}

				prune := func() {
					_, pruneErr = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
				}

				if stall && !tc.after {
					prune()
				}

				err := f.client.Client.BatchOperate(policy, records)

				if stall && tc.after {
					prune()
				}

				return err
			})
			t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

			// The child must not be due in the pass that runs during its create.
			f.atPruneHeight(t)

			_, _, err := f.store.SpendAndCreate(f.ctx, child, loserPruneHeight, utxo.WithConflicting(true), utxo.WithCreateOnly(),
				utxo.WithLanePosition(position), utxo.WithParentLanePositions([]uint64{loserPosition}))
			f.store.SetBatchOperateFn(nil)

			require.True(t, stalled.Load(), "the create reaches the write the test stalls at")
			require.NoError(t, pruneErr)

			f.copies.Add(child)
			f.agree("the stalled create")

			if err != nil {
				require.True(t, errors.IsRetryableError(err), "a refused losing child is retried: %v", err)
				f.requireNotStored(child, "the refused child")
			} else {
				require.NotNil(t, f.record(child, 0), "the child is stored")
				f.requireKept(loser, loserPosition, "the parent of a stored child")
			}

			f.requireRemoved(control, "control: a loser with no child")
		})
	}
}

// A conflicting create at lanes that stops after a write, or loses an answer, is not reported as a
// verdict, and the block that brings the child again stores it beside its parent.
func TestStoppedLosingChildCreateAtLanes(t *testing.T) {
	f := newLanesLosers(t, func(s *settings.Settings) { s.BlockAssembly.Disabled = true })

	require.NoError(t, f.store.SetBlockHeight(1001))

	v, err := validator.New(f.ctx, ulogger.NewErrorTestLogger(t), f.s, f.store, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	require.NoError(t, f.store.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec

	block := func(tx *bt.Tx) error {
		_, err := v.Validate(f.ctx, tx, 1001, validator.WithCreateConflicting(true), validator.WithSkipPolicyChecks(true),
			validator.WithCandidateParentMedianTime(uint32(time.Now().Unix()))) //nolint:gosec
		return err
	}

	const (
		record = iota + 1
		name
		finalize
	)

	i := 0

	for _, tc := range []struct {
		label string
		// after is the write after which nothing lands, or whose answer is lost with lostAnswer.
		after      int
		lostAnswer bool
		// stays keeps the fault for the block's first retry.
		stays bool
		// stale gives the create a lane position that its parent does not hold.
		stale bool
		// definite makes the server refuse the name write, which is then known not to land.
		definite bool
		// parentGone deletes the parent before the create names the child on it.
		parentGone bool
	}{
		{label: "a parent at another position than the child copied", stale: true},
		{label: "stops after its record", after: record},
		{label: "the server refuses its name write", after: record, definite: true},
		{label: "stops after its name", after: name},
		{label: "the answer to its finalize is lost", after: finalize, lostAnswer: true},
		{label: "the fault is still there on the retry", after: record, stays: true},
		{label: "a parent that is gone", parentGone: true},
	} {
		i++

		t.Run(tc.label, func(t *testing.T) {
			f.use(t)

			// the child loses its mined parent's output to a winner, with real signatures
			privateKey, publicKey := bec.PrivateKeyFromBytes([]byte(fmt.Sprintf("STOPPED_LOSING_CHILD_KEY_%07d", i)))
			parent := transactions.Create(t,
				transactions.WithCoinbaseData(uint32(100+i), "/stopped losing child/"), //nolint:gosec
				transactions.WithP2PKHOutputs(1, 100_000, publicKey),
			)
			_, err := f.store.Create(f.ctx, parent, 1000, utxo.WithLanePosition(f.position()),
				utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 1000}))
			require.NoError(t, err)
			f.copies.Add(parent)

			spending := func(amount uint64) *bt.Tx {
				return transactions.Create(t,
					transactions.WithPrivateKey(privateKey),
					transactions.WithInput(parent, 0, privateKey),
					transactions.WithP2PKHOutputs(1, amount, publicKey),
				)
			}
			require.NoError(t, block(spending(90_000)), "the winner")

			child := spending(80_000)
			parentPosition := lane.FromSigned(int64(f.record(parent, 0)[fields.LanePosition.String()].(int)))

			keyOf := func(tx *bt.Tx) *aerospike.Key {
				key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), tx.TxIDChainHash().CloneBytes())
				require.NoError(t, err)

				return key
			}
			childKey, parentKey := keyOf(child), keyOf(parent)

			var stopped, lost, refused atomic.Bool

			fault := func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				written := 0

				if tc.definite {
					for _, r := range records {
						if write, ok := r.(*aerospike.BatchWrite); ok && write.Key.Equals(parentKey) && refused.CompareAndSwap(false, true) {
							return answerEach(records, types.FAIL_FORBIDDEN)
						}
					}

					return f.client.Client.BatchOperate(policy, records)
				}

				for _, r := range records {
					if _, read := r.(*aerospike.BatchRead); !read && stopped.Load() {
						return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
					}

					write, ok := r.(*aerospike.BatchWrite)
					switch {
					case !ok:
					case write.Key.Equals(childKey) && write.Policy != nil && write.Policy.RecordExistsAction == aerospike.CREATE_ONLY:
						written = record
					case write.Key.Equals(parentKey):
						written = name
					case write.Key.Equals(childKey) && write.Policy != nil && write.Policy.RecordExistsAction == aerospike.UPDATE_ONLY:
						written = finalize
					}
				}

				err := f.client.Client.BatchOperate(policy, records)

				if written != 0 && written == tc.after {
					if tc.lostAnswer {
						if lost.CompareAndSwap(false, true) {
							return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
						}
					} else {
						stopped.Store(true)
					}
				}

				return err
			}

			f.store.SetBatchOperateFn(fault)
			t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

			position := parentPosition
			if tc.stale {
				position = f.position()
			}

			if tc.parentGone {
				require.NoError(t, f.store.Delete(f.ctx, parent.TxIDChainHash()))
			}

			_, _, err = f.store.SpendAndCreate(f.ctx, child, 1001, utxo.WithConflicting(true), utxo.WithCreateOnly(),
				utxo.WithLanePosition(f.position()), utxo.WithParentLanePositions([]uint64{position}))
			require.True(t, errors.IsRetryableError(err), "%v", err)
			require.NotErrorIs(t, err, errors.ErrTxConflicting)
			require.NotErrorIs(t, err, errors.ErrTxNotFound)

			// A parent that is gone refuses the name: the child is removed at once, and no block after
			// it can store it.
			if tc.parentGone {
				f.store.SetBatchOperateFn(nil)
				f.requireNotStored(child, "the refused child")

				return
			}

			switch {
			case tc.stale:
				f.requireNotStored(child, "the refused child")
			case tc.lostAnswer:
				require.Nil(t, f.record(child, 0)[fields.Creating.String()], "precondition: the finalize landed")
			default:
				require.NotNil(t, f.record(child, 0)[fields.Creating.String()], "precondition: the block meets the unfinished record")
			}

			// The creator keeps its lease only when its name write may still land, and the row
			// expires it by hand rather than wait for it to go stale.
			if tc.after == record && !tc.definite {
				require.NotNil(t, f.record(child, 0)[fields.Spenders.String()], "the lease is kept")

				f.store.SetBatchOperateFn(nil)
				err = block(child)
				require.True(t, errors.IsRetryableError(err), "the block is kept for a retry: %v", err)
				require.NotErrorIs(t, err, errors.ErrTxConflicting)
				require.NotNil(t, f.record(child, 0)[fields.Creating.String()], "left to its creator, which may be at work")
				f.store.SetBatchOperateFn(fault)

				f.expireLeases(child)
			} else if !tc.stale {
				require.Nil(t, f.record(child, 0)[fields.Spenders.String()], "the lease is released")
			}

			if tc.stays {
				stopped.Store(false)

				err = block(child)
				require.True(t, errors.IsRetryableError(err), "%v", err)
				require.NotErrorIs(t, err, errors.ErrTxConflicting)
			}

			f.store.SetBatchOperateFn(nil)
			require.ErrorIs(t, block(child), errors.ErrTxConflicting)

			bins := f.record(child, 0)
			require.NotNil(t, bins)
			require.Nil(t, bins[fields.Creating.String()], "the child is finished")
			require.Equal(t, true, bins[fields.Conflicting.String()])
			require.Contains(t, f.record(parent, 0)[fields.ConflictingChildren.String()], any(child.TxIDChainHash().CloneBytes()), "its parent names it")

			f.copies.Add(child)
			f.agree("the child the block stored")
		})
	}

	t.Run("a parent the pruner has claimed", func(t *testing.T) {
		f.use(t)

		_, loser, position := f.dueLoser(1)
		child := loserSpending(t, loser, 1)

		require.NoError(t, f.store.SetBlockHeight(loserPruneHeight))
		t.Cleanup(func() { require.NoError(t, f.store.SetBlockHeight(1001)) })

		f.store.SetShedWriteFn(func(step string, write func() aerospike.Error) aerospike.Error {
			if step == "free" {
				return aerospike.ErrNetwork
			}

			return write()
		})
		_, _ = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
		f.store.SetShedWriteFn(nil)

		claimed := f.record(loser, 0)
		require.Equal(t, true, claimed[fields.RollingBack.String()], "precondition: the parent is claimed")

		_, _, err := f.store.SpendAndCreate(f.ctx, child, loserPruneHeight, utxo.WithConflicting(true), utxo.WithCreateOnly(),
			utxo.WithLanePosition(f.position()), utxo.WithParentLanePositions([]uint64{position}))
		require.True(t, errors.IsRetryableError(err), "%v", err)
		f.requireNotStored(child, "the child of a claimed parent")
		f.requireNotListed(loser, child)
	})

	t.Run("a parent that is still being created", func(t *testing.T) {
		f.use(t)

		_, loser, _ := f.dueLoser(1)
		parent := loserSpending(t, loser, 1)
		child := loserSpending(t, parent, 1)

		var position uint64

		create := func(tx *bt.Tx, parentPosition uint64) error {
			position = f.position()
			_, _, err := f.store.SpendAndCreate(f.ctx, tx, 1001, utxo.WithConflicting(true), utxo.WithCreateOnly(),
				utxo.WithLanePosition(position), utxo.WithParentLanePositions([]uint64{parentPosition}))

			return err
		}
		lanePositionOf := func(tx *bt.Tx) uint64 {
			return lane.FromSigned(int64(f.record(tx, 0)[fields.LanePosition.String()].(int)))
		}

		key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), parent.TxIDChainHash().CloneBytes())
		require.NoError(t, err)

		f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			for _, r := range records {
				if write, ok := r.(*aerospike.BatchWrite); ok && write.Key.Equals(key) && write.Policy != nil && write.Policy.RecordExistsAction == aerospike.UPDATE_ONLY {
					return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
				}
			}

			return f.client.Client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })
		require.Error(t, create(parent, lanePositionOf(loser)))
		f.store.SetBatchOperateFn(nil)
		require.NotNil(t, f.record(parent, 0)[fields.Creating.String()], "precondition: the parent is unfinished")

		refused := create(child, lanePositionOf(parent))
		require.True(t, errors.IsRetryableError(refused), "%v", refused)
		f.requireNotStored(child, "a child of an unfinished parent")
	})

}

// answerEach answers every record of a batch with code without sending it, as a server that
// refused each write does.
func answerEach(records []aerospike.BatchRecordIfc, code types.ResultCode) aerospike.Error {
	err := &aerospike.AerospikeError{ResultCode: code}

	for _, r := range records {
		r.BatchRec().ResultCode, r.BatchRec().Err = code, err
	}

	return err
}

// expireLeases puts every spend lease of tx's record past the time it is treated as live.
func (f *lanesLosers) expireLeases(tx *bt.Tx) {
	key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), tx.TxIDChainHash().CloneBytes())
	require.NoError(f.t, err)

	leases, ok := f.record(tx, 0)[fields.Spenders.String()].(map[interface{}]interface{})
	require.True(f.t, ok, "the record carries a lease")

	long := time.Now().Add(-3 * f.store.SpendRollbackTimeout()).Unix()
	for lease := range leases {
		leases[lease] = int(long)
	}

	require.NoError(f.t, f.client.Put(nil, key, aerospike.BinMap{fields.Spenders.String(): leases}))
}

// A name write that may still land keeps the creator's lease, so that no rollback runs before the
// write's deadline, and the rollback that follows leaves no name. One parent's refusal does not end that.
func TestUnknownNameWriteAtLanes(t *testing.T) {
	f := newLanesLosers(t, func(s *settings.Settings) {
		s.BlockAssembly.Disabled = true
		s.UtxoStore.SpendWaitTimeout = 2 * time.Second
	})

	keyOf := func(tx *bt.Tx) *aerospike.Key {
		key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), tx.TxIDChainHash().CloneBytes())
		require.NoError(t, err)

		return key
	}
	positionOf := func(tx *bt.Tx) uint64 {
		return lane.FromSigned(int64(f.record(tx, 0)[fields.LanePosition.String()].(int)))
	}
	create := func(child *bt.Tx, parentPositions ...uint64) error {
		_, _, err := f.store.SpendAndCreate(f.ctx, child, 1001, utxo.WithConflicting(true), utxo.WithCreateOnly(),
			utxo.WithLanePosition(f.position()), utxo.WithParentLanePositions(parentPositions))

		return err
	}
	attemptOf := func(tx *bt.Tx) []byte {
		attempt, ok := f.record(tx, 0)[fields.Attempt.String()].([]byte)
		require.True(t, ok)

		return attempt
	}

	t.Run("it lands late", func(t *testing.T) {
		f.use(t)

		parent := f.minedParent(1)
		child := loserSpending(t, parent, 1)
		parentKey := keyOf(parent)

		var (
			late     []aerospike.BatchRecordIfc
			policy   aerospike.BatchPolicy
			deadline time.Time
		)

		f.store.SetBatchOperateFn(func(p *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if write, ok := records[0].(*aerospike.BatchWrite); ok && write.Key.Equals(parentKey) && late == nil {
				late, policy, deadline = records, *p, time.Now().Add(p.TotalTimeout)

				return &aerospike.AerospikeError{ResultCode: types.NETWORK_ERROR}
			}

			return f.client.Client.BatchOperate(p, records)
		})
		t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

		err := create(child, positionOf(parent))
		require.True(t, errors.IsRetryableError(err), "%v", err)
		f.store.SetBatchOperateFn(nil)

		require.NotNil(t, late, "precondition: the name write was made")
		require.Positive(t, policy.TotalTimeout, "the name write has a deadline")
		require.LessOrEqual(t, policy.TotalTimeout, f.store.SpendRollbackTimeout(), "and the lease covers it")

		leases, ok := f.record(child, 0)[fields.Spenders.String()].(map[interface{}]interface{})
		require.True(t, ok, "the lease is kept")

		for _, until := range leases {
			stale := time.Unix(int64(until.(int)), 0).Add(f.store.SpendRollbackTimeout())
			require.True(t, stale.After(deadline), "the lease goes stale %s after the write's deadline %s", stale, deadline)
		}

		attempt := attemptOf(child)
		require.Error(t, utxo.RollBackCreating(f.ctx, ulogger.NewErrorTestLogger(t), f.store, child, attempt))
		require.Nil(t, f.record(child, 0)[fields.RollingBack.String()], "no rollback starts while the write may land")

		sent := f.client.Client.BatchOperate(util.GetAerospikeBatchPolicy(f.s), late)
		require.NoError(t, sent)
		require.Contains(t, f.conflictingChildren(parent), child.TxIDChainHash().String(), "precondition: the late write landed")

		f.expireLeases(child)
		require.NoError(t, utxo.RollBackCreating(f.ctx, ulogger.NewErrorTestLogger(t), f.store, child, attempt))
		f.requireNotStored(child, "the rolled back child")
		require.NotContains(t, f.conflictingChildren(parent), child.TxIDChainHash().String(), "no name is left")
		f.agree("the rolled back child")
	})

	t.Run("one parent refuses and another's answer is lost", func(t *testing.T) {
		f.use(t)

		first, second := f.minedParent(1), f.minedParent(1)
		child := loserSpending(t, first, 1)
		require.NoError(t, child.FromUTXOs(&bt.UTXO{
			TxIDHash:      second.TxIDChainHash(),
			LockingScript: second.Outputs[0].LockingScript,
			Satoshis:      second.Outputs[0].Satoshis,
		}))
		firstKey := keyOf(first)

		f.store.SetBatchOperateFn(func(p *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			sent := records

			for i, r := range records {
				if write, ok := r.(*aerospike.BatchWrite); ok && write.Key.Equals(firstKey) && len(records) == 2 {
					_ = answerEach(records[i:i+1], types.TIMEOUT)
					sent = records[1-i : 2-i]
				}
			}

			return f.client.Client.BatchOperate(p, sent)
		})
		t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

		err := create(child, positionOf(first), f.position())
		require.True(t, errors.IsRetryableError(err), "%v", err)
		f.store.SetBatchOperateFn(nil)

		require.NotNil(t, f.record(child, 0), "it is not rolled back")
		require.NotNil(t, f.record(child, 0)[fields.Spenders.String()], "the lease is kept")
		require.Nil(t, f.record(child, 0)[fields.RollingBack.String()])
	})

	t.Run("the roll-forward's step says which failure may still land", func(t *testing.T) {
		f.use(t)

		parent := f.minedParent(1)
		child := loserSpending(t, parent, 1)
		require.NoError(t, create(child, positionOf(parent)))

		for code, mayLand := range map[types.ResultCode]bool{types.TIMEOUT: true, types.NETWORK_ERROR: true, types.FAIL_FORBIDDEN: false} {
			f.store.SetBatchOperateFn(func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				return answerEach(records, code)
			})

			err := f.store.NameConflictingChild(f.ctx, child)
			require.Error(t, err, code.String())
			require.Equal(t, mayLand, utxo.IsCreateOutcomeUnknown(err), "%s: %v", code, err)
		}

		f.store.SetBatchOperateFn(nil)
	})
}

// An ordinary create and an ordinary spend at lanes cost the server a fixed number of operations, so
// a change that adds one to either shows here.
func TestCreateAndSpendServerOperationsAtLanes(t *testing.T) {
	s := test.CreateBaseTestSettings(t)
	s.UtxoStore.LaneMigration = settings.LaneMigrationLanes

	client, store, ctx, cleanup := initAerospikeOwnServer(t, s, ulogger.New("lanes-ops-test"))
	t.Cleanup(cleanup)
	require.NoError(t, store.SetBlockHeight(1000))

	counters := []string{"client_write_success", "client_udf_complete", "client_read_success",
		"batch_sub_write_success", "batch_sub_udf_complete", "batch_sub_read_success"}
	name := "namespace/" + store.GetNamespace()

	read := func() map[string]int {
		nodes := client.GetNodes()
		require.Len(t, nodes, 1)

		info, err := nodes[0].RequestInfo(aerospike.NewInfoPolicy(), name)
		require.NoError(t, err)

		out := map[string]int{}

		for _, stat := range strings.Split(info[name], ";") {
			counter, value, _ := strings.Cut(stat, "=")
			if !slices.Contains(counters, counter) {
				continue
			}

			n, convErr := strconv.Atoi(value)
			require.NoError(t, convErr)

			out[counter] = n
		}

		require.Len(t, out, len(counters), "fixture: the server reports every counter")

		return out
	}

	// The store does work of its own just after it opens, so a reading waits for the counters to
	// stop moving.
	settled := func() map[string]int {
		last := read()

		require.Eventually(t, func() bool {
			time.Sleep(200 * time.Millisecond)

			next := read()
			same := maps.Equal(last, next)
			last = next

			return same
		}, 30*time.Second, 10*time.Millisecond, "the server's counters stop moving")

		return last
	}

	added := func(op func()) map[string]int {
		before := settled()
		op()
		after := settled()

		for counter := range after {
			after[counter] -= before[counter]
		}

		return after
	}

	want := func(write, udf, read int) map[string]int {
		return map[string]int{"client_write_success": write, "client_udf_complete": udf, "client_read_success": read,
			"batch_sub_write_success": 0, "batch_sub_udf_complete": 0, "batch_sub_read_success": 0}
	}

	parent := laneParent(t, 1, 1)
	require.Equal(t, want(1, 0, 0), added(func() {
		_, err := store.Create(ctx, parent, 1000, utxo.WithLanePosition(lane.Pack(7, 1)))
		require.NoError(t, err)
	}), "an ordinary create")

	// The spend is a UDF call, or on the native operate route a second write.
	spendAndCreate := want(1, 1, 1)
	if store.UsesNativeOps() {
		spendAndCreate = want(2, 0, 1)
	}

	child := laneChild(t, parent, 0)
	require.Equal(t, spendAndCreate, added(func() {
		_, _, err := store.SpendAndCreate(ctx, child, 1000, utxo.WithLanePosition(lane.Pack(7, 2)))
		require.NoError(t, err)
	}), "an ordinary spend and create")
}
