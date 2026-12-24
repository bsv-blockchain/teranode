package aerospike_test

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// Marking a transaction as mined on the longest chain clears its unminedSince. A record that is
// still creating needs that bin: the creating sweep selects by it, so a creating record without it
// is never found again, and its inputs stay unspent for good. These tests pin that the mark settles
// a creating record first, as the setMined pre-flight does, and leaves one it cannot settle as it was.

func TestMarkOnLongestChain_SettlesACreatingRecordFirst(t *testing.T) {
	t.Run("a creating record is rolled forward and then marked", func(t *testing.T) {
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
		t.Cleanup(deferFn)
		cleanDB(t, client)
		require.NoError(t, store.SetBlockHeight(1000))

		parent := conflictingIndexParent(t, ctx, store, 8101, 3)
		child := conflictingIndexTx(t, parent, []uint32{0}, 1)
		hash := child.TxIDChainHash()

		_, err := store.Create(ctx, child, 900, utxo.WithCreating(true), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 5, BlockHeight: 900}))
		require.NoError(t, err)

		require.NotNil(t, recordBins(t, client, store, hash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "precondition: the tentative record carries its height")

		require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true))

		got := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, hash, got))
		require.False(t, got.Creating, "the record was rolled forward, not left creating without a height")

		resp, err := store.GetSpend(ctx, spendHeightSpendsOf(t, child)[0])
		require.NoError(t, err)
		require.NotNil(t, resp.SpendingData, "its input is spent")
		require.Equal(t, hash.String(), resp.SpendingData.TxID.String())

		require.Nil(t, recordBins(t, client, store, hash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "it is mined on the longest chain now")
	})

	t.Run("a creating record that cannot be rolled forward keeps its height, fails the call and does not stop the others", func(t *testing.T) {
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
		t.Cleanup(deferFn)
		cleanDB(t, client)
		require.NoError(t, store.SetBlockHeight(1000))

		parent := conflictingIndexParent(t, ctx, store, 8102, 3)
		stuck := conflictingIndexTx(t, parent, []uint32{0}, 1)
		stuckHash := stuck.TxIDChainHash()

		_, err := store.Create(ctx, stuck, 900, utxo.WithCreating(true), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 5, BlockHeight: 900}))
		require.NoError(t, err)

		rival := conflictingIndexTx(t, parent, []uint32{0}, 2)
		_, err = store.Spend(ctx, rival, 901, utxo.IgnoreFlags{SkipUTXOHashCheck: true})
		require.NoError(t, err, "precondition: a rival took the input")

		other := conflictingIndexTx(t, parent, []uint32{1}, 1)
		otherHash := other.TxIDChainHash()

		_, err = store.Create(ctx, other, 900)
		require.NoError(t, err)

		require.NotNil(t, recordBins(t, client, store, otherHash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "precondition: an ordinary unmined record carries its height")

		err = store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*stuckHash, *otherHash}, true)
		require.Error(t, err, "a record that could not be settled is reported")
		require.ErrorIs(t, err, errors.ErrSpent, "the reason the roll-forward lost is in the error")

		got := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, stuckHash, got))
		require.True(t, got.Creating, "the record was not finalized")
		require.NotNil(t, recordBins(t, client, store, stuckHash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "the record keeps the height the sweep selects by")

		stale, err := store.QueryStaleCreatingTxs(ctx, 5000, 0)
		require.NoError(t, err)
		require.Contains(t, stale, *stuckHash, "the sweep still finds it")

		require.Nil(t, recordBins(t, client, store, otherHash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "the other transaction of the call is marked")
	})

	t.Run("a record that is rolling back keeps its height and fails the call", func(t *testing.T) {
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
		t.Cleanup(deferFn)
		cleanDB(t, client)
		require.NoError(t, store.SetBlockHeight(1000))

		parent := conflictingIndexParent(t, ctx, store, 8103, 3)
		child := conflictingIndexTx(t, parent, []uint32{0}, 1)
		hash := child.TxIDChainHash()

		md, err := store.Create(ctx, child, 900, utxo.WithCreating(true), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 5, BlockHeight: 900}))
		require.NoError(t, err)

		began, err := beginAsCreator(ctx, store, hash, md.Attempt)
		require.NoError(t, err)
		require.True(t, began)

		markErr := store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true)
		require.Error(t, markErr)
		require.True(t, errors.IsRetryableError(markErr), "a rollback ends by itself, so the mark is tried again: %v", markErr)

		_, minedErr := store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 6, BlockHeight: 901, OnLongestChain: true})
		require.Error(t, minedErr)
		require.True(t, errors.IsRetryableError(minedErr), "the setMined of a block that holds the transaction is tried again too: %v", minedErr)

		require.NotNil(t, recordBins(t, client, store, hash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "a rollback or its hold is still found by the sweep")
	})

	// At lanes the mark writes nothing, so nothing after the settle unlocks the record it completes.
	t.Run("the lock of a creating record the mark settles", func(t *testing.T) {
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
		t.Cleanup(deferFn)
		cleanDB(t, client)
		require.NoError(t, store.SetBlockHeight(1000))

		for _, tc := range []struct {
			name string
			step settings.LaneMigration
			seed int
			// finalizedElsewhere has another actor complete the record while the mark settles it.
			finalizedElsewhere bool
			// callerGone ends the caller's context once the record is complete.
			callerGone  bool
			unlockFails bool
			wantLocked  bool
		}{
			{name: "at off it stays locked", step: settings.LaneMigrationOff, seed: 8105, wantLocked: true},
			{name: "at shadow the mark unlocks it", step: settings.LaneMigrationShadow, seed: 8106},
			{name: "at lanes the settle unlocks it", step: settings.LaneMigrationLanes, seed: 8107},
			{name: "at lanes another actor completed it", step: settings.LaneMigrationLanes, seed: 8108, finalizedElsewhere: true, wantLocked: true},
			{name: "at lanes the caller ends before the unlock", step: settings.LaneMigrationLanes, seed: 8110, callerGone: true},
			{name: "at lanes the unlock fails", step: settings.LaneMigrationLanes, seed: 8109, unlockFails: true, wantLocked: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tSettings.UtxoStore.LaneMigration = tc.step

				// The parent carries a lane position, which a spend at lanes needs.
				parent := bt.NewTx()
				require.NoError(t, parent.From(fmt.Sprintf("%064x", tc.seed), 0, "51", 2_000_000))
				require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000_000))

				_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(1, uint64(tc.seed))))
				require.NoError(t, err)

				child := conflictingIndexTx(t, parent, []uint32{0}, 1)
				hash := child.TxIDChainHash()

				_, err = store.Create(ctx, child, 900, utxo.WithCreating(true), utxo.WithLocked(true))
				require.NoError(t, err)

				key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(hash, 0))
				require.NoError(t, err)

				var (
					injected atomic.Bool
					putErr   error
				)

				markCtx, endCaller := context.WithCancel(ctx)
				t.Cleanup(endCaller)

				store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					for _, record := range records {
						if udf, isUDF := record.(*aerospike.BatchUDF); isUDF && udf.FunctionName == "setLocked" && tc.unlockFails {
							injected.Store(true)

							return aerospike.ErrNetwork
						}
					}

					batchErr := client.BatchOperate(policy, records)

					if _, isWrite := records[0].(*aerospike.BatchWrite); isWrite && tc.callerGone {
						if rec, aErr := client.Get(nil, key, fields.Creating.String()); aErr == nil && rec.Bins[fields.Creating.String()] == nil {
							injected.Store(true)
							endCaller()
						}
					}

					// The settle's read of the transaction is the one that asks for the block heights.
					if read, isRead := records[0].(*aerospike.BatchRead); isRead && tc.finalizedElsewhere &&
						slices.Contains(read.BinNames, fields.BlockHeights.String()) && slices.Contains(read.BinNames, fields.Creating.String()) &&
						injected.CompareAndSwap(false, true) {
						if aErr := client.Put(nil, key, aerospike.BinMap{fields.Creating.String(): nil}); aErr != nil {
							putErr = aErr
						}
					}

					return batchErr
				})
				t.Cleanup(func() { store.SetBatchOperateFn(nil) })

				err = store.MarkTransactionsOnLongestChain(markCtx, []chainhash.Hash{*hash}, true)

				store.SetBatchOperateFn(nil)

				require.NoError(t, putErr)
				require.Equal(t, tc.finalizedElsewhere || tc.callerGone || tc.unlockFails, injected.Load(), "precondition: the fault of the case was injected")

				if tc.unlockFails {
					require.ErrorIs(t, err, errors.ErrStorageError, "the caller is told the record may still be locked")
				} else {
					require.NoError(t, err)
				}

				got := &meta.Data{}
				require.NoError(t, store.GetMeta(ctx, hash, got))
				require.False(t, got.Creating, "the record is complete")
				require.Equal(t, tc.wantLocked, got.Locked, "locked")
			})
		}
	})

	t.Run("marking off the longest chain settles nothing", func(t *testing.T) {
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
		t.Cleanup(deferFn)
		cleanDB(t, client)
		require.NoError(t, store.SetBlockHeight(1000))

		parent := conflictingIndexParent(t, ctx, store, 8104, 3)
		child := conflictingIndexTx(t, parent, []uint32{0}, 1)
		hash := child.TxIDChainHash()

		_, err := store.Create(ctx, child, 900, utxo.WithCreating(true), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 5, BlockHeight: 900}))
		require.NoError(t, err)

		require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, false))

		got := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, hash, got))
		require.True(t, got.Creating, "nothing rolled the record forward")
	})
}

// TestMarkOnLongestChain_ARecordThatLostAnInputIsNotCompletedAsConflicting covers a creating record
// whose finalize had begun and that lost an input. It is not completed as conflicting
// by a write that marks its transaction as mined on the longest chain. The pre-flight has stamped
// it as the record of a transaction in a best-chain block, and marking it conflicting, with every
// transaction that spends its outputs, would demote a transaction of the current chain. The record
// stays creating and stamped, the write is not applied to it, and the call fails with an error that
// its caller retries. A block off the longest chain stamps nothing: its setMined completes the
// record as conflicting and does not fail.
func TestMarkOnLongestChain_ARecordThatLostAnInputIsNotCompletedAsConflicting(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 4

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)
	cleanDB(t, client)

	for _, tc := range []struct {
		name string
		seed int
		mark func(hash *chainhash.Hash) error
	}{
		{"the mark on the longest chain", 8215, func(hash *chainhash.Hash) error {
			return store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true)
		}},
		{"setMined of a block on the longest chain", 8216, func(hash *chainhash.Hash) error {
			_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 1000, SubtreeIdx: 0, OnLongestChain: true})

			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paginated, _, _, _ := finalizingRecordThatLostAnInput(t, ctx, client, store, tc.seed, nil)
			hash := paginated.TxIDChainHash()

			require.NotNil(t, recordBins(t, client, store, hash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "precondition: the tentative record carries its height")

			err := tc.mark(hash)
			require.Error(t, err, "a record that was not completed fails the call")
			require.True(t, errors.IsRetryableError(err), "the caller keeps the block and retries: %v", err)
			require.NotErrorIs(t, err, errors.ErrTxConflicting, "the call gives no verdict on a transaction of the longest chain")

			got := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, hash, got))
			require.True(t, got.Creating, "the record is not completed")
			require.False(t, got.Conflicting, "and it is not marked conflicting")
			require.True(t, got.MarkOwed, "it keeps the stamp, so no rollback claims it")

			require.NotNil(t, recordBins(t, client, store, hash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "the write was not applied to it")
		})
	}

	t.Run("setMined of a block off the longest chain completes the record as conflicting", func(t *testing.T) {
		paginated, _, _, _ := finalizingRecordThatLostAnInput(t, ctx, client, store, 8217, nil)
		hash := paginated.TxIDChainHash()

		_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 8, BlockHeight: 1000, SubtreeIdx: 0, OnLongestChain: false})
		require.NoError(t, err, "a record that was completed does not fail the call")

		got := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, hash, got))
		require.False(t, got.Creating, "the record is complete")
		require.True(t, got.Conflicting, "and conflicting")
		require.False(t, got.MarkOwed, "a block off the longest chain stamps nothing")
	})

	// The record does not stay creating for good. When its block leaves the longest chain, the mark
	// off the chain takes the stamp away, and the next roll-forward completes the record as
	// conflicting, as it does for a record that belongs to no block.
	t.Run("after a mark off the longest chain the record is completed as conflicting", func(t *testing.T) {
		paginated, md, _, _ := finalizingRecordThatLostAnInput(t, ctx, client, store, 8218, nil)
		hash := paginated.TxIDChainHash()

		require.Error(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true))
		require.Contains(t, recordBins(t, client, store, hash, 0, fields.MarkOwed), fields.MarkOwed.String(), "precondition: the record is stamped")

		_, _, err := utxo.RollForwardCreating(ctx, logger, store, paginated, md.Attempt, 1000, utxo.WithIgnoreLocked(true))
		require.Error(t, err)
		require.False(t, utxo.IsEndedConflicting(err), "precondition: while its block is on the longest chain the record stays creating: %v", err)

		require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, false))
		require.NotContains(t, recordBins(t, client, store, hash, 0, fields.MarkOwed), fields.MarkOwed.String(), "the block left the longest chain, so the mark is no longer owed")

		_, _, err = utxo.RollForwardCreating(ctx, logger, store, paginated, md.Attempt, 1000, utxo.WithIgnoreLocked(true))
		require.True(t, utxo.IsEndedConflicting(err), "the record is completed as conflicting: %v", err)

		got := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, hash, got))
		require.False(t, got.Creating, "the record is complete")
		require.True(t, got.Conflicting, "and conflicting")
	})
}

// TestMarkOnLongestChain_StampsACreatingRecordSoNoRollbackClaimsIt covers a creating record that the
// mark finds and cannot complete. Its transaction is in a block of the longest chain, and the record
// is left for the sweep, which would roll back an attempt that can never spend its inputs. A
// rollback unspends by txid, so it would free outputs that a mined transaction spent. The pre-flight
// stamps the record before it rolls it forward, and no rollback claims a stamped record.
func TestMarkOnLongestChain_StampsACreatingRecordSoNoRollbackClaimsIt(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)
	cleanDB(t, client)
	require.NoError(t, store.SetBlockHeight(1000))

	// unwinnable leaves the tentative record of a transaction whose only input a rival has spent,
	// with no spend lease on it, as a record whose attempt is gone.
	unwinnable := func(t *testing.T, seed int) (*bt.Tx, *meta.Data) {
		t.Helper()

		// The parent carries a lane position, which a spend at lanes needs.
		parent := bt.NewTx()
		require.NoError(t, parent.From(fmt.Sprintf("%064x", seed), 0, "51", 2_000_000))
		require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000_000))
		require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000_000))

		_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(1, uint64(seed))))
		require.NoError(t, err)

		stuck := conflictingIndexTx(t, parent, []uint32{0}, 1)

		md, err := store.Create(ctx, stuck, 900, utxo.WithCreating(true))
		require.NoError(t, err)

		_, err = store.Spend(ctx, conflictingIndexTx(t, parent, []uint32{0}, 2), 901, utxo.IgnoreFlags{SkipUTXOHashCheck: true})
		require.NoError(t, err, "precondition: a rival took the input")

		require.NoError(t, store.ReleaseSpendLease(ctx, stuck.TxIDChainHash(), md.Attempt, md.Attempt))

		return stuck, md
	}

	// At utxostore_laneMigration lanes the stamp is kept in step as at off: a reorg can bring a block
	// whose records are still creating onto the main chain, or take one off it.
	for _, tc := range []struct {
		step settings.LaneMigration
		seed int
	}{{settings.LaneMigrationOff, 8301}, {settings.LaneMigrationLanes, 8321}} {
		tSettings.UtxoStore.LaneMigration = tc.step
		seed := tc.seed

		t.Run(string(tc.step), func(t *testing.T) {
			t.Run("a record the mark cannot complete is stamped and closed to a rollback", func(t *testing.T) {
				stuck, md := unwinnable(t, seed)
				hash := stuck.TxIDChainHash()

				err := store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true)
				require.ErrorIs(t, err, errors.ErrSpent, "the record could not be completed")

				require.Equal(t, true, recordBins(t, client, store, hash, 0, fields.MarkOwed)[fields.MarkOwed.String()], "the record carries the stamp")

				got := &meta.Data{}
				require.NoError(t, store.GetMeta(ctx, hash, got))
				require.True(t, got.Creating)
				require.True(t, got.MarkOwed, "a read of the record reports the stamp")

				live, err := store.SpendLeasesLive(ctx, hash, md.Attempt)
				require.NoError(t, err)
				require.False(t, live, "no spend lease is there to refuse a rollback for another reason")

				began, err := store.BeginCreateFirstRollback(ctx, hash, md.Attempt)
				require.NoError(t, err)
				require.False(t, began, "no rollback may claim the record of a transaction on the longest chain")

				ended, err := utxo.RollBackCreatingEnded(ctx, logger, store, stuck, md.Attempt)
				require.NoError(t, err)
				require.False(t, ended)

				require.NoError(t, store.GetMeta(ctx, hash, got))
				require.True(t, got.Creating, "the record is still there for a roll-forward")
				require.False(t, got.RollingBack)
			})

			t.Run("a mark off the longest chain takes the stamp away, and the record can be rolled back again", func(t *testing.T) {
				stuck, md := unwinnable(t, seed+1)
				hash := stuck.TxIDChainHash()

				require.Error(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true))
				require.Contains(t, recordBins(t, client, store, hash, 0, fields.MarkOwed), fields.MarkOwed.String(), "precondition: the record is stamped")

				require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, false))

				require.NotContains(t, recordBins(t, client, store, hash, 0, fields.MarkOwed), fields.MarkOwed.String(), "the block left the longest chain, so the mark is no longer owed")

				ended, err := utxo.RollBackCreatingEnded(ctx, logger, store, stuck, md.Attempt)
				require.NoError(t, err)
				require.True(t, ended, "the attempt is an ordinary tentative one again")
			})
		})
	}

	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationOff

	// A server that serves native sub-op 14 does not know the stamp, so its mark would leave it on
	// the record after the block has left the longest chain, and no rollback could then claim the
	// record. The interceptor stands for that server: it answers a native mark as done and writes
	// nothing. The mark off the longest chain must not depend on it.
	t.Run("a mark off the longest chain takes the stamp away on a server that serves the native mark", func(t *testing.T) {
		stuck, md := unwinnable(t, 8305)
		hash := stuck.TxIDChainHash()

		require.Error(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true))
		require.Contains(t, recordBins(t, client, store, hash, 0, fields.MarkOwed), fields.MarkOwed.String(), "precondition: the record is stamped")

		var nativeMarks atomic.Int64

		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			native := false

			for _, record := range records {
				// A native record carries one TeranodeModifyOp; the expression write of this mark carries two.
				if write, ok := record.(*aerospike.BatchWrite); ok && len(write.Ops) == 1 {
					native = true
					write.BatchRec().Err = nil
					write.BatchRec().Record = &aerospike.Record{Bins: aerospike.BinMap{teranode_aerospike.LuaSuccess.String(): map[interface{}]interface{}{"status": "OK"}}}
				}
			}

			if native {
				nativeMarks.Add(1)

				return nil
			}

			return client.BatchOperate(policy, records)
		})
		store.SetNativeMarkForTest(true)

		markErr := store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, false)
		stillNative := store.UsesNativeMark()

		store.SetNativeMarkForTest(false)
		store.SetBatchOperateFn(nil)

		require.NoError(t, markErr)
		require.Zero(t, nativeMarks.Load(), "a mark off the longest chain does not use the native sub-op")
		require.True(t, stillNative, "and it does not turn the native mark off for the marks that do")
		require.NotContains(t, recordBins(t, client, store, hash, 0, fields.MarkOwed), fields.MarkOwed.String(), "the block left the longest chain, so the mark is no longer owed")

		ended, err := utxo.RollBackCreatingEnded(ctx, logger, store, stuck, md.Attempt)
		require.NoError(t, err)
		require.True(t, ended, "the attempt is an ordinary tentative one again")
	})

	t.Run("a record whose rollback began first is not stamped", func(t *testing.T) {
		stuck, md := unwinnable(t, 8303)
		hash := stuck.TxIDChainHash()

		began, err := store.BeginCreateFirstRollback(ctx, hash, md.Attempt)
		require.NoError(t, err)
		require.True(t, began)

		require.Error(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true))

		require.NotContains(t, recordBins(t, client, store, hash, 0, fields.MarkOwed), fields.MarkOwed.String(), "a rollback that has begun cannot be stopped, so the stamp would say what is not true")
	})

	t.Run("a mark off the longest chain stamps nothing", func(t *testing.T) {
		stuck, _ := unwinnable(t, 8304)
		hash := stuck.TxIDChainHash()

		require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, false))

		require.NotContains(t, recordBins(t, client, store, hash, 0, fields.MarkOwed), fields.MarkOwed.String())
	})

	// A record without the stamp is open to a rollback, and a roll-forward that found one of its
	// inputs taken would complete it as conflicting. So a stamp that fails stops the roll-forward,
	// also of a record that could be completed, and the call is repeated.
	for _, tc := range []struct {
		name string
		seed int
		mark func(hash *chainhash.Hash) error
	}{
		{"the mark on the longest chain", 8306, func(hash *chainhash.Hash) error {
			return store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true)
		}},
		{"setMined of a block on the longest chain", 8307, func(hash *chainhash.Hash) error {
			_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 1000, SubtreeIdx: 0, OnLongestChain: true})

			return err
		}},
	} {
		t.Run("a stamp that fails stops the roll-forward: "+tc.name, func(t *testing.T) {
			parent := conflictingIndexParent(t, ctx, store, tc.seed, 3)
			child := conflictingIndexTx(t, parent, []uint32{0}, 1)
			hash := child.TxIDChainHash()

			_, err := store.Create(ctx, child, 900, utxo.WithCreating(true))
			require.NoError(t, err)

			stamps := 0

			store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if _, isWrite := records[0].(*aerospike.BatchWrite); isWrite {
					stamps++

					return aerospike.ErrNetwork
				}

				return client.BatchOperate(policy, records)
			})
			t.Cleanup(func() { store.SetBatchOperateFn(nil) })

			err = tc.mark(hash)
			require.Error(t, err)
			require.ErrorIs(t, err, errors.ErrStorageError, "a stamp that failed is a fault of the store, and the error says so")
			require.True(t, errors.IsRetryableError(err), "the caller retries: %v", err)
			require.Equal(t, 1, stamps, "the stamp is the only batch write the call sent")

			got := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, hash, got))
			require.True(t, got.Creating, "a record that could be completed is not rolled forward without the stamp")
			require.False(t, got.MarkOwed)
			require.NotNil(t, recordBins(t, client, store, hash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "and the write is not applied to it")

			store.SetBatchOperateFn(nil)

			require.NoError(t, tc.mark(hash), "the repeat stamps the record and completes it")
			require.NoError(t, store.GetMeta(ctx, hash, got))
			require.False(t, got.Creating)
		})
	}
}

// TestMarkOnLongestChain_CompletesAStampedRecordWhoseParentIsPruned covers the creating record of a
// transaction that is in a block of the longest chain, whose parent was pruned after the attempt
// spent its output. The re-spend of the roll-forward finds no parent. A creating record is no
// evidence of its own spend, so without the stamp the record stays creating. The stamp says that a
// block of the longest chain holds the transaction, and no rollback can claim a stamped record, so
// the spend is accepted and the record is completed and marked. The setMined of a valid block
// would otherwise fail for good.
func TestMarkOnLongestChain_CompletesAStampedRecordWhoseParentIsPruned(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)
	cleanDB(t, client)
	require.NoError(t, store.SetBlockHeight(1000))

	// orphaned leaves the tentative record of a transaction whose attempt spent its input and
	// stopped, and then removes the parent, as the pruner does once every output of it is spent.
	orphaned := func(t *testing.T, seed int) *bt.Tx {
		t.Helper()

		parent := conflictingIndexParent(t, ctx, store, seed, 1)
		child := conflictingIndexTx(t, parent, []uint32{0}, 1)

		md, err := store.Create(ctx, child, 900, utxo.WithCreating(true))
		require.NoError(t, err)

		_, err = store.Spend(ctx, child, 900, utxo.IgnoreFlags{SkipUTXOHashCheck: true})
		require.NoError(t, err, "precondition: the attempt spent its input")

		require.NoError(t, store.ReleaseSpendLease(ctx, child.TxIDChainHash(), md.Attempt, md.Attempt))
		require.NoError(t, store.DeleteComplete(ctx, parent.TxIDChainHash()))
		require.ErrorIs(t, store.GetMeta(ctx, parent.TxIDChainHash(), &meta.Data{}), errors.ErrTxNotFound, "precondition: the parent is gone")

		return child
	}

	for _, tc := range []struct {
		name string
		seed int
		mark func(hash *chainhash.Hash) error
	}{
		{"the mark on the longest chain", 8401, func(hash *chainhash.Hash) error {
			return store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true)
		}},
		{"setMined of a block on the longest chain", 8402, func(hash *chainhash.Hash) error {
			_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 1000, SubtreeIdx: 0, OnLongestChain: true})

			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			child := orphaned(t, tc.seed)
			hash := child.TxIDChainHash()

			require.NoError(t, tc.mark(hash), "the record of a transaction on the longest chain is completed although its parent is gone")

			got := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, hash, got))
			require.False(t, got.Creating, "the record is complete")
			require.False(t, got.Conflicting)
			require.Nil(t, recordBins(t, client, store, hash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "and it is mined on the longest chain")
		})
	}

	t.Run("a spend older than the record is not a replay of a pruned one when the record is stamped", func(t *testing.T) {
		parent := conflictingIndexParent(t, ctx, store, 8404, 1)
		child := conflictingIndexTx(t, parent, []uint32{0}, 1)
		hash := child.TxIDChainHash()

		md, err := store.Create(ctx, child, 900, utxo.WithCreating(true))
		require.NoError(t, err)

		_, err = store.Spend(ctx, child, 500, utxo.IgnoreFlags{SkipUTXOHashCheck: true})
		require.NoError(t, err, "precondition: the spend is recorded at 500, before the record at 900")
		require.NoError(t, store.ReleaseSpendLease(ctx, hash, md.Attempt, md.Attempt))

		require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true), "the age rule has an arm for the stamp")

		got := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, hash, got))
		require.False(t, got.Creating, "the record is complete")
		require.False(t, got.Conflicting)
	})

	t.Run("without the stamp the record is no evidence of its spend, and stays creating", func(t *testing.T) {
		child := orphaned(t, 8403)
		hash := child.TxIDChainHash()

		_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 12, BlockHeight: 1000, SubtreeIdx: 0, OnLongestChain: false})
		require.ErrorIs(t, err, errors.ErrTxNotFound, "a block off the longest chain stamps nothing, and the spend of a parent that is gone is refused")

		got := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, hash, got))
		require.True(t, got.Creating)
		require.False(t, got.MarkOwed)
	})
}

// TestMarkOnLongestChain_RollsForwardAtTheHeightOfTheRecordsBlock covers the height the pre-flight
// spends at. The tip of the store can lag the block whose transactions are being marked. A spend at
// the tip then finds a coinbase parent immature that is mature at the height of the block, and the
// record is not completed. A record that carries the height of its block is rolled forward there.
func TestMarkOnLongestChain_RollsForwardAtTheHeightOfTheRecordsBlock(t *testing.T) {
	fx := newTxFixtures(t)

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)
	cleanDB(t, client)

	const (
		coinbaseHeight = 2000
		laggingTip     = 1990
		blockHeight    = 2005
	)

	_, err := store.Create(ctx, fx.coinbaseTx, coinbaseHeight)
	require.NoError(t, err)

	require.NoError(t, store.SetBlockHeight(laggingTip))

	child := conflictingIndexTx(t, fx.coinbaseTx, []uint32{0}, 1)
	hash := child.TxIDChainHash()

	md, err := store.Create(ctx, child, blockHeight, utxo.WithCreating(true), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 9, BlockHeight: blockHeight}))
	require.NoError(t, err)

	require.NoError(t, store.ReleaseSpendLease(ctx, hash, md.Attempt, md.Attempt))

	spends, err := store.Spend(ctx, child, laggingTip)
	require.Error(t, err)
	require.ErrorIs(t, spends[0].Err, errors.ErrTxCoinbaseImmature, "precondition: at the tip of the store the parent is not mature")

	require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true), "at the height of its block the record is completed and marked")

	got := &meta.Data{}
	require.NoError(t, store.GetMeta(ctx, hash, got))
	require.False(t, got.Creating)
	require.Nil(t, recordBins(t, client, store, hash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "it is mined on the longest chain")

	resp, err := store.GetSpend(ctx, spendHeightSpendsOf(t, child)[0])
	require.NoError(t, err)
	require.NotNil(t, resp.SpendingData, "its input is spent")
}

// TestMarkOnLongestChain_ReadsTheCreatingStateInBoundedBatches covers the read that comes before the
// mark. It covers every hash, so it is as wide as the mark: it runs in batches of
// utxostore_maxMinedBatchSize, and a batch whose read fails leaves only its own hashes out of the
// mark. The others are still marked, as the mark's own contract says.
func TestMarkOnLongestChain_ReadsTheCreatingStateInBoundedBatches(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.MaxMinedBatchSize = 2
	tSettings.UtxoStore.MaxMinedRoutines = 1

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)
	cleanDB(t, client)
	require.NoError(t, store.SetBlockHeight(1000))

	// isStateRead reports whether a batch is one of the pre-flight's reads, and of which keys.
	isStateRead := func(records []aerospike.BatchRecordIfc) bool {
		for _, record := range records {
			read, ok := record.(*aerospike.BatchRead)
			if !ok || len(read.BinNames) != 3 || read.BinNames[0] != fields.Creating.String() {
				return false
			}
		}

		return len(records) > 0
	}

	unminedSinceOf := func(t *testing.T, hash *chainhash.Hash) any {
		return recordBins(t, client, store, hash, 0, fields.UnminedSince)[fields.UnminedSince.String()]
	}

	// seven stores seven unmined transactions, the fourth of which is a creating record that the
	// pre-flight completes.
	seven := func(t *testing.T, seed int) []chainhash.Hash {
		t.Helper()

		parent := conflictingIndexParent(t, ctx, store, seed, 7)
		hashes := make([]chainhash.Hash, 0, 7)

		for vout := uint32(0); vout < 7; vout++ {
			tx := conflictingIndexTx(t, parent, []uint32{vout}, 1)

			if vout == 3 {
				_, err := store.Create(ctx, tx, 900, utxo.WithCreating(true))
				require.NoError(t, err)
			} else {
				_, _, err := store.SpendAndCreate(ctx, tx, 900)
				require.NoError(t, err)
			}

			hashes = append(hashes, *tx.TxIDChainHash())
		}

		return hashes
	}

	t.Run("the read is sent in batches, and a creating record in a later batch is still found", func(t *testing.T) {
		hashes := seven(t, 8401)

		var sizes []int

		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if isStateRead(records) {
				sizes = append(sizes, len(records))
			}

			return client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, hashes, true))

		store.SetBatchOperateFn(nil)

		require.Equal(t, []int{2, 2, 2, 1}, sizes, "seven hashes are read in batches of two")

		got := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, &hashes[3], got))
		require.False(t, got.Creating, "the creating record, read in the second batch through reused records, was completed")

		for i := range hashes {
			require.Nil(t, unminedSinceOf(t, &hashes[i]), "transaction %d is marked", i)
		}
	})

	t.Run("a batch whose read fails leaves only its own hashes out of the mark", func(t *testing.T) {
		hashes := seven(t, 8402)

		batch := 0

		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if isStateRead(records) {
				batch++

				if batch == 3 {
					return aerospike.ErrNetwork
				}
			}

			return client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		err := store.MarkTransactionsOnLongestChain(ctx, hashes, true)
		require.Error(t, err, "the hashes whose state could not be read are reported")
		require.ErrorIs(t, err, errors.ErrStorageError, "a read that failed is a fault of the store, and the error says so")

		store.SetBatchOperateFn(nil)

		for i := range hashes {
			if i == 4 || i == 5 {
				require.NotNil(t, unminedSinceOf(t, &hashes[i]), "transaction %d was in the batch that could not be read: it is not known to be complete, so it is not marked", i)

				continue
			}

			require.Nil(t, unminedSinceOf(t, &hashes[i]), "transaction %d is marked although another batch failed", i)
		}
	})
}
