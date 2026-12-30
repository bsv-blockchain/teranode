package aerospike_test

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// TestSetConflictingCascade_Aerospike verifies that MarkConflictingRecursively
// cascades the conflicting flag to all spending descendants against real Aerospike.
func TestSetConflictingCascade_Aerospike(t *testing.T) {
	t.Parallel()

	fx := newTxFixtures(t)

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	buildChildTx := func(t *testing.T, parentTx *bt.Tx, vout uint32) *bt.Tx {
		t.Helper()
		child := bt.NewTx()
		require.NoError(t, child.From(
			parentTx.TxIDChainHash().String(), vout,
			parentTx.Outputs[vout].LockingScript.String(),
			parentTx.Outputs[vout].Satoshis,
		))
		require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa",
			parentTx.Outputs[vout].Satoshis/3))
		return child
	}

	t.Run("MarkConflictingRecursively cascades to child", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		// tests.ParentTx is the grandparent — needed because tx's input references it
		// and SetConflicting calls updateParentConflictingChildren internally.
		// A copy of tests.ParentTx with a txid of its own, as tx's parent: the server is shared with
		// other tests.
		grandparent := uniqueTx(tests.ParentTx.Clone())
		fx.tx = repointInputs(t, fx.tx, tests.ParentTx, grandparent)

		_, err := store.Create(ctx, grandparent, 999)
		require.NoError(t, err)

		_, err = store.Create(ctx, fx.tx, 1000)
		require.NoError(t, err)

		childTx := buildChildTx(t, fx.tx, 0)
		_, err = store.Create(ctx, childTx, 1001)
		require.NoError(t, err)

		// Spend tx's output 0 with childTx — sets spender metadata
		// that SetConflicting uses to discover children.
		_, err = store.Spend(ctx, childTx, store.GetBlockHeight()+1)
		require.NoError(t, err)

		parentHash := *fx.tx.TxIDChainHash()
		_, markedHashes, err := utxo.MarkConflictingRecursively(ctx, store, []chainhash.Hash{parentHash})
		require.NoError(t, err)
		require.Equal(t, []chainhash.Hash{parentHash, *childTx.TxIDChainHash()}, markedHashes,
			"marked set must be returned in BFS order: parent first, then cascaded child")

		parentMeta, err := store.Get(ctx, fx.tx.TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.True(t, parentMeta.Conflicting, "parent must be conflicting")

		childMeta, err := store.Get(ctx, childTx.TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.True(t, childMeta.Conflicting,
			"child must be cascaded to conflicting when parent is marked conflicting")
	})

	// A parent that refuses the append on every retry must not block the mark: the real server's
	// refusal of a non-list bin is reported (logged and counted) and the transaction is marked.
	t.Run("a parent whose conflicting children bin is not a list does not block the mark", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		grandparent := uniqueTx(tests.ParentTx.Clone())
		fx.tx = repointInputs(t, fx.tx, tests.ParentTx, grandparent)

		_, err := store.Create(ctx, grandparent, 999)
		require.NoError(t, err)

		_, err = store.Create(ctx, fx.tx, 1000)
		require.NoError(t, err)

		// A conflictingChildren bin that is not a list makes the server refuse the list append.
		key, err := aerospike.NewKey(aerospikeNamespace, aerospikeSet, grandparent.TxIDChainHash().CloneBytes())
		require.NoError(t, err)
		require.NoError(t, client.PutBins(nil, key, aerospike.NewBin(fields.ConflictingChildren.String(), 7)))

		refusedBefore := teranode_aerospike.ConflictingChildrenRefusedForTest()

		_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*fx.tx.TxIDChainHash()}, true)
		require.NoError(t, err)

		meta, err := store.Get(ctx, fx.tx.TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.True(t, meta.Conflicting, "a permanent parent refusal must not leave the transaction unmarked")
		require.InDelta(t, refusedBefore+1, teranode_aerospike.ConflictingChildrenRefusedForTest(), 0, "the dropped edge is counted")
	})

	// A record refused part-way through a cascade stays unmarked, but the walk goes on through its
	// children and its siblings', and the refusal is returned once the walk ends.
	t.Run("a refused record in a cascade level does not stop the descendants", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		grandparent := uniqueTx(tests.ParentTx.Clone())
		fx.tx = repointInputs(t, fx.tx, tests.ParentTx, grandparent)

		_, err := store.Create(ctx, grandparent, 999)
		require.NoError(t, err)

		_, err = store.Create(ctx, fx.tx, 1000)
		require.NoError(t, err)

		create := func(t *testing.T, parent *bt.Tx, vout uint32, height uint32) *bt.Tx {
			t.Helper()

			child := buildChildTx(t, parent, vout)
			_, err := store.Create(ctx, child, height)
			require.NoError(t, err)

			_, err = store.Spend(ctx, child, store.GetBlockHeight()+1)
			require.NoError(t, err)

			return child
		}

		childA := create(t, fx.tx, 0, 1001)
		childB := create(t, fx.tx, 1, 1001)
		grandchildA := create(t, childA, 0, 1002)
		grandchildB := create(t, childB, 0, 1002)

		keyB, err := aerospike.NewKey(aerospikeNamespace, aerospikeSet, childB.TxIDChainHash().CloneBytes())
		require.NoError(t, err)

		// Only childB's flag write, the first write to its key: grandchildB's parent update writes
		// to it too, and refusing that would hide a walk into childB's branch.
		refuseFirstWriteTo(t, store, client, keyB, types.UDF_BAD_RESPONSE)

		_, _, err = utxo.MarkConflictingRecursively(ctx, store, []chainhash.Hash{*fx.tx.TxIDChainHash()})
		store.SetBatchOperateFn(nil)

		require.ErrorContains(t, err, "could not write the conflicting flag of "+childB.TxIDChainHash().String())

		for _, want := range []struct {
			tx          *bt.Tx
			conflicting bool
		}{
			{fx.tx, true},
			{childA, true},
			{grandchildA, true},
			{childB, false},
			{grandchildB, true},
		} {
			meta, err := store.Get(ctx, want.tx.TxIDChainHash(), fields.Conflicting)
			require.NoError(t, err)
			require.Equal(t, want.conflicting, meta.Conflicting, want.tx.TxIDChainHash().String())
		}
	})

	// A refusal for one transaction leaves only that one unmarked: the rest of the batch is marked,
	// and the unmarked one's children are still returned, but not its spends. A flag record already
	// gone is not a refusal: its spends are returned too.
	for _, tc := range []struct {
		name       string
		refuseFlag bool // refuse tx1's own flag write rather than its parent's update
		code       types.ResultCode
	}{
		{"a refused parent leaves the other transactions in the batch marked", false, types.UDF_BAD_RESPONSE},
		{"a refused flag write leaves the other transactions in the batch marked", true, types.UDF_BAD_RESPONSE},
		{"a flag record gone before its write keeps its spends and children", true, types.KEY_NOT_FOUND_ERROR},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*fx = *newTxFixtures(t)

			grandparent := uniqueTx(tests.ParentTx.Clone())
			fx.tx = repointInputs(t, fx.tx, tests.ParentTx, grandparent)

			_, err := store.Create(ctx, grandparent, 999)
			require.NoError(t, err)

			_, err = store.Create(ctx, fx.tx, 1000)
			require.NoError(t, err)

			childA := buildChildTx(t, fx.tx, 0)
			_, err = store.Create(ctx, childA, 1001)
			require.NoError(t, err)

			// tx1's parent is fx.tx, tx2's parent is childA.
			tx1 := buildChildTx(t, fx.tx, 1)
			tx2 := buildChildTx(t, childA, 0)

			for _, tx := range []*bt.Tx{tx1, tx2} {
				_, err = store.Create(ctx, tx, 1002)
				require.NoError(t, err)
			}

			// tx1 stays unmarked, but its child is returned so a cascade still marks it.
			tx1Child := buildChildTx(t, tx1, 0)
			_, err = store.Create(ctx, tx1Child, 1003)
			require.NoError(t, err)
			_, err = store.Spend(ctx, tx1Child, store.GetBlockHeight()+1)
			require.NoError(t, err)

			refusedTx, wantErr := fx.tx, "could not update the conflicting children of parent "+fx.tx.TxIDChainHash().String()
			if tc.refuseFlag {
				refusedTx, wantErr = tx1, "could not write the conflicting flag of "+tx1.TxIDChainHash().String()
			}

			refusedKey, err := aerospike.NewKey(aerospikeNamespace, aerospikeSet, refusedTx.TxIDChainHash().CloneBytes())
			require.NoError(t, err)

			refuseFirstWriteTo(t, store, client, refusedKey, tc.code)

			spends, children, err := store.SetConflicting(ctx, []chainhash.Hash{*tx1.TxIDChainHash(), *tx2.TxIDChainHash()}, true)
			store.SetBatchOperateFn(nil)

			gone := tc.code == types.KEY_NOT_FOUND_ERROR
			if gone {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, wantErr)
			}

			require.Contains(t, children, *tx1Child.TxIDChainHash(), "the unmarked transaction's child is returned")

			spenders := make([]chainhash.Hash, 0, len(spends))
			for _, spend := range spends {
				spenders = append(spenders, *spend.SpendingData.TxID)
			}

			require.Contains(t, spenders, *tx2.TxIDChainHash(), "the marked transaction's spends are returned")
			if gone {
				require.Contains(t, spenders, *tx1.TxIDChainHash(), "a record gone before its write keeps its spends")
			} else {
				require.NotContains(t, spenders, *tx1.TxIDChainHash(), "the unmarked transaction's spends are left out")
			}

			for _, want := range []struct {
				tx          *bt.Tx
				conflicting bool
			}{{tx1, false}, {tx2, true}} {
				meta, err := store.Get(ctx, want.tx.TxIDChainHash(), fields.Conflicting)
				require.NoError(t, err)
				require.Equal(t, want.conflicting, meta.Conflicting, want.tx.TxIDChainHash().String())
			}
		})
	}

	// A conflicting create whose parent update fails as a whole fails, so the caller retries it.
	t.Run("a conflicting create fails when its parent update fails as a whole", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		grandparent := uniqueTx(tests.ParentTx.Clone())
		fx.tx = repointInputs(t, fx.tx, tests.ParentTx, grandparent)

		_, err := store.Create(ctx, grandparent, 999)
		require.NoError(t, err)

		var writes int

		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if _, read := records[0].(*aerospike.BatchRead); !read {
				writes++
				if writes == 1 {
					return aerospike.ErrTimeout
				}
			}

			return client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		_, err = store.Create(ctx, fx.tx, 1000, utxo.WithConflicting(true))
		store.SetBatchOperateFn(nil)

		require.ErrorContains(t, err, "failed to update parent conflicting children")
	})

	// A batch that fails as a whole, or a cancelled context, stops the call before the rest of the
	// transactions: their parent updates would most likely fail the same way, one timeout each. Its
	// error is kept even when more refusals came before it than the joined error holds.
	for _, stop := range []string{"a parent batch that fails as a whole", "a context cancelled during the parent updates"} {
		t.Run(stop+" stops SetConflicting before the rest", func(t *testing.T) {
			*fx = *newTxFixtures(t)

			grandparent := uniqueTx(tests.ParentTx.Clone())
			fx.tx = repointInputs(t, fx.tx, tests.ParentTx, grandparent)

			_, err := store.Create(ctx, grandparent, 999)
			require.NoError(t, err)

			_, err = store.Create(ctx, fx.tx, 1000)
			require.NoError(t, err)

			tx1 := buildChildTx(t, fx.tx, 1)
			tx2 := buildChildTx(t, fx.tx, 2)

			for _, tx := range []*bt.Tx{tx1, tx2} {
				_, err = store.Create(ctx, tx, 1001)
				require.NoError(t, err)
			}

			callCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			const refusals = 10

			var writes int

			store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if _, read := records[0].(*aerospike.BatchRead); !read {
					writes++

					if writes <= refusals {
						for _, rec := range records {
							rec.BatchRec().ResultCode = types.FAIL_FORBIDDEN
							rec.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.FAIL_FORBIDDEN}
						}

						return nil
					}

					if writes == refusals+1 {
						if stop == "a parent batch that fails as a whole" {
							return aerospike.ErrTimeout
						}

						cancel()
					}
				}

				return client.BatchOperate(policy, records)
			})
			t.Cleanup(func() { store.SetBatchOperateFn(nil) })

			hashes := append(slices.Repeat([]chainhash.Hash{*tx1.TxIDChainHash()}, refusals+1), *tx2.TxIDChainHash())
			_, _, err = store.SetConflicting(callCtx, hashes, true)
			store.SetBatchOperateFn(nil)

			require.ErrorContains(t, err, "could not update the conflicting children of parent", "the refusals are reported")
			require.Equal(t, refusals+1, writes, "nothing is written after the parent batch that stopped the call")

			if stop == "a parent batch that fails as a whole" {
				require.True(t, errors.IsTransientLocalError(err), "a failed parent batch is a store fault: %v", err)
				require.ErrorContains(t, err, "could not update parent conflicting children")
			} else {
				require.ErrorIs(t, err, errors.ErrContextCanceled)
				require.ErrorContains(t, err, "stopped before marking the rest of the batch")
			}

			for _, tx := range []*bt.Tx{tx1, tx2} {
				meta, err := store.Get(ctx, tx.TxIDChainHash(), fields.Conflicting)
				require.NoError(t, err)
				require.False(t, meta.Conflicting)
			}
		})
	}

	// A rejection stamped on one record, in either batch SetConflicting sends: the parent's
	// conflictingChildren update, or the transaction's own flag write.
	// A parent that is gone has no conflictingChildren list to update; the transaction is still marked.
	t.Run("a parent that is gone is skipped and the transaction is marked", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		// tx spends a grandparent that is never created.
		grandparent := uniqueTx(tests.ParentTx.Clone())
		fx.tx = repointInputs(t, fx.tx, tests.ParentTx, grandparent)

		_, err := store.Create(ctx, fx.tx, 1000)
		require.NoError(t, err)

		_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*fx.tx.TxIDChainHash()}, true)
		require.NoError(t, err)

		meta, err := store.Get(ctx, fx.tx.TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.True(t, meta.Conflicting)
	})

	// Every parent result is read, so a permanent refusal is counted behind another parent's
	// failure, or when the parent batch fails as a whole.
	for _, tc := range []struct {
		name     string
		batchErr aerospike.Error // returned with the stamped records; nil for per-record results only
	}{
		{name: "a permanent parent refusal after another parent's failure is still counted"},
		{name: "a permanent parent refusal in a batch that failed as a whole is still counted", batchErr: aerospike.ErrTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*fx = *newTxFixtures(t)

			parentA := uniqueTx(tests.ParentTx.Clone())
			parentB := uniqueTx(tests.ParentTx.Clone())

			tx := fx.tx.Clone()
			second := *tx.Inputs[0]
			tx.Inputs = append(tx.Inputs, &second)
			require.NoError(t, tx.Inputs[0].PreviousTxIDAdd(parentA.TxIDChainHash()))
			require.NoError(t, tx.Inputs[1].PreviousTxIDAdd(parentB.TxIDChainHash()))

			_, err := store.Create(ctx, tx, 1000)
			require.NoError(t, err)

			parents := map[string]*bt.Tx{}
			for _, parent := range []*bt.Tx{parentA, parentB} {
				key, kerr := aerospike.NewKey(aerospikeNamespace, aerospikeSet, parent.TxIDChainHash().CloneBytes())
				require.NoError(t, kerr)

				parents[string(key.Digest())] = parent
			}

			// The parent batch's order is not fixed, so the first parent write in it fails and the
			// next one is too big: the permanent refusal always comes after the other failure.
			var failing *bt.Tx

			store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				var send []aerospike.BatchRecordIfc

				stamped := false

				for _, r := range records {
					parent, isParent := parents[string(r.BatchRec().Key.Digest())]
					if _, read := r.(*aerospike.BatchRead); read || !isParent {
						send = append(send, r)
						continue
					}

					code := types.RECORD_TOO_BIG
					if failing == nil {
						failing, code = parent, types.UDF_BAD_RESPONSE
					}

					r.BatchRec().ResultCode = code
					r.BatchRec().Err = &aerospike.AerospikeError{ResultCode: code}
					stamped = true
				}

				if len(send) > 0 {
					if err := client.BatchOperate(policy, send); err != nil {
						return err
					}
				}

				if stamped {
					return tc.batchErr
				}

				return nil
			})
			t.Cleanup(func() { store.SetBatchOperateFn(nil) })

			refusedBefore := teranode_aerospike.ConflictingChildrenRefusedForTest()

			_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, true)
			store.SetBatchOperateFn(nil)

			require.Error(t, err)

			if tc.batchErr == nil {
				require.ErrorContains(t, err, failing.TxIDChainHash().String(), "the failing parent is named")
			}

			require.InDelta(t, refusedBefore+1, teranode_aerospike.ConflictingChildrenRefusedForTest(), 0, "the too-big parent is counted")
		})
	}

	// A missing flag record is skipped, and PARAMETER_ERROR on a native write turns native ops off.
	parentOf := func(grandparent, _ *bt.Tx) *chainhash.Hash { return grandparent.TxIDChainHash() }
	txOf := func(_, tx *bt.Tx) *chainhash.Hash { return tx.TxIDChainHash() }

	for _, tc := range []struct {
		name       string
		target     func(grandparent, tx *bt.Tx) *chainhash.Hash
		code       types.ResultCode
		create     bool // mark through Create with the conflicting option instead of SetConflicting
		nativeOn   bool
		wantErr    string
		wantNative bool
		wantMarked bool // checked for a parent target only: a refused flag write is stamped, not stored
	}{
		{
			name:    "a parent update the server rejects fails SetConflicting",
			target:  parentOf,
			code:    types.UDF_BAD_RESPONSE,
			wantErr: "could not update the conflicting children of parent ",
		},
		{
			name:       "a parent too big to take the child is reported and the transaction is marked",
			target:     parentOf,
			code:       types.RECORD_TOO_BIG,
			wantMarked: true,
		},
		{
			name:    "a parent update the server rejects fails Create of a conflicting transaction",
			target:  parentOf,
			code:    types.UDF_BAD_RESPONSE,
			create:  true,
			wantErr: "could not update the conflicting children",
		},
		{
			name:       "a parent too big to take the child does not fail Create of a conflicting transaction",
			target:     parentOf,
			code:       types.RECORD_TOO_BIG,
			create:     true,
			wantMarked: true,
		},
		{
			name:    "a conflicting flag the server rejects fails SetConflicting",
			target:  txOf,
			code:    types.UDF_BAD_RESPONSE,
			wantErr: "could not write the conflicting flag",
		},
		{
			name:   "a conflicting flag whose record is gone is skipped",
			target: txOf,
			code:   types.KEY_NOT_FOUND_ERROR,
		},
		{
			name:       "a native flag write the server does not know turns native ops off",
			target:     txOf,
			code:       types.PARAMETER_ERROR,
			nativeOn:   true,
			wantErr:    "could not write the conflicting flag",
			wantNative: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*fx = *newTxFixtures(t)

			grandparent := uniqueTx(tests.ParentTx.Clone())
			fx.tx = repointInputs(t, fx.tx, tests.ParentTx, grandparent)

			_, err := store.Create(ctx, grandparent, 999)
			require.NoError(t, err)

			if !tc.create {
				_, err = store.Create(ctx, fx.tx, 1000)
				require.NoError(t, err)
			}

			key, err := aerospike.NewKey(aerospikeNamespace, aerospikeSet, tc.target(grandparent, fx.tx).CloneBytes())
			require.NoError(t, err)

			if tc.nativeOn {
				// The store's background index self-test would demote native ops on its own.
				store.StopConflictingIndexSelfTest()

				wasNative := store.UsesNativeTeranodeOps()
				store.SetNativeMarkForTest(true)
				t.Cleanup(func() { store.SetNativeMarkForTest(wasNative) })
			}

			restore := store.WrapBatchOperateForTest(func(records []aerospike.BatchRecordIfc) {
				for _, r := range records {
					// Only writes: the reads of the records before them must still succeed.
					if _, read := r.(*aerospike.BatchRead); !read && bytes.Equal(r.BatchRec().Key.Digest(), key.Digest()) {
						r.BatchRec().Err = &aerospike.AerospikeError{ResultCode: tc.code}
					}
				}
			})
			t.Cleanup(restore)

			if tc.create {
				_, err = store.Create(ctx, fx.tx, 1000, utxo.WithConflicting(true))
			} else {
				_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*fx.tx.TxIDChainHash()}, true)
			}
			restore()

			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)

				if tc.target(grandparent, fx.tx).IsEqual(grandparent.TxIDChainHash()) {
					require.ErrorContains(t, err, grandparent.TxIDChainHash().String(), "the parent is named by its txid")
				}
				require.ErrorIs(t, err, errors.ErrStorageError, "a rejected record is a local storage failure")
			}

			if tc.nativeOn {
				require.Equal(t, tc.wantNative, store.UsesNativeTeranodeOps())
			}

			if tc.target(grandparent, fx.tx).IsEqual(grandparent.TxIDChainHash()) {
				meta, getErr := store.Get(ctx, fx.tx.TxIDChainHash(), fields.Conflicting)
				if tc.create && !tc.wantMarked {
					require.Error(t, getErr, "a refused parent stops Create before the record is written")
				} else {
					require.NoError(t, getErr)
					require.Equal(t, tc.wantMarked, meta.Conflicting)
				}
			}
		})
	}

	t.Run("three-level chain cascades to all descendants", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		// A copy of tests.ParentTx with a txid of its own, as tx's parent: the server is shared with
		// other tests.
		grandparent := uniqueTx(tests.ParentTx.Clone())
		fx.tx = repointInputs(t, fx.tx, tests.ParentTx, grandparent)

		_, err := store.Create(ctx, grandparent, 999)
		require.NoError(t, err)

		_, err = store.Create(ctx, fx.tx, 1000)
		require.NoError(t, err)

		childTx := buildChildTx(t, fx.tx, 0)
		_, err = store.Create(ctx, childTx, 1001)
		require.NoError(t, err)

		_, err = store.Spend(ctx, childTx, store.GetBlockHeight()+1)
		require.NoError(t, err)

		grandchildTx := buildChildTx(t, childTx, 0)
		_, err = store.Create(ctx, grandchildTx, 1002)
		require.NoError(t, err)

		_, err = store.Spend(ctx, grandchildTx, store.GetBlockHeight()+1)
		require.NoError(t, err)

		parentHash := *fx.tx.TxIDChainHash()
		_, markedHashes, err := utxo.MarkConflictingRecursively(ctx, store, []chainhash.Hash{parentHash})
		require.NoError(t, err)
		require.Equal(t,
			[]chainhash.Hash{parentHash, *childTx.TxIDChainHash(), *grandchildTx.TxIDChainHash()},
			markedHashes,
			"marked set must be returned in BFS order: parent, child, grandchild")

		parentMeta, err := store.Get(ctx, fx.tx.TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.True(t, parentMeta.Conflicting)

		childMeta, err := store.Get(ctx, childTx.TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.True(t, childMeta.Conflicting, "child must be cascaded to conflicting")

		gcMeta, err := store.Get(ctx, grandchildTx.TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.True(t, gcMeta.Conflicting, "grandchild must be cascaded to conflicting via BFS")
	})
}

// repointInputs returns a copy of tx whose inputs that spend from's outputs spend to's instead.
func repointInputs(t *testing.T, tx, from, to *bt.Tx) *bt.Tx {
	t.Helper()

	repointed := tx.Clone()
	for _, in := range repointed.Inputs {
		if in.PreviousTxIDChainHash().IsEqual(from.TxIDChainHash()) {
			require.NoError(t, in.PreviousTxIDAdd(to.TxIDChainHash()))
		}
	}

	return repointed
}

// refuseFirstWriteTo makes the server refuse the first write to key without sending it, so the
// record stays as it was, and stamps code on it as the client reports a server rejection.
func refuseFirstWriteTo(t *testing.T, store *teranode_aerospike.Store, client *uaerospike.Client, key *aerospike.Key, code types.ResultCode) {
	t.Helper()

	refused := false

	store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		send := make([]aerospike.BatchRecordIfc, 0, len(records))

		var target aerospike.BatchRecordIfc

		for _, r := range records {
			if _, read := r.(*aerospike.BatchRead); !read && !refused && bytes.Equal(r.BatchRec().Key.Digest(), key.Digest()) {
				target, refused = r, true
				continue
			}

			send = append(send, r)
		}

		var err aerospike.Error
		if len(send) > 0 {
			err = client.BatchOperate(policy, send)
		}

		if target != nil {
			target.BatchRec().ResultCode = code
			target.BatchRec().Err = &aerospike.AerospikeError{ResultCode: code}
		}

		return err
	})
	t.Cleanup(func() { store.SetBatchOperateFn(nil) })
}
