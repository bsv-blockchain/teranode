package aerospike_test

import (
	"bytes"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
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

		_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*fx.tx.TxIDChainHash()}, true)
		require.NoError(t, err)

		meta, err := store.Get(ctx, fx.tx.TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.True(t, meta.Conflicting, "a permanent parent refusal must not leave the transaction unmarked")
	})

	// A record refused part-way through a cascade stops only its own branch: its siblings'
	// descendants are still marked, and the refusal is returned once the walk ends.
	t.Run("a refused record in a cascade level does not stop its siblings' descendants", func(t *testing.T) {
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
		stamped := false
		restore := store.WrapBatchOperateForTest(func(records []aerospike.BatchRecordIfc) {
			for _, r := range records {
				if _, read := r.(*aerospike.BatchRead); !read && !stamped && bytes.Equal(r.BatchRec().Key.Digest(), keyB.Digest()) {
					r.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.UDF_BAD_RESPONSE}
					stamped = true
				}
			}
		})
		t.Cleanup(restore)

		_, _, err = utxo.MarkConflictingRecursively(ctx, store, []chainhash.Hash{*fx.tx.TxIDChainHash()})
		restore()

		require.ErrorContains(t, err, "could not write the conflicting flag of "+childB.TxIDChainHash().String())

		for _, want := range []struct {
			tx          *bt.Tx
			conflicting bool
		}{
			{fx.tx, true},
			{childA, true},
			{grandchildA, true},
			// childB's flag is written before the stamp; the refusal keeps the walk out of its branch.
			{grandchildB, false},
		} {
			meta, err := store.Get(ctx, want.tx.TxIDChainHash(), fields.Conflicting)
			require.NoError(t, err)
			require.Equal(t, want.conflicting, meta.Conflicting, want.tx.TxIDChainHash().String())
		}
	})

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
