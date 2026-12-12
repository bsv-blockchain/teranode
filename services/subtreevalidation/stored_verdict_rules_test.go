package subtreevalidation

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/pkg/txrules"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation/subtreevalidation_api"
	"github.com/bsv-blockchain/teranode/services/validator"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// opTrueSpend returns a tx spending the OP_TRUE output of a coinbase mined at 50, with the
// given unlocking script, lock time and sequence number. It has no signature, so any lock
// time can be set.
func opTrueSpend(t *testing.T, f *conflictingFixture, unlocking []byte, lockTime, sequence uint32) *bt.Tx {
	t.Helper()

	opTrue := bscript.NewFromBytes([]byte{bscript.OpTRUE})

	parent := transactions.Create(t,
		transactions.WithCoinbaseData(50, "/stored verdict rules parent/"),
		transactions.WithOutput(100_000, opTrue),
	)
	_, err := f.store.Create(t.Context(), parent, 50, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 50, BlockHeight: 50, SubtreeIdx: 0}))
	require.NoError(t, err)

	tx := bt.NewTx()
	tx.LockTime = lockTime
	input := &bt.Input{
		PreviousTxOutIndex: 0,
		SequenceNumber:     sequence,
		UnlockingScript:    bscript.NewFromBytes(unlocking),
	}
	require.NoError(t, input.PreviousTxIDAdd(parent.TxIDChainHash()))
	tx.Inputs = append(tx.Inputs, input)
	tx.AddOutput(&bt.Output{Satoshis: 90_000, LockingScript: opTrue})

	return tx
}

// storedAt validates tx at height in block context, straight to the validator, past the
// recorder: the block path has not seen the tx.
func storedAt(t *testing.T, f *conflictingFixture, tx *bt.Tx, height uint32) {
	t.Helper()

	_, err := f.recorder.Interface.ValidateWithOptions(t.Context(), tx.Clone(), height,
		validator.ProcessOptions(validator.WithSkipPolicyChecks(true), validator.WithAddTXToBlockAssembly(false)))
	require.NoError(t, err)

	stored := &meta.Data{}
	require.NoError(t, f.store.GetMeta(t.Context(), tx.TxIDChainHash(), stored))
	require.Equal(t, height, stored.UnminedSince, "precondition: the record names the height it was validated at")
}

// storedBelowGenesis returns a tx the node validated at 99, below regtest's Genesis at 100,
// whose unlocking script, OP_1 OP_1 OP_ADD, is not push-only: valid at 99, invalid at the
// height of the fixture's blocks, 101.
func storedBelowGenesis(t *testing.T, f *conflictingFixture) *bt.Tx {
	t.Helper()

	require.Equal(t, uint32(100), f.settings.ChainCfgParams.GenesisActivationHeight)

	tx := opTrueSpend(t, f, []byte{bscript.Op1, bscript.Op1, bscript.OpADD}, 0, 0xffffffff)
	storedAt(t, f, tx, 99)

	return tx
}

// TestBlockPathRechecksStoredVerdictUnderOtherRules pins that a block takes a stored tx's
// verdict only where it holds at the block's own height. The UTXO store keeps one verdict per
// txid, recording no script flags. A tx validated below an activation height, Genesis here,
// was accepted above it on that stored verdict alone, while a node that had not seen it
// validated it at the block's height and rejected the block: the same block, opposite
// verdicts. bitcoin-sv clears its script cache and mempool when the tip crosses Genesis or
// Chronicle (FinalizeEraCrossing) for the same reason.
func TestBlockPathRechecksStoredVerdictUnderOtherRules(t *testing.T) {
	entryPoints := blockEntryPoints()
	entryPoints["cached subtree"] = viaCachedSubtree

	rechecks := func() float64 {
		return testutil.ToFloat64(prometheusSubtreeValidationStoredVerdictRechecks)
	}

	for name, check := range entryPoints {
		t.Run(name+": a tx validated below Genesis is checked again above it", func(t *testing.T) {
			f := newConflictingFixture(t)
			tx := storedBelowGenesis(t, f)

			err := check(t, f, tx)
			require.True(t, errors.Is(err, errors.ErrTxInvalid), "the unlocking script is not push-only at the block's height: %v", err)
			require.False(t, f.recorder.validated(*tx.TxIDChainHash()), "the check writes nothing")
		})

		t.Run(name+": a verdict under the block's rules is taken", func(t *testing.T) {
			f := newConflictingFixture(t)

			stored := &meta.Data{}
			require.NoError(t, f.store.GetMeta(t.Context(), f.winner.TxIDChainHash(), stored))
			require.Equal(t, uint32(101), stored.UnminedSince, "precondition: validated at the block's height")

			before := rechecks()

			require.NoError(t, check(t, f, f.winner))
			require.False(t, f.recorder.validated(*f.winner.TxIDChainHash()))
			require.Equal(t, before, rechecks(), "a verdict that holds is not checked again")
		})

		// A reorg or an invalidation backdates unmined_since (utxo.BackdatedUnminedSince), which
		// then names no height the tx was validated at.
		t.Run(name+": a tx moved back by a reorg is checked again", func(t *testing.T) {
			f := newConflictingFixture(t)

			_, err := f.store.RawDB().ExecContext(t.Context(), "UPDATE transactions SET unmined_since = 1 WHERE hash = $1", f.winner.TxIDChainHash()[:])
			require.NoError(t, err)

			before := rechecks()

			require.NoError(t, check(t, f, f.winner), "still valid at the block's height")
			require.False(t, f.recorder.validated(*f.winner.TxIDChainHash()), "the check writes nothing")
			require.Greater(t, rechecks(), before, "checked again")
		})

		// A lock time that is a height is final at any height above one it was final at
		// (TestStoredCheckFor covers a time).
		t.Run(name+": a tx locked to a height takes its verdict", func(t *testing.T) {
			f := newConflictingFixture(t)

			tx := opTrueSpend(t, f, []byte{bscript.Op1}, 50, 0)
			storedAt(t, f, tx, 101)

			before := rechecks()

			require.NoError(t, check(t, f, tx))
			require.Equal(t, before, rechecks(), "not checked again")
		})

		// A competing block at the tip's height holds txs validated for the tip's next block,
		// above it, under the same rules: only coinbase maturity can differ, and is checked.
		t.Run(name+": a tx validated above the block spending a mature coinbase is taken", func(t *testing.T) {
			f := newConflictingFixture(t)

			tx := opTrueSpend(t, f, []byte{bscript.Op1}, 0, 0xffffffff)
			storedAt(t, f, tx, 102)

			before := rechecks()

			require.NoError(t, check(t, f, tx), "the coinbase, mined at 50, is mature at 101")
			require.False(t, f.recorder.validated(*tx.TxIDChainHash()), "the check writes nothing")
			require.Equal(t, before, rechecks(), "no full recheck")
		})

		// The parent, the fixture's winner, is unmined, so the check reads it at the
		// unconfirmed-parent sentinel. A tx checked again gets the verdict the entry point gives
		// a tx it has not seen: the block paths resolve the sentinel to the block's height, the
		// non-legacy checkSubtreeFromBlock does not.
		t.Run(name+": a tx with an unmined parent checked again gets a new tx's verdict", func(t *testing.T) {
			childOfWinner := func(f *conflictingFixture) *bt.Tx {
				return transactions.Create(t,
					transactions.WithPrivateKey(f.privateKey),
					transactions.WithInput(f.winner, 0, f.privateKey),
					transactions.WithP2PKHOutputs(1, 50_000, f.privateKey.PubKey()),
				)
			}

			// the cached-record entry point needs the tx stored; a new tx takes the same path
			// without the cache
			freshCheck := check
			if name == "checkSubtreeFromBlock cached record" {
				freshCheck = entryPoints["checkSubtreeFromBlock http"]
			}

			f := newConflictingFixture(t)
			fresh := freshCheck(t, f, childOfWinner(f))

			f = newConflictingFixture(t)
			child := childOfWinner(f)

			_, err := f.recorder.Interface.Validate(t.Context(), child.Clone(), 101)
			require.NoError(t, err)

			_, err = f.store.RawDB().ExecContext(t.Context(), "UPDATE transactions SET unmined_since = 1 WHERE hash = $1", child.TxIDChainHash()[:])
			require.NoError(t, err)

			before := rechecks()
			again := check(t, f, child)

			require.Greater(t, rechecks(), before, "checked again")
			require.Equal(t, fresh == nil, again == nil, "new tx: %v, checked again: %v", fresh, again)

			if !strings.HasPrefix(name, "checkSubtreeFromBlock http") && name != "checkSubtreeFromBlock cached record" {
				require.NoError(t, again, "the block paths resolve an unmined parent to the block's height")
			}
		})
	}
}

// TestStoredCheckFor pins what a block does with a stored verdict, from the record alone.
// Regtest: Genesis at 100, Chronicle at 200; the tip is 1000 and the unmined retention 144, so an unmined_since
// at or below 856 is backdated.
func TestStoredCheckFor(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UnminedTxRetention = 144

	server := &Server{settings: tSettings}
	tip := func() uint32 { return 1000 }

	tests := []struct {
		name        string
		data        meta.Data
		blockHeight uint32
		want        storedCheck
	}{
		{"validated at the block's height", meta.Data{UnminedSince: 900}, 900, storedTake},
		{"validated below the block, same rules", meta.Data{UnminedSince: 857}, 900, storedTake},
		{"mined below the block, same rules", meta.Data{BlockHeights: []uint32{870}}, 900, storedTake},
		{"validated below Genesis", meta.Data{BlockHeights: []uint32{99}}, 101, storedFull},
		{"mined below Chronicle, block above", meta.Data{BlockHeights: []uint32{150}}, 900, storedFull},
		{"validated above the block, same rules", meta.Data{UnminedSince: 950}, 900, storedMaturity},
		{"validated above the block, locked to a height", meta.Data{UnminedSince: 950, LockTime: 880}, 900, storedAtHeight},
		{"validated above an activation, block below", meta.Data{BlockHeights: []uint32{200}}, 199, storedFull},
		{"backdated by a reorg", meta.Data{UnminedSince: 856}, 900, storedFull},
		{"no height at all", meta.Data{}, 900, storedFull},
		{"locked to a height", meta.Data{UnminedSince: 900, LockTime: 899}, 900, storedTake},
		{"locked to a time", meta.Data{UnminedSince: 900, LockTime: 500_000_000}, 900, storedAtHeight},
		{"conflicting", meta.Data{UnminedSince: 900, Conflicting: true}, 900, storedAtHeight},
		{"conflicting, under other rules", meta.Data{BlockHeights: []uint32{99}, Conflicting: true}, 101, storedFull},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			era := txrules.EraOf(tSettings.ChainCfgParams, tt.blockHeight)
			require.Equal(t, tt.want, server.storedCheckFor(&tt.data, era, tip))
		})
	}

	// A tip of 0, before the UTXO store knows its height, cannot tell a backdated
	// unmined_since from a real one.
	t.Run("unknown tip", func(t *testing.T) {
		era := txrules.EraOf(tSettings.ChainCfgParams, 900)
		require.Equal(t, storedFull, server.storedCheckFor(&meta.Data{UnminedSince: 900}, era, func() uint32 { return 0 }))
	})
}

// TestCheckBlockSubtreesChecksAStoredTxOnce pins that CheckBlockSubtrees reads and checks a
// stored tx's verdict once. Its level pass has checked every stored tx at the block's height by
// the time ValidateSubtreeInternal runs on the same subtrees, so a second check would only read
// the whole block's records again.
func TestCheckBlockSubtreesChecksAStoredTxOnce(t *testing.T) {
	f := newConflictingFixture(t)

	// unmined_since moved back by a reorg: the tx is checked again in full, which counts
	_, err := f.store.RawDB().ExecContext(t.Context(), "UPDATE transactions SET unmined_since = 1 WHERE hash = $1", f.winner.TxIDChainHash()[:])
	require.NoError(t, err)

	before := testutil.ToFloat64(prometheusSubtreeValidationStoredVerdictRechecks)

	require.NoError(t, blockEntryPoints()["CheckBlockSubtrees"](t, f, f.winner))
	require.Equal(t, before+1, testutil.ToFloat64(prometheusSubtreeValidationStoredVerdictRechecks),
		"checked again in the level pass, and not again in the pass over the same subtrees")
}

// TestCheckBlockSubtreesChecksADeferredBatchAgain pins the exception: a subtree whose batch deferred a
// tx for a missing parent has its stored txs checked again in the pass over it, since another writer
// may store the deferred tx in between.
func TestCheckBlockSubtreesChecksADeferredBatchAgain(t *testing.T) {
	f := newConflictingFixture(t)
	f.settings.SubtreeValidation.TxBatchSize = 1 // one subtree per batch
	f.settings.AdaptiveFetch.BootstrapMode = "pessimistic"

	server, subtreeStore := f.newServer(t)
	server.adaptiveFetch.Arm()

	// unmined_since moved back by a reorg: the tx is checked again in full, which counts
	_, err := f.store.RawDB().ExecContext(t.Context(), "UPDATE transactions SET unmined_since = 1 WHERE hash = $1", f.winner.TxIDChainHash()[:])
	require.NoError(t, err)

	// the child is in the first subtree and its parent in the second, so the first batch defers it
	parent := opTrueSpend(t, f, []byte{bscript.Op1}, 0, 0xffffffff)
	child := bt.NewTx()
	input := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{bscript.Op1})}
	require.NoError(t, input.PreviousTxIDAdd(parent.TxIDChainHash()))
	child.Inputs = append(child.Inputs, input)
	child.AddOutput(&bt.Output{Satoshis: 80_000, LockingScript: bscript.NewFromBytes([]byte{bscript.OpTRUE})})

	localSubtree := func(txs ...*bt.Tx) *chainhash.Hash {
		subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(len(txs))
		require.NoError(t, err)

		var data []byte

		for _, tx := range txs {
			require.NoError(t, subtree.AddNode(*tx.TxIDChainHash(), 0, 0))
			data = append(data, tx.ExtendedBytes()...)
		}

		subtreeBytes, err := subtree.Serialize()
		require.NoError(t, err)

		root := *subtree.RootHash()
		require.NoError(t, subtreeStore.Set(t.Context(), root[:], fileformat.FileTypeSubtreeToCheck, subtreeBytes))
		require.NoError(t, subtreeStore.Set(t.Context(), root[:], fileformat.FileTypeSubtreeData, data))

		return &root
	}

	header := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  f.settings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           model.NBit{},
	}

	block, err := model.NewBlock(header, &bt.Tx{Version: 1}, []*chainhash.Hash{localSubtree(f.winner, child), localSubtree(parent)}, 3, 1000, 101, 0)
	require.NoError(t, err)

	blockBytes, err := block.Bytes()
	require.NoError(t, err)

	before := testutil.ToFloat64(prometheusSubtreeValidationStoredVerdictRechecks)

	resp, err := server.CheckBlockSubtrees(t.Context(), &subtreevalidation_api.CheckBlockSubtreesRequest{Block: blockBytes, BaseUrl: "legacy"})
	require.NoError(t, err)
	require.True(t, resp.Blessed)
	require.Equal(t, before+2, testutil.ToFloat64(prometheusSubtreeValidationStoredVerdictRechecks),
		"checked in the level pass, and again in the pass over the subtree whose batch deferred the child")
}

// TestBlockPathReportsDeferredTxs pins that the level and batched passes report a tx they
// deferred for a missing parent. CheckBlockSubtrees counts on a subtree's stored txs all having
// been checked in that pass only when nothing in its batch was deferred: a deferred tx another
// writer stores before the pass over its subtree would otherwise be taken unchecked.
func TestBlockPathReportsDeferredTxs(t *testing.T) {
	t.Run("level path", func(t *testing.T) {
		f := newConflictingFixture(t)

		var deferred int

		err := f.server.processTransactionsInLevels(t.Context(), []*bt.Tx{f.child.Clone(), f.other.Clone()}, chainhash.Hash{}, chainhash.Hash{}, 101, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, false, false, &deferred)
		require.NoError(t, err, "a missing parent is deferred, not an error")
		require.Equal(t, 1, deferred, "the child of the unstored loser")

		deferred = 0
		err = f.server.processTransactionsInLevels(t.Context(), []*bt.Tx{f.other.Clone()}, chainhash.Hash{}, chainhash.Hash{}, 101, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, false, false, &deferred)
		require.NoError(t, err)
		require.Zero(t, deferred)
	})

	t.Run("batched path", func(t *testing.T) {
		f := newConflictingFixture(t)

		checker, ok := f.recorder.Interface.(validator.BlockBatchChecker)
		require.True(t, ok)

		var deferred int

		err := f.server.processTransactionsBatched(t.Context(), checker, []*bt.Tx{f.child.Clone(), f.other.Clone()}, chainhash.Hash{}, 101, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, false, &deferred)
		require.NoError(t, err)
		require.Equal(t, 1, deferred)
	})
}

// readCountingStore is the fixture's store, counting the single-record reads and the batched
// reads made through it.
type readCountingStore struct {
	utxostore.Store
	gets, batches atomic.Int64
}

func (s *readCountingStore) Get(ctx context.Context, hash *chainhash.Hash, readFields ...fields.FieldName) (*meta.Data, error) {
	s.gets.Add(1)

	return s.Store.Get(ctx, hash, readFields...)
}

func (s *readCountingStore) BatchDecorate(ctx context.Context, items []*utxostore.UnresolvedMetaData, readFields ...fields.FieldName) error {
	s.batches.Add(1)

	return s.Store.BatchDecorate(ctx, items, readFields...)
}

// TestStoredTxsAtHeightReadInBatches pins that the stored txs a block checks at its height, a
// tx locked to a time and one checked again in full, are read in batches: their bodies in one
// read and their parents in another, however many there are. One read per tx and per parent
// scaled with the block.
func TestStoredTxsAtHeightReadInBatches(t *testing.T) {
	reads := func(t *testing.T, n int) (gets, batches int64) {
		f := newConflictingFixture(t)
		opTrue := bscript.NewFromBytes([]byte{bscript.OpTRUE})

		txHashes := make([]chainhash.Hash, 0, 2*n)

		for i := range 2 * n {
			parent := transactions.Create(t,
				transactions.WithCoinbaseData(50, fmt.Sprintf("/batched stored check parent %d/", i)),
				transactions.WithOutput(100_000, opTrue),
			)
			_, err := f.store.Create(t.Context(), parent, 50, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 50, BlockHeight: 50, SubtreeIdx: 0}))
			require.NoError(t, err)

			tx := bt.NewTx()
			input := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{bscript.Op1})}

			// half are locked to a time long past, the other half moved back by a reorg
			if i%2 == 0 {
				tx.LockTime = 500_000_001
				input.SequenceNumber = 0
			}

			require.NoError(t, input.PreviousTxIDAdd(parent.TxIDChainHash()))
			tx.Inputs = append(tx.Inputs, input)
			tx.AddOutput(&bt.Output{Satoshis: 90_000, LockingScript: opTrue})

			storedAt(t, f, tx, 101)

			if i%2 == 1 {
				_, err = f.store.RawDB().ExecContext(t.Context(), "UPDATE transactions SET unmined_since = 1 WHERE hash = $1", tx.TxIDChainHash()[:])
				require.NoError(t, err)
			}

			txHashes = append(txHashes, *tx.TxIDChainHash())
		}

		txMetaSlice := make([]metaSliceItem, len(txHashes))
		for i := range txMetaSlice {
			txMetaSlice[i].isSet = true
		}

		counting := &readCountingStore{Store: f.store}
		server := &Server{logger: ulogger.TestLogger{}, settings: f.settings, utxoStore: counting}

		opts := validator.ProcessOptions(validator.WithSkipPolicyChecks(true), validator.WithCandidateParentMedianTime(uint32(time.Now().Unix()))) //nolint:gosec

		cleared, err := server.checkStoredTxsAtHeight(t.Context(), txHashes, txMetaSlice, nil, 101, map[uint32]bool{}, false, opts)
		require.NoError(t, err)
		require.Zero(t, cleared)

		return counting.gets.Load(), counting.batches.Load()
	}

	// with a batch size of 1 every tx is its own chunk: the verdict on a later one still decides
	t.Run("checks over several chunks", func(t *testing.T) {
		f := newConflictingFixture(t)
		f.settings.BlockValidation.ProcessTxMetaUsingStoreBatchSize = 1

		invalid := storedBelowGenesis(t, f)

		_, err := f.store.RawDB().ExecContext(t.Context(), "UPDATE transactions SET unmined_since = 1 WHERE hash = $1", f.winner.TxIDChainHash()[:])
		require.NoError(t, err)

		txHashes := []chainhash.Hash{*f.winner.TxIDChainHash(), *invalid.TxIDChainHash()}
		txMetaSlice := []metaSliceItem{{isSet: true}, {isSet: true}}

		opts := validator.ProcessOptions(validator.WithSkipPolicyChecks(true), validator.WithCandidateParentMedianTime(uint32(time.Now().Unix()))) //nolint:gosec

		_, err = f.server.checkStoredTxsAtHeight(t.Context(), txHashes, txMetaSlice, nil, 101, map[uint32]bool{}, false, opts)
		require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
	})

	gets, batches := reads(t, 1)
	require.Zero(t, gets, "no tx or parent is read on its own")

	getsMany, batchesMany := reads(t, 5)
	require.Zero(t, getsMany)
	require.Equal(t, batches, batchesMany, "the batched reads do not grow with the number of txs")
}

// TestBlockPathValidatesACachedTxWhoseRecordIsGone pins that a tx the txmeta cache holds but
// the UTXO store no longer does is validated as a new tx, as on a node without the cache
// entry, at every block entry point. Failing on the missing record instead would retry the
// block for as long as the cache entry lives, and not counting the cleared entry as missing
// would take the tx as validated though nothing validated or created it.
func TestBlockPathValidatesACachedTxWhoseRecordIsGone(t *testing.T) {
	for name, check := range blockEntryPoints() {
		// seeds the cache from the store itself, which has no record left to read
		if name == "checkSubtreeFromBlock cached record" {
			continue
		}

		t.Run(name, func(t *testing.T) {
			f := newConflictingFixture(t)

			// every other tx of the block is stored too, so only the cleared entry can make
			// the block count a tx as still to validate
			_, err := f.recorder.Interface.ValidateWithOptions(t.Context(), f.other.Clone(), 101,
				validator.ProcessOptions(validator.WithSkipPolicyChecks(true), validator.WithAddTXToBlockAssembly(false)))
			require.NoError(t, err)

			stored := &meta.Data{}
			require.NoError(t, f.store.GetMeta(t.Context(), f.winner.TxIDChainHash(), stored))
			f.cacheRecords = map[chainhash.Hash]*meta.Data{*f.winner.TxIDChainHash(): stored}
			require.NoError(t, f.store.Delete(t.Context(), f.winner.TxIDChainHash()))

			require.NoError(t, check(t, f, f.winner))
			// the catch-up path writes through the store, not the validator: the record being
			// back is what shows the tx was validated and created
			require.NoError(t, f.store.GetMeta(t.Context(), f.winner.TxIDChainHash(), &meta.Data{}), "validated as a new tx and created")
		})
	}
}

// TestCachedSubtreeFullRecheckFailsWithoutAVerdictOnAPrunedParent pins that a block
// referencing a subtree this node already validated does not take a stored verdict it must
// check again when it cannot: the cached path has no tx body to validate from, so it fails
// without a verdict, as a retry, never as an invalid block.
func TestCachedSubtreeFullRecheckFailsWithoutAVerdictOnAPrunedParent(t *testing.T) {
	f := newConflictingFixture(t)
	tx := storedBelowGenesis(t, f)

	require.NoError(t, f.store.Delete(t.Context(), tx.Inputs[0].PreviousTxIDChainHash()))

	err := viaCachedSubtree(t, f, tx)
	require.Error(t, err)
	require.False(t, errors.Is(err, errors.ErrTxInvalid), "no verdict on the peer: %v", err)
}

// TestCachedVerdictsNeedReading pins when the cached-subtree path reads every tx's record
// instead of taking the subtree's stored verdicts: within a retention window of the block's
// rules taking effect or ending, when the rules change between the block and the tip's next
// block, and always when the UTXO store keeps everything (retention 0). Regtest: Genesis at
// 100, Chronicle at 200, CSV at 576, BIP66 at 1251.
func TestCachedVerdictsNeedReading(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.GlobalBlockHeightRetention = 50
	tSettings.UtxoStore.BlockHeightRetentionAdjustment = 0
	require.Equal(t, uint32(50), tSettings.GetUtxoStoreBlockHeightRetention())

	tests := []struct {
		name             string
		blockHeight, tip uint32
		want             bool
	}{
		{"just above Genesis", 101, 100, true},
		{"last block of the window after Genesis", 149, 148, true},
		{"just below Chronicle, within a window of it", 160, 159, true},
		{"side block just below CSV, tip above", 500, 600, true},
		{"between activations, past both windows", 700, 699, false},
		{"competing block at the tip's height, past both windows", 900, 900, false},
		{"far past every activation", 5000, 4999, false},
	}

	f := newConflictingFixture(t)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, f.store.SetBlockHeight(tt.tip))

			server := &Server{settings: tSettings, utxoStore: f.store}
			require.Equal(t, tt.want, server.cachedVerdictsNeedReading(tt.blockHeight))
		})
	}
}

// TestCachedVerdictsNeedReading_NoRetention pins that a store keeping every record (retention
// 0) has no window: old verdicts never age out, so the cached path always reads.
func TestCachedVerdictsNeedReading_NoRetention(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.GlobalBlockHeightRetention = 0
	tSettings.UtxoStore.BlockHeightRetentionAdjustment = 0

	f := newConflictingFixture(t)
	require.NoError(t, f.store.SetBlockHeight(4999))

	server := &Server{settings: tSettings, utxoStore: f.store}
	require.True(t, server.cachedVerdictsNeedReading(5000))
}

// TestBlockPathRejectsAStoredTxAlreadyMinedOnItsChain pins that a block including a stored tx
// already mined on the candidate's own chain is rejected before the tx is checked again: a
// check whose parent was pruned would otherwise give no verdict, and the block would be
// retried instead of rejected. It is the check blessMissingTransaction runs on a tx it
// validates.
func TestBlockPathRejectsAStoredTxAlreadyMinedOnItsChain(t *testing.T) {
	const minedBlockID = 77

	minedAndPruned := func(t *testing.T) *conflictingFixture {
		f := newConflictingFixture(t)

		_, err := f.store.SetMinedMulti(t.Context(), []*chainhash.Hash{f.winner.TxIDChainHash()},
			utxostore.MinedBlockInfo{BlockID: minedBlockID, BlockHeight: 101, SubtreeIdx: 0, OnLongestChain: true})
		require.NoError(t, err)
		require.NoError(t, f.store.Delete(t.Context(), f.parent.TxIDChainHash()))

		return f
	}

	onChain := map[uint32]bool{minedBlockID: true}

	t.Run("level path", func(t *testing.T) {
		f := minedAndPruned(t)

		err := f.server.processTransactionsInLevels(t.Context(), []*bt.Tx{f.winner.Clone()}, chainhash.Hash{}, chainhash.Hash{}, 102, 0, 0, candidateForkMTPs{}, onChain, false, false, nil)
		require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
		require.ErrorContains(t, err, "already mined on our chain")
	})

	t.Run("subtree from a block", func(t *testing.T) {
		f := minedAndPruned(t)
		server, _ := f.newServer(t)

		subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(1)
		require.NoError(t, err)
		require.NoError(t, subtree.AddNode(*f.winner.TxIDChainHash(), 0, 0))

		_, err = server.ValidateSubtreeInternal(t.Context(), ValidateSubtree{
			SubtreeHash: *subtree.RootHash(),
			BaseURL:     "http://peer.invalid",
			TxHashes:    []chainhash.Hash{*f.winner.TxIDChainHash()},
			FromBlock:   true,
		}, 102, onChain)
		require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
		require.ErrorContains(t, err, "already mined on our chain")
	})

	// A BIP30 duplicate coinbase (mainnet 91842 and 91880) has the txid of an earlier block's
	// coinbase, whose record is mined on the chain. The coinbase slot, the first tx of the
	// block's first subtree, is never checked: neither pass validates or writes what it holds,
	// and the block's coinbase is the one in its header message. A coinbase anywhere else is not
	// the block's, and an earlier block's coinbase there is already mined.
	coinbasePaths := map[string]func(t *testing.T, f *conflictingFixture, txs []*bt.Tx, coinbaseSlot bool) error{
		"level path": func(t *testing.T, f *conflictingFixture, txs []*bt.Tx, coinbaseSlot bool) error {
			return f.server.processTransactionsInLevels(t.Context(), txs, chainhash.Hash{}, chainhash.Hash{}, 102, 0, 0, candidateForkMTPs{}, map[uint32]bool{1: true}, false, coinbaseSlot, nil)
		},
		"batched path": func(t *testing.T, f *conflictingFixture, txs []*bt.Tx, coinbaseSlot bool) error {
			checker, ok := f.recorder.Interface.(validator.BlockBatchChecker)
			require.True(t, ok)

			return f.server.processTransactionsBatched(t.Context(), checker, txs, chainhash.Hash{}, 102, 0, 0, candidateForkMTPs{}, map[uint32]bool{1: true}, coinbaseSlot, nil)
		},
	}

	for name, run := range coinbasePaths {
		t.Run(name+": a mined coinbase in the coinbase slot is not a duplicate", func(t *testing.T) {
			f := newConflictingFixture(t)
			require.True(t, f.parent.IsCoinbase())

			require.NoError(t, run(t, f, []*bt.Tx{f.parent.Clone(), f.winner.Clone()}, true))
		})

		t.Run(name+": a mined coinbase elsewhere in a subtree is already mined", func(t *testing.T) {
			f := newConflictingFixture(t)

			err := run(t, f, []*bt.Tx{f.winner.Clone(), f.parent.Clone()}, true)
			require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
			require.ErrorContains(t, err, "already mined on our chain")
		})

		// index 0 of a batch that does not start with the block's first subtree
		t.Run(name+": a mined coinbase first in a later subtree is already mined", func(t *testing.T) {
			f := newConflictingFixture(t)

			err := run(t, f, []*bt.Tx{f.parent.Clone(), f.winner.Clone()}, false)
			require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
			require.ErrorContains(t, err, "already mined on our chain")
		})
	}

	t.Run("mined on another chain is not a duplicate", func(t *testing.T) {
		f := newConflictingFixture(t)

		_, err := f.store.SetMinedMulti(t.Context(), []*chainhash.Hash{f.winner.TxIDChainHash()},
			utxostore.MinedBlockInfo{BlockID: minedBlockID, BlockHeight: 101, SubtreeIdx: 0, OnLongestChain: false})
		require.NoError(t, err)

		err = f.server.processTransactionsInLevels(t.Context(), []*bt.Tx{f.winner.Clone()}, chainhash.Hash{}, chainhash.Hash{}, 102, 0, 0, candidateForkMTPs{}, map[uint32]bool{1: true}, false, false, nil)
		require.NoError(t, err)
	})
}

// emptyRecordStore is the fixture's store, except that the records of the txs in emptied come
// back without the fields in dropped: a store path that keeps no inpoints for a record.
type emptyRecordStore struct {
	utxostore.Store
	emptied map[chainhash.Hash]bool
	dropped map[fields.FieldName]bool
}

func (s *emptyRecordStore) BatchDecorate(ctx context.Context, items []*utxostore.UnresolvedMetaData, readFields ...fields.FieldName) error {
	if err := s.Store.BatchDecorate(ctx, items, readFields...); err != nil {
		return err
	}

	for _, item := range items {
		if item.Data == nil || !s.emptied[item.Hash] {
			continue
		}

		if s.dropped[fields.TxInpoints] {
			item.Data.TxInpoints = subtreepkg.TxInpoints{}
		}

		if s.dropped[fields.Tx] {
			item.Data.Tx = nil
		}
	}

	return nil
}

// TestCheckCoinbaseMaturity pins the maturity check a verdict reached under the same rules
// above the block, without a lock time, gets, against a real store: a coinbase spend immature at
// the block is TX_INVALID, a record that lists no parents is read from its body, and a record
// missing for one candidate does not hide another candidate's immature spend. The fixture's
// parent is a coinbase mined at 1; the test maturity is 1, so it is immature at block 1.
func TestCheckCoinbaseMaturity(t *testing.T) {
	f := newConflictingFixture(t)
	require.EqualValues(t, 1, f.settings.ChainCfgParams.CoinbaseMaturity)

	spending := func(parent chainhash.Hash) *bt.Tx {
		tx := bt.NewTx()
		input := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{bscript.Op1})}
		require.NoError(t, input.PreviousTxIDAdd(&parent))
		tx.Inputs = append(tx.Inputs, input)
		tx.AddOutput(&bt.Output{Satoshis: 1, LockingScript: bscript.NewFromBytes([]byte{bscript.OpTRUE})})

		return tx
	}

	// the fixture's winner is stored and spends the coinbase; a spend of the winner spends a
	// plain tx, and a spend of a hash the store never held spends a pruned parent
	immatureSpend := f.winner
	plainSpend := spending(*f.winner.TxIDChainHash())
	prunedSpend := spending(chainhash.HashH([]byte("pruned parent")))

	candidate := func(tx *bt.Tx) maturityCandidate { return maturityCandidate{hash: *tx.TxIDChainHash(), tx: tx} }

	t.Run("immature at the block, mature above it", func(t *testing.T) {
		candidates := []maturityCandidate{candidate(immatureSpend)}

		err := f.server.checkCoinbaseMaturity(t.Context(), candidates, 1)
		require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
		require.True(t, errors.Is(err, errors.ErrTxCoinbaseImmature), "%v", err)

		require.NoError(t, f.server.checkCoinbaseMaturity(t.Context(), candidates, 2))
	})

	t.Run("a candidate without a body is read from its record", func(t *testing.T) {
		candidates := []maturityCandidate{{hash: *immatureSpend.TxIDChainHash()}}

		err := f.server.checkCoinbaseMaturity(t.Context(), candidates, 1)
		require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)

		require.NoError(t, f.server.checkCoinbaseMaturity(t.Context(), candidates, 2))
	})

	t.Run("a record without inpoints is read from its body", func(t *testing.T) {
		server := &Server{logger: ulogger.TestLogger{}, settings: f.settings, utxoStore: &emptyRecordStore{
			Store:   f.store,
			emptied: map[chainhash.Hash]bool{*immatureSpend.TxIDChainHash(): true},
			dropped: map[fields.FieldName]bool{fields.TxInpoints: true},
		}}

		err := server.checkCoinbaseMaturity(t.Context(), []maturityCandidate{{hash: *immatureSpend.TxIDChainHash()}}, 1)
		require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
	})

	t.Run("a record with neither inpoints nor a body is no verdict", func(t *testing.T) {
		server := &Server{logger: ulogger.TestLogger{}, settings: f.settings, utxoStore: &emptyRecordStore{
			Store:   f.store,
			emptied: map[chainhash.Hash]bool{*immatureSpend.TxIDChainHash(): true},
			dropped: map[fields.FieldName]bool{fields.TxInpoints: true, fields.Tx: true},
		}}

		err := server.checkCoinbaseMaturity(t.Context(), []maturityCandidate{{hash: *immatureSpend.TxIDChainHash()}}, 1)
		require.Error(t, err)
		require.False(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
	})

	t.Run("a missing parent of one candidate does not hide another's immature spend", func(t *testing.T) {
		candidates := []maturityCandidate{candidate(prunedSpend), candidate(plainSpend), candidate(immatureSpend)}

		err := f.server.checkCoinbaseMaturity(t.Context(), candidates, 1)
		require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
	})

	t.Run("a missing parent alone is no verdict", func(t *testing.T) {
		candidates := []maturityCandidate{candidate(prunedSpend), candidate(plainSpend)}

		err := f.server.checkCoinbaseMaturity(t.Context(), candidates, 1)
		require.True(t, errors.Is(err, errors.ErrTxNotFound), "%v", err)
		require.False(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
	})
}
