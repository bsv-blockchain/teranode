package utxoset

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// spendOutput builds a transaction that spends one output of parent and adds n outputs of its
// own, so that varying n gives distinct transactions.
func spendOutput(t *testing.T, parent *bt.Tx, vout uint32, nOut int) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          vout,
		LockingScript: parent.Outputs[vout].LockingScript,
		Satoshis:      parent.Outputs[vout].Satoshis,
	}))

	for i := 0; i < nOut; i++ {
		tx.AddOutput(&bt.Output{
			Satoshis:      uint64(1_000 + i),
			LockingScript: parent.Outputs[vout].LockingScript,
		})
	}

	return tx
}

// TestSetConflictingStopsTheUTXOsBeingSpent is the whole point of the flag.
//
// It has to reach BOTH rows. The identity row is what a metadata read shows; the UTXO row is
// what the spend path reads, and the spend path never looks at the identity row. Setting only
// one leaves a transaction reporting itself conflicting while its UTXOs stay spendable.
func TestSetConflictingStopsTheUTXOsBeingSpent(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	ph := parent.TxIDChainHash()

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*ph}, true)
	require.NoError(t, err)

	meta, err := s.Get(ctx, ph)
	require.NoError(t, err)
	require.True(t, meta.Conflicting, "the identity row must report it")

	child := spendOutput(t, parent, 0, 1)

	spends, err := spendOnly(ctx, s, child, 200)
	require.Error(t, err, "a rejected spend is now a returned error, and rolled back")
	require.True(t, errors.Is(spends[0].Err, errors.ErrTxConflicting),
		"the UTXO row must refuse the spend, got %v", spends[0].Err)
}

// TestClearingConflictingRestoresSpendability. Conflict resolution promotes a winner by
// clearing the flag and then spending through it, so a one-way flag would strand the winner.
func TestClearingConflictingRestoresSpendability(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	ph := parent.TxIDChainHash()

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*ph}, true)
	require.NoError(t, err)

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*ph}, false)
	require.NoError(t, err)

	meta, err := s.Get(ctx, ph)
	require.NoError(t, err)
	require.False(t, meta.Conflicting, "the flag must clear on the identity row")

	child := spendOutput(t, parent, 0, 1)

	spends, err := spendOnly(ctx, s, child, 200)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err, "and on the UTXO row, or the winner can never be spent")
}

// TestSetConflictingNotesTheContestOnItsParents.
//
// A transaction that loses a double-spend race is kept rather than discarded, because
// resolving the race later has to find it. Finding it means asking the PARENT whose UTXO was
// contested, so the parent carries the list. Without it there is no route from a contested
// UTXO to the transactions competing for it.
func TestSetConflictingNotesTheContestOnItsParents(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	child := spendOutput(t, parent, 0, 1)
	_, err = s.Create(ctx, child, 101)
	require.NoError(t, err)

	ch := child.TxIDChainHash()

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*ch}, true)
	require.NoError(t, err)

	pmeta, err := s.Get(ctx, parent.TxIDChainHash(), fields.ConflictingChildren)
	require.NoError(t, err)
	require.Len(t, pmeta.ConflictingChildren, 1)
	require.Equal(t, ch.String(), pmeta.ConflictingChildren[0].String(),
		"the parent must name the transaction contesting its UTXO")

	// Offering the same transaction again must not grow the list.
	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*ch}, true)
	require.NoError(t, err)

	pmeta, err = s.Get(ctx, parent.TxIDChainHash(), fields.ConflictingChildren)
	require.NoError(t, err)
	require.Len(t, pmeta.ConflictingChildren, 1, "a repeat must not be noted twice")
}

// TestSetConflictingReturnsOnlySpendsItsOwnUnspendCanRestore is the correction the review
// caught, and it is the one that decides whether conflict resolution can run at all.
//
// The first return value feeds straight into this store's Unspend, which fails unless EVERY
// record it is given comes back. So a record for an input that was never actually spent, or
// whose undo record has aged out, is not a harmless extra: it makes the whole restore fail.
// Only inputs with a live undo record naming this transaction may be reported.
func TestSetConflictingReturnsOnlySpendsItsOwnUnspendCanRestore(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	child := spendOutput(t, parent, 0, 1)
	_, err = s.Create(ctx, child, 101)
	require.NoError(t, err)

	// Only now is the UTXO actually taken, so only now is there anything to restore.
	spends, err := spendOnly(ctx, s, child, 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	affected, _, err := s.SetConflicting(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true)
	require.NoError(t, err)
	require.Len(t, affected, 1, "exactly the one input it actually spent")

	require.NotNil(t, affected[0].SpendingData, "Unspend refuses a record with no spender")
	require.Equal(t, child.TxIDChainHash().String(), affected[0].SpendingData.TxID.String())

	// The real proof: hand it straight back to Unspend, which is what conflict resolution
	// does with it.
	require.NoError(t, s.Unspend(ctx, affected, false),
		"every record returned must be one this store can restore")
}

// TestSetConflictingStillNamesAParentWhoseUTXOWasNeverTaken. The same rule from the other
// side, and it used to say the opposite: a transaction whose inputs were never taken reported
// NO spends at all, on the argument that a record which is not a spend makes the restore fail.
//
// It does not. Unspend counts an already-live UTXO as work someone else has done and returns
// success, so the record costs a probe and nothing else. Omitting it is what actually breaks,
// because the shared conflict-resolution driver takes the parents named here as the set to
// unlock when it finishes: a parent locked by a crashed run, whose UTXO was restored before the
// crash, would be left locked forever with nothing to say so. That is the state
// ConflictWALCrashRecovery's forward_after_step2_unspend_lock case reconstructs.
func TestSetConflictingStillNamesAParentWhoseUTXOWasNeverTaken(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	child := spendOutput(t, parent, 0, 1)
	_, err = s.Create(ctx, child, 101)
	require.NoError(t, err)

	affected, _, err := s.SetConflicting(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true)
	require.NoError(t, err)
	require.Len(t, affected, 1, "the parent whose UTXO is still live must be named")
	require.Equal(t, parent.TxIDChainHash().String(), affected[0].TxID.String())
	require.Equal(t, uint32(0), affected[0].Vout)
	require.Nil(t, affected[0].UTXOHash,
		"no journal row means no captured amount or script, so no UTXO identity is invented")

	// The proof that the extra record is harmless: it goes straight back to Unspend, which is
	// what conflict resolution does with it.
	require.NoError(t, s.Unspend(ctx, affected, false),
		"an already-live UTXO is a no-op success, not a missing-UTXO failure")
}

// TestSetConflictingReportsNothingBeyondJournalRetention is the half of the old rule that
// stands. An input with no journal row AND no live UTXO cannot be restored by this store: the
// undo payload has aged out, or a different transaction re-spent the UTXO since. Reporting it
// would make Unspend fail the whole restore rather than complete it, so it is omitted.
func TestSetConflictingReportsNothingBeyondJournalRetention(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	child := spendOutput(t, parent, 0, 1)
	_, err = s.Create(ctx, child, 101)
	require.NoError(t, err)

	spends, err := spendOnly(ctx, s, child, 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	// The UTXO is gone, destroyed by the spend, and now the undo record goes too.
	_, err = s.pool.Exec(ctx, `DELETE FROM spend_journal`)
	require.NoError(t, err)

	affected, _, err := s.SetConflicting(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true)
	require.NoError(t, err)
	require.Empty(t, affected, "a UTXO this store cannot restore must not be offered as one")
}

// TestSetConflictingCascadesDownTheChain exercises the second return value, which drives the
// walk that marks a loser's descendants.
//
// The UTXO row is destroyed the moment it is spent, so the undo journal is the only place this
// store can answer "who took this UTXO". This is the test that fails if the key range bound or
// the full-id recheck is wrong.
func TestSetConflictingCascadesDownTheChain(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	root := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, root, 100)
	require.NoError(t, err)

	child := spendOutput(t, root, 0, 1)
	_, err = s.Create(ctx, child, 101)
	require.NoError(t, err)

	spends, err := spendOnly(ctx, s, child, 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	grandchild := spendOutput(t, child, 0, 1)
	_, err = s.Create(ctx, grandchild, 102)
	require.NoError(t, err)

	spends, err = spendOnly(ctx, s, grandchild, 102)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	// One level at a time: marking the root must name the child as the next level.
	_, next, err := s.SetConflicting(ctx, []chainhash.Hash{*root.TxIDChainHash()}, true)
	require.NoError(t, err)
	require.Len(t, next, 1)
	require.Equal(t, child.TxIDChainHash().String(), next[0].String())

	// And the whole walk, through the shared recursive helper every store is held to.
	_, marked, err := utxo.MarkConflictingRecursively(ctx, s, []chainhash.Hash{*root.TxIDChainHash()})
	require.NoError(t, err)

	got := make(map[string]bool, len(marked))
	for _, h := range marked {
		got[h.String()] = true
	}

	require.True(t, got[root.TxIDChainHash().String()], "the root")
	require.True(t, got[child.TxIDChainHash().String()], "its child")
	require.True(t, got[grandchild.TxIDChainHash().String()], "and its grandchild")
}

// TestSetConflictingReportsATransactionItDoesNotHold, matching both reference stores: an
// absent hash is an error, not a silent skip.
func TestSetConflictingReportsATransactionItDoesNotHold(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	known := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, known, 100)
	require.NoError(t, err)

	missing := mkTx(t, 1, 9_999)

	_, _, err = s.SetConflicting(ctx,
		[]chainhash.Hash{*known.TxIDChainHash(), *missing.TxIDChainHash()}, true)

	require.Error(t, err, "a hash the store does not hold must fail loudly")
	require.Contains(t, err.Error(), missing.TxIDChainHash().String())
}

// TestSetConflictingOnAnEmptyListIsANoOp, which is how the cascade terminates.
func TestSetConflictingOnAnEmptyListIsANoOp(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	affected, next, err := s.SetConflicting(ctx, nil, true)
	require.NoError(t, err)
	require.Empty(t, affected)
	require.Empty(t, next)
}

// TestNotingTheSameContestTwiceRecordsItOnce.
//
// This replaces a defect test for the packed column the bookkeeping used to live in. That
// column was a concatenation of 32-byte ids, so membership had to be tested on a 32-byte
// boundary: a plain substring search matches bytes STRADDLING two neighbouring entries, reads
// that as already-present, and silently skips a real append. One row per child cannot be
// matched straddling its neighbours, so that whole class of defect is gone rather than
// defended against.
//
// What is left to pin is the dedupe, which now has two halves. Inside one partition the unique
// index and ON CONFLICT DO NOTHING make a repeat write nothing; across partitions the same pair
// is two legal rows, because a unique index on a partitioned table must include the partition
// key, so the READER has to say DISTINCT. Both are exercised: the store's height is moved past
// a partition boundary between the two notes.
func TestNotingTheSameContestTwiceRecordsItOnce(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(100))

	parent := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	loser := spendOutput(t, parent, 0, 1)
	_, err = s.Create(ctx, loser, 100, utxo.WithConflicting(true))
	require.NoError(t, err)

	// Same partition: the insert's ON CONFLICT is what absorbs this.
	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*loser.TxIDChainHash()}, true)
	require.NoError(t, err)

	// A different partition: two rows now exist, and only the reader's DISTINCT hides them.
	require.NoError(t, s.SetBlockHeight(100+SpendJournalPartitionBlocks))

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*loser.TxIDChainHash()}, true)
	require.NoError(t, err)

	got, err := s.Get(ctx, parent.TxIDChainHash(), fields.ConflictingChildren)
	require.NoError(t, err)
	require.Len(t, got.ConflictingChildren, 1, "a repeat must not be named twice")
	require.Equal(t, loser.TxID(), got.ConflictingChildren[0].String())
}

// TestConflictingChildrenSurviveTheParentLeavingTheIdentityTable.
//
// A contested parent is very often a MINED transaction, and a mined transaction can have no
// identity row: one created through the block path never had one, and one seen before its
// block loses it to the deep stamp. Bookkeeping kept on the identity row therefore has
// nowhere to land, and the note becomes a zero-row update. The route from a contested UTXO to
// the transactions competing for it is the only route conflict resolution has, so losing it
// loses the conflict. The parent here is recorded mined and then has its identity row deleted
// as the stamp would, so the note has only the side table to land in.
func TestConflictingChildrenSurviveTheParentLeavingTheIdentityTable(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(700_101))

	parent := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, parent, 700_099)
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(parent),
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true})
	require.NoError(t, err)

	dropIdentityRow(t, s, ctx, parent)
	require.False(t, identExists(t, s, ctx, parent),
		"the parent must have no identity row, or this test proves nothing")

	loser := spendOneOutput(t, s, ctx, parent, 0, 700_101)

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*loser.TxIDChainHash()}, true)
	require.NoError(t, err)

	got, err := s.Get(ctx, parent.TxIDChainHash(), fields.ConflictingChildren)
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{*loser.TxIDChainHash()}, got.ConflictingChildren,
		"a mined parent must still name the transaction contesting its UTXO")
}

// TestConflictingChildrenSurviveAParentSettledByTheIdlessStamp is the same requirement across
// a mark-on.
//
// A block not yet known to be on the longest chain records containment and leaves the marker
// set; MarkTransactionsOnLongestChain then clears the marker. The contest is keyed on the
// parent's txid in a side table, so nothing about the parent's own rows can pin or lose it.
func TestConflictingChildrenSurviveAParentSettledByTheIdlessStamp(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(700_101))

	parent := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, parent, 700_099)
	require.NoError(t, err)

	// No OnLongestChain: the row stays in the identity table with one triple.
	_, err = s.SetMinedMulti(ctx, hashes(parent),
		utxo.MinedBlockInfo{BlockID: 43, BlockHeight: 700_100})
	require.NoError(t, err)
	require.True(t, identExists(t, s, ctx, parent))

	loser := spendOneOutput(t, s, ctx, parent, 0, 700_101)

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*loser.TxIDChainHash()}, true)
	require.NoError(t, err)

	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx,
		[]chainhash.Hash{*parent.TxIDChainHash()}, true))
	require.Nil(t, markerOf(t, s, ctx, parent), "a contested parent is marked like any other")
	require.Equal(t, 1, minedRows(t, s, ctx, parent))

	got, err := s.Get(ctx, parent.TxIDChainHash(), fields.ConflictingChildren)
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{*loser.TxIDChainHash()}, got.ConflictingChildren)
}

// TestConflictingChildrenAnswerForAParentKnownOnlyFromItsUTXO is the third read step.
//
// A transaction whose tx_mined partition has been dropped is known to this store only through
// one of its own live UTXOs -- which is exactly what a pruned SV Node can say about a parent
// whose block it no longer holds. The contest is keyed on the txid rather than on whichever
// row answered, so it must attach to that answer too. Folding it into the identity read, or
// into the membership read, would have lost it here.
func TestConflictingChildrenAnswerForAParentKnownOnlyFromItsUTXO(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(700_101))

	// The block path, so the parent never has an identity row at all. TWO outputs, because the
	// UTXO the read answers from has to survive the spend below.
	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	dropped := retireWindows(t, s, ctx, 0, map[uint32]uint32{100: 7})
	require.Equal(t, 1, dropped, "the tx_mined partition has to be gone for this test to mean anything")

	loser := spendOneOutput(t, s, ctx, parent, 0, 700_101)

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*loser.TxIDChainHash()}, true)
	require.NoError(t, err)

	// Neither of the first two steps can answer now, so the UTXO is the only source left.
	require.False(t, identExists(t, s, ctx, parent))
	require.Equal(t, 0, minedRows(t, s, ctx, parent))

	got, err := s.Get(ctx, parent.TxIDChainHash(), fields.ConflictingChildren)
	require.NoError(t, err)
	require.Equal(t, []uint32{7}, got.BlockIDs, "the block came off the UTXO row")
	require.Nil(t, got.TxInpoints.ParentTxHashes, "and the UTXO answer is thin, as it is for a pruned parent")
	require.Equal(t, []chainhash.Hash{*loser.TxIDChainHash()}, got.ConflictingChildren)
}

// TestSetConflictingReadsInputsFromAMinedTransaction.
//
// A transaction that lost a double-spend race is very often mined: it arrives in a block on the
// fork being abandoned, and conflict resolution then has to mark it, read what it spent, and
// hand those spends back so they can be undone. Once the deep stamp has deleted its identity
// row, its containment row is the only home of its inpoints, so an inputs read that looks only
// at the identity table reports the transaction as not held at all -- and SetConflicting fails
// rather than resolving the race. The identity row is deleted here as the stamp would delete
// it, so the containment arm is what has to answer.
func TestSetConflictingReadsInputsFromAMinedTransaction(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(700_100))

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 700_000)
	require.NoError(t, err)

	child := spendOneOutput(t, s, ctx, parent, 0, 700_100)

	// Recorded in a block, its inpoints copied onto the containment row, and then its identity
	// row deleted as the stamp would delete it.
	_, err = s.SetMinedMulti(ctx, hashes(child),
		utxo.MinedBlockInfo{BlockID: 44, BlockHeight: 700_100})
	require.NoError(t, err)
	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx,
		[]chainhash.Hash{*child.TxIDChainHash()}, true))
	dropIdentityRow(t, s, ctx, child)
	require.Equal(t, 1, minedRows(t, s, ctx, child))

	affected, _, err := s.SetConflicting(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true)
	require.NoError(t, err, "a mined transaction must be markable")

	require.Len(t, affected, 1, "and its spend must come back so conflict resolution can undo it")
	require.Equal(t, parent.TxIDChainHash().String(), affected[0].TxID.String())
	require.Equal(t, uint32(0), affected[0].Vout)

	got, err := s.Get(ctx, child.TxIDChainHash(), fields.Conflicting)
	require.NoError(t, err)
	require.True(t, got.Conflicting, "and the membership row must report the flag")

	pmeta, err := s.Get(ctx, parent.TxIDChainHash(), fields.ConflictingChildren)
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{*child.TxIDChainHash()}, pmeta.ConflictingChildren,
		"the contest is noted on the parent whichever table the child lives in")
}

// TestSpendsMadeByReachesAMinedTransaction. The undo half of the same gap: reversing a
// conflict resolution asks the demoted transaction what it took, and the demoted transaction
// came from a block.
func TestSpendsMadeByReachesAMinedTransaction(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(700_100))

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 700_000)
	require.NoError(t, err)

	child := spendOneOutput(t, s, ctx, parent, 0, 700_100)

	_, err = s.SetMinedMulti(ctx, hashes(child),
		utxo.MinedBlockInfo{BlockID: 44, BlockHeight: 700_100})
	require.NoError(t, err)
	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx,
		[]chainhash.Hash{*child.TxIDChainHash()}, true))
	dropIdentityRow(t, s, ctx, child)

	made, err := s.SpendsMadeBy(ctx, *child.TxIDChainHash())
	require.NoError(t, err)
	require.Len(t, made, 1)
	require.Equal(t, parent.TxIDChainHash().String(), made[0].TxID.String())
	require.Equal(t, uint32(0), made[0].Vout)
}

// TestSetConflictingRefusesABlockPathMinedRow.
//
// A containment row written by the block path carries NULL inpoints: it records that a
// transaction is in a block, not what the transaction spends. Only a coinbase takes that path
// at the tip, and below the checkpoint nothing conflicts, so such a row can never be a conflict
// participant. Reading it as "spends nothing" would be worse than refusing it -- an empty
// input set makes the cascade report no counter-spender at all, which is the answer that lets
// a double spend through -- so it is a not-found here.
func TestSetConflictingRefusesABlockPathMinedRow(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(700_100))

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_000, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 700_000, OnLongestChain: true}))
	require.NoError(t, err)
	require.False(t, identExists(t, s, ctx, tx))
	require.Equal(t, 1, minedRows(t, s, ctx, tx))

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, true)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrTxNotFound), "got %v", err)
}

// TestUnspendKeepsALosersOutputConflicting is P -> A -> B with A and B losing a double spend.
//
// Marking them conflicting flags their LIVE UTXOs, and A's only output is not live: B spent it,
// so it exists only as B's journal row, which carries the flags A:0 had when B took it. The
// conflict walk then hands that row back for Unspend to restore, and the driver's closing
// SetLocked(false) releases the hold Unspend put on it. If the restore copied the journal's
// flags, A:0 came back with no conflicting bit and the release left it spendable while A is
// still a loser. The restore must take A's conflict state as it stands now.
//
// P is innocent and its output must come back spendable.
func TestUnspendKeepsALosersOutputConflicting(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	p := mkTx(t, 1, 50_000)
	_, err := s.Create(ctx, p, 100)
	require.NoError(t, err)

	a := spendOutput(t, p, 0, 1)
	_, err = s.Create(ctx, a, 101)
	require.NoError(t, err)

	spends, err := spendOnly(ctx, s, a, 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	b := spendOutput(t, a, 0, 1)
	_, err = s.Create(ctx, b, 102)
	require.NoError(t, err)

	spends, err = spendOnly(ctx, s, b, 102)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	// Steps 1, 2 and 5 of ProcessConflicting, through the shared helpers it uses.
	affected, marked, err := utxo.MarkConflictingRecursively(ctx, s, []chainhash.Hash{*a.TxIDChainHash()})
	require.NoError(t, err)
	require.Len(t, marked, 2, "A and B")
	require.Len(t, affected, 2, "P:0 taken by A, A:0 taken by B")

	require.NoError(t, s.Unspend(ctx, affected, true))
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*p.TxIDChainHash(), *a.TxIDChainHash()}, false))

	meta, err := s.Get(ctx, a.TxIDChainHash())
	require.NoError(t, err)
	require.True(t, meta.Conflicting, "A is still a loser")

	fresh := spendOutput(t, a, 0, 2)
	spends, err = spendOnly(ctx, s, fresh, 103)
	require.Error(t, err, "a loser's restored output must not be spendable")
	require.True(t, errors.Is(spends[0].Err, errors.ErrTxConflicting),
		"refused as conflicting, got %v", spends[0].Err)

	innocent := spendOutput(t, p, 0, 3)
	spends, err = spendOnly(ctx, s, innocent, 103)
	require.NoError(t, err, "P is not a loser, so its restored output is spendable")
	require.NoError(t, spends[0].Err)
}

// TestUnspendClearsAStaleConflictingBit is the other direction. A UTXO of a transaction that
// was conflicting when it was spent through IgnoreConflicting carries the bit in its journal
// row. If the transaction is cleared before the spend is undone, the restored UTXO must come
// back without it, or a winner's output is refused for a contest it has already won.
func TestUnspendClearsAStaleConflictingBit(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	p := mkTx(t, 1, 50_000)
	_, err := s.Create(ctx, p, 100)
	require.NoError(t, err)

	ph := p.TxIDChainHash()

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*ph}, true)
	require.NoError(t, err)

	child := spendOutput(t, p, 0, 1)
	_, err = s.Create(ctx, child, 101)
	require.NoError(t, err)

	spends, err := spendOnly(ctx, s, child, 101, utxo.WithIgnoreConflicting(true))
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*ph}, false)
	require.NoError(t, err)

	require.NoError(t, s.Unspend(ctx, spends))

	other := spendOutput(t, p, 0, 2)
	spends, err = spendOnly(ctx, s, other, 102)
	require.NoError(t, err, "P is no longer conflicting, so its restored output is spendable")
	require.NoError(t, spends[0].Err)
}

// TestSetConflictingIsLinearInOutputs flags 16 and then 64 transactions in one leaf with 1,000
// outputs each, and requires the time to grow by less than the square of the size.
//
// The previous statement matched the found keys through three ANY (ARRAY(SELECT ...)) filters.
// Postgres hashes only constant arrays, so every candidate row scanned the arrays element by
// element, and the time grew with the square of the outputs: measured on the test container,
// 1.3 s at 16,000 outputs and 25-29 s at 64,000, a ratio of about 20. The per-leaf form took
// 46-57 ms and 159-227 ms, a ratio of about 4. The test compares the two sizes on the same
// runner rather than against a wall-clock bound, so a slow or loaded runner slows both alike.
// Each size takes the faster of a set and a clear, to drop a one-off stall. A warm-up call on a
// third set runs first, and each size runs over freshly created transactions of its own, so
// neither pays for the cold start or for the other's dead tuples. The bound of 10 sits
// between linear (4) and quadratic (16).
func TestSetConflictingIsLinearInOutputs(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	const (
		small = 16
		large = 64
		perTx = 1_000
	)

	// Three disjoint sets, each created fresh: one for a warm-up call, then one per timed size.
	// Timing the large size over the small size's rows would carry the dead tuples and HOT
	// chains the small run left, and timing the small size cold would charge it the warm-up.
	const warm = small

	named := make([]chainhash.Hash, 0, warm+small+large)

	// All in ONE leaf, so a single statement sees every output. The statement runs per leaf,
	// and spreading the family over eight leaves would hide a quadratic term behind an
	// eight-way split.
	for sats := uint64(5_000); len(named) < warm+small+large; sats++ {
		tx := mkTx(t, perTx, sats)
		if LeafFor(tx.TxIDChainHash()[:]) != 0 {
			continue
		}

		_, err := s.Create(ctx, tx, 100)
		require.NoError(t, err)

		named = append(named, *tx.TxIDChainHash())
	}

	warmSet, smallSet, largeSet := named[:warm], named[warm:warm+small], named[warm+small:]

	countFlagged := func() int {
		var flagged int
		require.NoError(t, s.pool.QueryRow(ctx,
			`SELECT count(*) FROM utxo WHERE flags & $1::smallint <> 0`, FlagConflicting).Scan(&flagged))

		return flagged
	}

	// timeSetAndClear flags the given transactions, checks every output took the flag, clears
	// them, checks every output lost it, and returns the faster of the two calls.
	timeSetAndClear := func(set []chainhash.Hash) time.Duration {
		start := time.Now()
		_, _, err := s.SetConflicting(ctx, set, true)
		marked := time.Since(start)
		require.NoError(t, err)
		require.Equal(t, len(set)*perTx, countFlagged(), "every UTXO of every named transaction")

		start = time.Now()
		_, _, err = s.SetConflicting(ctx, set, false)
		cleared := time.Since(start)
		require.NoError(t, err)
		require.Zero(t, countFlagged(), "clearing reaches every UTXO too")

		return min(marked, cleared)
	}

	timeSetAndClear(warmSet)

	tSmall := timeSetAndClear(smallSet)
	tLarge := timeSetAndClear(largeSet)
	ratio := float64(tLarge) / float64(tSmall)

	t.Logf("SetConflicting over %d outputs: %v, over %d outputs: %v, ratio %.1f",
		small*perTx, tSmall, large*perTx, tLarge, ratio)
	require.Less(t, ratio, 10.0, "4x the outputs took %.1fx the time (%v vs %v)", ratio, tLarge, tSmall)
}

// TestLanesSetConflictingAgainstALoserRemoval: a change of a loser's flag that meets its removal
// answers not found and writes nothing, whichever flag the loser had.
func TestLanesSetConflictingAgainstALoserRemoval(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value bool
		// height is the height the change notes its parents at, against a loss noted at 1,000.
		height uint32
		// after runs the change once the removal has committed, not while it is open.
		after bool
	}{
		{name: "cleared in the partition of the loss", height: 1_000},
		{name: "cleared in an earlier partition", height: 400},
		{name: "set again in an earlier partition", value: true, height: 400},
		{name: "set again after the removal", value: true, height: 1_728, after: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newLoserStore(t)
			longLoserLockTimeout(t)

			parent := loserParent(t, s, ctx, 3)
			loser := childOf(t, parent, 0)
			conflictingAt(t, s, ctx, loser, loserPos(1), loserPos(0))
			require.NoError(t, s.SetBlockHeight(1_728))

			change := func() error {
				_, _, err := s.SetConflicting(ctx, []chainhash.Hash{*loser.TxIDChainHash()}, tc.value)

				return err
			}

			var changeErr error

			if tc.after {
				require.NoError(t, prune(s, ctx, 1_728))
				require.NoError(t, s.SetBlockHeight(tc.height))
				changeErr = change()
			} else {
				release := pauseStatements(t, s, ctx, "BEFORE DELETE", "tx_ident", isTx("OLD", loser))

				var removeErr error

				removeErr, changeErr = race(t, s, ctx, release, func() error { return prune(s, ctx, 1_728) }, func() error {
					if err := s.SetBlockHeight(tc.height); err != nil {
						return err
					}

					return change()
				})
				require.NoError(t, removeErr)
			}

			require.ErrorIs(t, changeErr, errors.ErrTxNotFound)
			require.False(t, isStored(t, s, ctx, loser))
			require.Empty(t, conflictChildrenOf(t, s, ctx, hashBytes(parent)), "no name left")

			children, err := s.GetConflictingChildren(ctx, *parent.TxIDChainHash())
			require.NoError(t, err)
			require.Empty(t, children)
		})
	}
}

// TestLanesSetConflictingFindsATransactionByItsBlockRow: at lanes a named transaction with a block
// row and no identity row is held, not reported missing.
func TestLanesSetConflictingFindsATransactionByItsBlockRow(t *testing.T) {
	s, ctx := newLoserStore(t)
	parent := loserParent(t, s, ctx, 3)
	mined := childOf(t, parent, 0)
	spendAt(t, s, ctx, mined, loserPos(1), loserPos(0))

	plantMined(t, s, ctx, hashBytes(mined), 7, 900, 0)
	_, err := s.pool.Exec(ctx, "UPDATE tx_mined m SET tx_inpoints = i.tx_inpoints FROM tx_ident i WHERE m.txid = $1 AND i.txid = $1", hashBytes(mined))
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, "DELETE FROM tx_ident WHERE txid = $1", hashBytes(mined))
	require.NoError(t, err)

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*mined.TxIDChainHash()}, true)
	require.NoError(t, err)
}

// prunesBeforeMarking runs a pruner pass before the first SetConflicting of a conflict run.
type prunesBeforeMarking struct {
	*Store
	ran *bool
	run func() error
}

func (p prunesBeforeMarking) SetConflicting(ctx context.Context, hashes []chainhash.Hash, value bool) ([]*utxo.Spend, []chainhash.Hash, error) {
	if !*p.ran {
		*p.ran = true

		if err := p.run(); err != nil {
			return nil, nil, err
		}
	}

	return p.Store.SetConflicting(ctx, hashes, value)
}

// TestLanesProcessConflictingHoldsADueLoser: a conflict run holds the due loser it is about to
// reprieve before it plans, so a pruner pass in the middle of it removes nothing.
func TestLanesProcessConflictingHoldsADueLoser(t *testing.T) {
	s, ctx := newLoserStore(t)
	parent := loserParent(t, s, ctx, 3)

	first := spendParentTx(t, parent, nil, 1_000, 0)
	_, _, err := s.SpendAndCreate(ctx, first, 1_000, utxo.WithLanePosition(loserPos(1)), utxo.WithParentLanePositions([]uint64{loserPos(0)}))
	require.NoError(t, err)

	winner := spendParentTx(t, parent, nil, 2_000, 0, 1)
	_, _, err = s.SpendAndCreate(ctx, winner, 1_000, utxo.WithCreateOnly(), utxo.WithConflicting(true),
		utxo.WithLanePosition(loserPos(2)), utxo.WithParentLanePositions([]uint64{loserPos(0)}))
	require.NoError(t, err)

	require.NoError(t, s.SetBlockHeight(1_728))

	ran := false
	store := prunesBeforeMarking{Store: s, ran: &ran, run: func() error { return prune(s, ctx, 1_728) }}
	removed := losersCounted(t, "removed")

	losers, _, err := utxo.ProcessConflicting(ctx, store, 1_728, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()}, nil, utxo.NoAncestryGuard)
	require.NoError(t, err)
	require.True(t, ran)
	require.True(t, losers.Exists(*first.TxIDChainHash()))
	require.Equal(t, removed, losersCounted(t, "removed"))
	require.Equal(t, winner.TxIDChainHash(), spenderOf(t, s, ctx, parent, 0))
}

// TestLoserRemovalIsOffBelowLanes: only a store at lanes holds losers and removes them.
func TestLoserRemovalIsOffBelowLanes(t *testing.T) {
	for _, step := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow, settings.LaneMigrationLanes} {
		t.Run(string(step), func(t *testing.T) {
			s, ctx := newLoserStore(t)
			at := *s.settings
			at.UtxoStore.LaneMigration = step
			s.settings = &at

			parent := loserParent(t, s, ctx, 3)
			loser := childOf(t, parent, 0)
			conflictingAt(t, s, ctx, loser, loserPos(1), loserPos(0))

			atLanes := step == settings.LaneMigrationLanes
			require.Equal(t, atLanes, utxo.HoldsLosers(s))

			require.NoError(t, prune(s, ctx, 1_728))
			require.Equal(t, !atLanes, isStored(t, s, ctx, loser))
		})
	}
}

// statementCounter counts the statements the pool runs.
type statementCounter struct{ n atomic.Int64 }

func (c *statementCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.n.Add(1)

	return ctx
}

func (c *statementCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TestLanesOrdinaryWritesRunNoExtraStatement: a create, a spend and a block check of transactions
// that lost nothing run the same number of statements at lanes as at shadow.
func TestLanesOrdinaryWritesRunNoExtraStatement(t *testing.T) {
	count := func(t *testing.T, step settings.LaneMigration) []int64 {
		tracer := &statementCounter{}
		poolTracer = tracer
		t.Cleanup(func() { poolTracer = nil })

		s, ctx := newLoserStore(t)
		at := *s.settings
		at.UtxoStore.LaneMigration = step
		s.settings = &at

		parent := loserParent(t, s, ctx, 3)
		// Partitions are ensured by the first write of a kind.
		spendAt(t, s, ctx, childOf(t, parent, 0), loserPos(1), loserPos(0))

		child := childOf(t, parent, 1)

		var counts []int64

		measure := func(run func()) {
			before := tracer.n.Load()
			run()
			counts = append(counts, tracer.n.Load()-before)
		}

		measure(func() { storeAt(t, s, ctx, child, loserPos(2), []uint64{loserPos(0)}) })
		measure(func() {
			_, err := spendOnly(ctx, s, child, 1_000)
			require.NoError(t, err)
		})
		measure(func() {
			_, err := s.MarkBlockSeen(ctx, []chainhash.Hash{*child.TxIDChainHash(), *parent.TxIDChainHash()})
			require.NoError(t, err)
		})

		return counts
	}

	var shadow, lanes []int64

	t.Run("shadow", func(t *testing.T) { shadow = count(t, settings.LaneMigrationShadow) })
	t.Run("lanes", func(t *testing.T) { lanes = count(t, settings.LaneMigrationLanes) })
	require.Equal(t, shadow, lanes, "create, spend, MarkBlockSeen")
}
