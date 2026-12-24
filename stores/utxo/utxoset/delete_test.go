package utxoset

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// countWhere is a scalar count, for asserting what a delete did and did not reach.
func countWhere(t *testing.T, s *Store, ctx context.Context, sql string, args ...any) int {
	t.Helper()

	var n int
	require.NoError(t, s.pool.QueryRow(ctx, sql, args...).Scan(&n))

	return n
}

// TestDeleteRemovesEveryTraceOfATransaction. Deleting has to reach all four tables at once.
// An identity row removed while its UTXOs survive is a live output nothing can ever reclaim,
// because reclaim finds UTXOs through their identity row.
func TestDeleteRemovesEveryTraceOfATransaction(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 3, 5_000)
	_, err := s.Create(ctx, tx, 100)
	require.NoError(t, err)

	h := tx.TxIDChainHash()

	require.Equal(t, 3, countWhere(t, s, ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, h[:]))
	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM tx_body WHERE txid = $1`, h[:]))

	require.NoError(t, s.Delete(ctx, h))

	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, h[:]),
		"every UTXO must go")
	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, h[:]),
		"the identity row must go")
	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM tx_body WHERE txid = $1`, h[:]),
		"the serialized bytes must go")

	_, gerr := s.Get(ctx, h)
	require.True(t, errors.Is(gerr, errors.ErrTxNotFound), "and the store must no longer hold it, got %v", gerr)
}

// TestDeleteOfATransactionTheStoreDoesNotHoldSucceeds. Absence is SUCCESS, which is what both
// reference stores do and what every caller assumes. Block assembly's reorg tolerates only a
// not-found error, so returning anything else here aborts a reorg.
func TestDeleteOfATransactionTheStoreDoesNotHoldSucceeds(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	absent := mkTx(t, 1, 9_999)
	require.NoError(t, s.Delete(ctx, absent.TxIDChainHash()),
		"a transaction the store never held deletes nothing, and that is not an error")
}

// TestDeleteThatCannotStartLeavesTheTransaction. A Delete whose context is already done cannot
// open its database transaction. It must say so as a storage error, not as success or not-found,
// and remove nothing.
func TestDeleteThatCannotStartLeavesTheTransaction(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 2, 5_001)
	_, err := s.Create(ctx, tx, 100)
	require.NoError(t, err)

	h := tx.TxIDChainHash()

	done, cancel := context.WithCancel(ctx)
	cancel()

	derr := s.Delete(done, h)
	require.True(t, errors.Is(derr, errors.ErrStorageError), "a Delete that never started is a storage error, got %v", derr)

	require.Equal(t, 2, countWhere(t, s, ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, h[:]),
		"and every UTXO is still there")
	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, h[:]),
		"and so is the identity row")
}

// TestDeleteIsIdempotent, for the same reason: a reorg retried after a crash must not fail on
// the work it already did.
func TestDeleteIsIdempotent(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, tx, 100)
	require.NoError(t, err)

	h := tx.TxIDChainHash()

	require.NoError(t, s.Delete(ctx, h))
	require.NoError(t, s.Delete(ctx, h), "deleting twice must not fail")
}

// TestDeleteRemovesTheUndoRecordsItOwns. The journal rows where the deleted transaction is the
// PARENT are the undo payloads for its already-spent outputs. Left behind, a later unspend
// would restore a UTXO whose identity row no longer exists: spendable, invisible to reclaim,
// and permanent.
func TestDeleteRemovesTheUndoRecordsItOwns(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	ph := parent.TxIDChainHash()

	child := bt.NewTx()
	require.NoError(t, child.FromUTXOs(&bt.UTXO{
		TxIDHash:      ph,
		Vout:          0,
		LockingScript: parent.Outputs[0].LockingScript,
		Satoshis:      parent.Outputs[0].Satoshis,
	}))

	spends, err := spendOnly(ctx, s, child, 200)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM spend_journal WHERE txid = $1`, ph[:]),
		"the spend must have written an undo record against the parent")

	require.NoError(t, s.Delete(ctx, ph))

	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM spend_journal WHERE txid = $1`, ph[:]),
		"the undo records for the deleted transaction's own outputs must go with it")
}

// TestDeleteLeavesTheUndoRecordsWhereItWasTheSpender. Those rows authorise restoring OTHER
// transactions' UTXOs, and the offline rewind tool unspends BEFORE it deletes. Destroying them
// here would turn an ordering mistake into unrecoverable UTXO loss.
func TestDeleteLeavesTheUndoRecordsWhereItWasTheSpender(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	ph := parent.TxIDChainHash()

	child := bt.NewTx()
	require.NoError(t, child.FromUTXOs(&bt.UTXO{
		TxIDHash:      ph,
		Vout:          0,
		LockingScript: parent.Outputs[0].LockingScript,
		Satoshis:      parent.Outputs[0].Satoshis,
	}))
	child.AddOutput(&bt.Output{Satoshis: 4_000, LockingScript: parent.Outputs[0].LockingScript})

	_, err = s.Create(ctx, child, 200)
	require.NoError(t, err)

	spends, err := spendOnly(ctx, s, child, 200)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	ch := child.TxIDChainHash()

	require.Equal(t, 1, countWhere(t, s, ctx,
		`SELECT count(*) FROM spend_journal WHERE spending_txid = $1`, ch[:]))

	require.NoError(t, s.Delete(ctx, ch))

	require.Equal(t, 1, countWhere(t, s, ctx,
		`SELECT count(*) FROM spend_journal WHERE spending_txid = $1`, ch[:]),
		"the undo records this transaction created for OTHER transactions must survive")
}

// TestDeleteDoesNotReachATransactionSharingItsKeyPrefix is the case the full 32-byte recheck
// exists for.
//
// UTXOs are found by a range over the packed key, whose first 12 bytes are the transaction id
// prefix, because that is the only index on the table. The prefix is 96 bits and NON-UNIQUE by
// design, so it can locate a row but never authorise deleting one. The colliding row is planted
// directly, since no amount of test data will produce a 12-byte collision by chance.
func TestDeleteDoesNotReachATransactionSharingItsKeyPrefix(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 100)
	require.NoError(t, err)

	h := tx.TxIDChainHash()

	// Same first 12 bytes, different tail, so it packs into the same key range and the same
	// partition but is a different transaction.
	var twin chainhash.Hash

	copy(twin[:], h[:])
	twin[31] ^= 0xff

	require.Equal(t, h[:12], twin[:12], "the twin must share the prefix, or this test proves nothing")
	require.NotEqual(t, h[:], twin[:])

	ukey := Pack(twin[:], 0)
	_, err = s.pool.Exec(ctx, `
        INSERT INTO utxo (satoshis, created_height, spendable_from, leaf, flags, ukey, txid, script)
        VALUES (1, 100, 0, $1, 0, $2, $3, '\x00')`, LeafFor(twin[:]), ukey, twin[:])
	require.NoError(t, err)

	require.NoError(t, s.Delete(ctx, h))

	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, h[:]))
	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, twin[:]),
		"a different transaction sharing the key prefix must survive")
}

// TestDeleteLeavesOtherTransactionsAlone, the ordinary version of the same rule.
func TestDeleteLeavesOtherTransactionsAlone(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	doomed := mkTx(t, 2, 5_000)
	keeper := mkTx(t, 3, 6_000)

	_, err := s.Create(ctx, doomed, 100)
	require.NoError(t, err)
	_, err = s.Create(ctx, keeper, 100)
	require.NoError(t, err)

	require.NoError(t, s.Delete(ctx, doomed.TxIDChainHash()))

	kh := keeper.TxIDChainHash()
	require.Equal(t, 3, countWhere(t, s, ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, kh[:]))
	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, kh[:]))
	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM tx_body WHERE txid = $1`, kh[:]))
}

// TestDeleteBatchGoesLeafByLeafInKeyOrder: the delete statements carry one leaf in their text, so
// a batch is split by leaf, leaves ascending and keys ascending without repeats. PostgreSQL
// chooses the order in which rows are locked within each statement.
func TestDeleteBatchGoesLeafByLeafInKeyOrder(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	// Two transactions in one leaf and one in another.
	first := LeafFor(mkTx(t, 1, 5_000).TxIDChainHash()[:])
	byLeaf := map[int16][]chainhash.Hash{}
	var other int16 = -1

	for salt := uint64(5_000); len(byLeaf[first]) < 2 || other < 0; salt++ {
		tx := mkTx(t, 1, salt)
		h := *tx.TxIDChainHash()
		leaf := LeafFor(h[:])

		switch {
		case leaf == first && len(byLeaf[first]) < 2:
		case leaf != first && other < 0:
			other = leaf
		default:
			continue
		}

		_, err := s.Create(ctx, tx, 100)
		require.NoError(t, err)

		byLeaf[leaf] = append(byLeaf[leaf], h)
	}

	var batch []chainhash.Hash
	for _, hs := range byLeaf {
		batch = append(batch, hs...)
	}

	batch = append(batch, batch[0])
	slices.Reverse(batch)

	groups := deleteLeafGroups(batch)
	require.Len(t, groups, 2)
	require.Less(t, groups[0].leaf, groups[1].leaf)

	for _, g := range groups {
		require.Len(t, g.hashes, len(byLeaf[g.leaf]))
		require.True(t, slices.IsSortedFunc(g.hashes, func(a, b chainhash.Hash) int { return bytes.Compare(a[:], b[:]) }))
	}

	require.NoError(t, s.deleteOnce(ctx, batch))

	for _, h := range batch {
		require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, h[:]))
		require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, h[:]))
	}
}

// TestDeleteRemovesMembershipRows: the rewind tool deletes a transaction outright; its
// membership rows go with it so a later lookup does not resurrect a deleted transaction.
//
// It also asserts the body, because a block-path transaction has no tx_ident row to gate a
// body join through -- createMinedPlanSQL claims on tx_mined instead -- so a body join that
// only ever looked at what ident deleted left a mined-only transaction's tx_body row behind
// until its partition aged out on its own, rather than going with everything else Delete removes.
func TestDeleteRemovesMembershipRows(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true}))
	require.NoError(t, err)

	require.NoError(t, s.Delete(ctx, tx.TxIDChainHash()))
	require.Equal(t, 0, minedRows(t, s, ctx, tx))
	require.Equal(t, 0, utxoCount(t, s, ctx, tx))
	h := tx.TxIDChainHash()
	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM tx_body WHERE txid = $1`, h[:]),
		"a mined-only transaction's body must not survive Delete")
}

// TestDeleteRetriesADeadlockOnItsJournalRow: Delete takes the transaction's identity and
// membership rows first and removes the undo records for its spent outputs after, so a writer that
// holds one of those undo records and then asks for the identity row crosses it. Unspend of the same transaction is that writer: it consumes the undo
// record first and share-locks the identity row after. The holder plays it, with its own
// deadlock check pushed out where a superuser can do that, so Delete, which started waiting
// first, is normally the one PostgreSQL stops. Delete must run again and succeed rather than hand
// a reorg a storage error it does not tolerate.
func TestDeleteRetriesADeadlockOnItsJournalRow(t *testing.T) {
	before := testutil.ToFloat64(deadlockRetried.WithLabelValues("delete"))

	for attempt := 1; ; attempt++ {
		if deleteCrossesAHolder(t) {
			break
		}

		require.Less(t, attempt, 3, "the holder, not Delete, was the deadlock victim on every attempt")
	}

	require.Greater(t, testutil.ToFloat64(deadlockRetried.WithLabelValues("delete")), before,
		"Delete was stopped as a deadlock and ran again")
}

// deleteCrossesAHolder is one attempt of TestDeleteRetriesADeadlockOnItsJournalRow on a fresh
// store. It reports false when the holder was the victim instead: PostgreSQL checks a lock wait for
// a deadlock once, deadlock_timeout after it starts, so when more than that passes between Delete
// blocking and the holder blocking, Delete's check finds no cycle and the holder's finds it.
func deleteCrossesAHolder(t *testing.T) bool {
	t.Helper()

	s, ctx := newTestStore(t)

	parent, spends := mempoolParentSpent(t, s, ctx, false)
	h := parent.TxIDChainHash()
	ukey := Pack(h[:], spends[0].Vout)

	holder, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = holder.Rollback(context.Background()) }()

	var superuser string
	require.NoError(t, holder.QueryRow(ctx, `SELECT current_setting('is_superuser')`).Scan(&superuser))

	if superuser == "on" {
		_, err = holder.Exec(ctx, `SET LOCAL deadlock_timeout = '30s'`)
		require.NoError(t, err)
	} else {
		t.Log("not a superuser, so the holder keeps the default deadlock_timeout")
	}

	_, err = holder.Exec(ctx, `SELECT 1 FROM spend_journal WHERE ukey = $1 AND txid = $2 FOR UPDATE`, ukey, h[:])
	require.NoError(t, err)

	done := make(chan error, 1)

	go func() { done <- s.Delete(ctx, h) }()

	waitForLockWait(t, s, ctx, "WITH k AS")

	_, err = holder.Exec(ctx, `SELECT 1 FROM tx_ident WHERE txid = $1 FOR SHARE`, h[:])
	if isDeadlock(err) {
		require.NoError(t, holder.Rollback(ctx))
		require.NoError(t, <-done)

		return false
	}

	require.NoError(t, err, "the holder waits out Delete's deadlock check and gets the row")
	require.NoError(t, holder.Rollback(ctx))

	require.NoError(t, <-done, "a deadlock is retried, not returned")
	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, h[:]))
	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM spend_journal WHERE txid = $1`, h[:]))

	return true
}

// TestDeleteWaitsForARestoreOfItsCoin: a restore of the transaction's coin that has run and not
// committed holds a share lock on the transaction's identity row. Delete must wait for it and then
// remove the coin it restored. When Delete was one statement, its snapshot was taken before the
// coin committed: it waited on the identity row, deleted that row once the restore committed, and
// left the coin behind, a live output whose transaction no longer exists and that nothing can
// reclaim.
func TestDeleteWaitsForARestoreOfItsCoin(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent, spends := mempoolParentSpent(t, s, ctx, false)
	h := parent.TxIDChainHash()

	req, err := newUnspendRequest(spends, false)
	require.NoError(t, err)

	restore, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = restore.Rollback(context.Background()) }()

	res, err := s.restoreIn(ctx, restore, req)
	require.NoError(t, err)
	require.Equal(t, 1, res.restored)

	done := make(chan error, 1)

	go func() { done <- s.Delete(ctx, h) }()

	waitForLockWait(t, s, ctx, "tx_ident")
	require.NoError(t, restore.Commit(ctx))
	require.NoError(t, <-done)

	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, h[:]),
		"the coin the restore put back must not outlive its transaction")
	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, h[:]))
}

// TestDeleteWaitsForARestoreOfAMinedCoin is TestDeleteWaitsForARestoreOfItsCoin for a block-path
// transaction, which has containment rows in tx_mined and no identity row. The restore
// share-locks the containment rows, so the delete has to take those to wait for it.
func TestDeleteWaitsForARestoreOfAMinedCoin(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	require.NoError(t, s.SetBlockHeight(100))

	parent := mkTx(t, 2, 10_000)
	_, err := s.Create(ctx, parent, 100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	h := parent.TxIDChainHash()
	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, h[:]), "fixture: no identity row")
	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1`, h[:]), "fixture: one containment row")

	spends, err := spendOnly(ctx, s, spendParentTx(t, parent, nil, 1_000, 0), 101)
	require.NoError(t, err)
	require.Len(t, spends, 1)

	req, err := newUnspendRequest(spends, false)
	require.NoError(t, err)

	restore, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = restore.Rollback(context.Background()) }()

	res, err := s.restoreIn(ctx, restore, req)
	require.NoError(t, err)
	require.Equal(t, 1, res.restored)

	done := make(chan error, 1)

	go func() { done <- s.Delete(ctx, h) }()

	// Delete is the only backend in this test's database that can wait here. "FROM" matches either of its statements:
	// PostgreSQL reports only the first 1024 bytes of a query, and deleteTxSQL names tx_mined
	// past that.
	waitForLockWait(t, s, ctx, "FROM")
	require.NoError(t, restore.Commit(ctx))
	require.NoError(t, <-done)

	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, h[:]),
		"the coin the restore put back must not outlive its transaction")
	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1`, h[:]))
}

// TestDeleteCutWhileWaitingOnARowDeletesNothing: a Delete cut while its lock statement waits on a
// row another transaction holds returns a storage error before it has deleted anything, so the
// transaction's identity row, coins and undo records are all still there. The cut is aimed at the
// lock statement, so this test needs that statement; the restore races above are what show the
// order matters.
func TestDeleteCutWhileWaitingOnARowDeletesNothing(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent, _ := mempoolParentSpent(t, s, ctx, false)
	h := parent.TxIDChainHash()

	holder, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = holder.Rollback(context.Background()) }()

	_, err = holder.Exec(ctx, `SELECT 1 FROM tx_ident WHERE txid = $1 FOR UPDATE`, h[:])
	require.NoError(t, err)

	cut, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)

	go func() { done <- s.Delete(cut, h) }()

	waitForLockWait(t, s, ctx, "FOR UPDATE OF i")
	cancel()

	var derr error

	select {
	case derr = <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("Delete did not return after its context was cancelled")
	}

	require.True(t, errors.Is(derr, errors.ErrStorageError), "a Delete cut while it waits is a storage error, got %v", derr)
	require.ErrorContains(t, derr, "[utxoset][Delete] lock", "the cut landed while Delete waited for the rows")

	require.NoError(t, holder.Rollback(ctx))

	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, h[:]))
	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, h[:]),
		"the unspent output is still there")
	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM spend_journal WHERE txid = $1`, h[:]),
		"the undo record of the spent output is still there")
}

// unwindFixture is a parent with one output and a child spending it, the shape of a shed
// transaction the validator unwinds.
func unwindFixture(t *testing.T, s *Store, ctx context.Context) (p, c *bt.Tx) {
	t.Helper()

	p = parents(t, s, ctx, 1, 100)[0]

	return p, spendOutput(t, p, 0, 2)
}

// TestDeleteCompleteAndUnspend: the record and the spends go together or not at all, so a crash
// or a refusal never leaves the inputs free while the record survives, or the record gone while
// the inputs stay taken. After an unwind the same transaction is accepted again.
func TestDeleteCompleteAndUnspend(t *testing.T) {
	// Sequential: it swaps the package-level unwindCommit hook, which a parallel store would see.
	s, ctx := newTestStore(t)

	commit0 := unwindCommit
	t.Cleanup(func() { unwindCommit = commit0 })

	cases := []struct {
		name    string
		created bool
		// offer is how the shed transaction reached the store; it returns its spends.
		offer func(t *testing.T, s *Store, ctx context.Context, c *bt.Tx) []*utxo.Spend
		extra bool // add a spend of an outpoint that does not exist, so the restore cannot account for it
		// fault breaks the call: "commit" fails the commit after rolling back, "cancel" cancels its context.
		fault string
		// aged puts the store's height where the spend at 101 is "old" (half the retention old) or
		// "young" (one block short of that).
		aged    string
		outcome utxo.UnwindOutcome
		undone  bool
	}{
		{name: "created", created: true, offer: offerCreated, undone: true},
		{name: "spend-only", offer: offerSpendOnly, undone: true},
		{name: "spend-only with a record it did not create", offer: offerCreated, outcome: utxo.UnwindUnownedRecord},
		{name: "a child spend recorded below the created height is refused", created: true, offer: offerCreatedThenSpentByAChildBelow, outcome: utxo.UnwindRefused},
		{name: "a restore that cannot account rolls back", created: true, offer: offerCreated, extra: true, outcome: utxo.UnwindDeleteFailed},
		{name: "a spend-only restore that cannot account failed the unspend", offer: offerSpendOnly, extra: true, outcome: utxo.UnwindUnspendFailed},
		{name: "a failed commit of a delete is unverified", created: true, offer: offerCreated, fault: "commit", outcome: utxo.UnwindDeleteUnverified},
		{name: "a failed commit of a spend-only unwind is unverified", offer: offerSpendOnly, fault: "commit", outcome: utxo.UnwindAbsenceUnverified},
		{name: "a spend-only unwind that never read the store is unverified", offer: offerSpendOnly, fault: "cancel", outcome: utxo.UnwindAbsenceUnverified},
		{name: "a delete that never ran failed", created: true, offer: offerCreated, fault: "cancel", outcome: utxo.UnwindDeleteFailed},
		{name: "a spend-only unwind frees a spend one block short of half the retention old", offer: offerSpendOnly, aged: "young", undone: true},
		{name: "a spend-only unwind leaves a spend half the retention old spent", offer: offerSpendOnly, aged: "old", outcome: utxo.UnwindUnownedRecord},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, c := unwindFixture(t, s, ctx)
			spends := tc.offer(t, s, ctx, c)
			held := identityCount(t, s, ctx, c)

			if tc.extra {
				spends = append(spends, &utxo.Spend{TxID: c.TxIDChainHash(), Vout: 9, UTXOHash: &chainhash.Hash{1}, SpendingData: spends[0].SpendingData})
			}

			callCtx := ctx

			if tc.aged != "" { // these rows run last: the store refuses a height of 0 to go back to
				h := 101 + utxo.HistoricalSpendAge(s.replayRetention())
				if tc.aged == "young" {
					h--
				}

				require.NoError(t, s.SetBlockHeight(h))
			}

			switch tc.fault {
			case "commit":
				unwindCommit = func(ctx context.Context, dbTx pgx.Tx) error {
					require.NoError(t, dbTx.Rollback(ctx))

					return errors.NewStorageError("commit lost")
				}
			case "cancel":
				cancelled, cancel := context.WithCancel(ctx)
				cancel()

				callCtx = cancelled
			}

			err := s.DeleteCompleteAndUnspend(callCtx, c.TxIDChainHash(), spends, tc.created)
			if tc.fault == "commit" {
				unwindCommit = commit0
			}

			if tc.undone {
				require.NoError(t, err)
				require.Zero(t, identityCount(t, s, ctx, c))
				require.Zero(t, utxoCount(t, s, ctx, c))
				require.Equal(t, 1, utxoCount(t, s, ctx, p), "the input is free again")

				_, _, err = s.SpendAndCreate(ctx, c, 102)
				require.NoError(t, err, "an unwound transaction is accepted again")

				return
			}

			unwind, ok := utxo.AsUnwindError(err)
			require.True(t, ok, "%v", err)
			require.Equal(t, tc.outcome, unwind.Outcome)

			if tc.extra {
				require.ErrorContains(t, err, "restore failed", "the error names the step that failed")
			}
			require.Equal(t, held, identityCount(t, s, ctx, c), "the record is as it was")
			require.Zero(t, utxoCount(t, s, ctx, p), "the input stays spent")
		})
	}
}

// offerCreated creates c locked, as the validator does for a transaction it hands to block assembly.
func offerCreated(t *testing.T, s *Store, ctx context.Context, c *bt.Tx) []*utxo.Spend {
	t.Helper()

	_, spends, err := s.SpendAndCreate(ctx, c, 101, utxo.WithLocked(true))
	require.NoError(t, err)

	return spends
}

// offerCreatedThenSpentByAChildBelow is offerCreated at 101 with a child's spend recorded at 100: the
// created height is the caller's guess, and a block beside the one it guessed can be lower.
func offerCreatedThenSpentByAChildBelow(t *testing.T, s *Store, ctx context.Context, c *bt.Tx) []*utxo.Spend {
	t.Helper()

	spends := offerCreated(t, s, ctx, c)

	_, _, err := s.SpendAndCreate(ctx, spendOutput(t, c, 0, 1), 100, utxo.WithSpendOnly(), utxo.WithIgnoreLocked(true))
	require.NoError(t, err)

	return spends
}

func offerSpendOnly(t *testing.T, s *Store, ctx context.Context, c *bt.Tx) []*utxo.Spend {
	t.Helper()

	spends, err := spendOnly(ctx, s, c, 101)
	require.NoError(t, err)

	return spends
}

func TestDeleteCompleteAndUnspendContract(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, _ := newUncheckpointedStore(t)
	tests.DeleteCompleteAndUnspendContract(t, s, tests.UnwindTraits{Refuses: true})
}

// TestDeleteCompleteAndUnspendWaitsForACreateOfTheTransaction: the unwind takes the transaction's
// advisory lock before it reads or writes a row, the lock every create of the transaction takes
// first, so a create in flight finishes before the unwind looks.
func TestDeleteCompleteAndUnspendWaitsForACreateOfTheTransaction(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	p, c := unwindFixture(t, s, ctx)
	spends := offerCreated(t, s, ctx, c)
	h := c.TxIDChainHash()

	holder, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = holder.Rollback(context.Background()) }()

	require.NoError(t, s.lockTxids(ctx, holder, [][]byte{h[:]}))

	done := make(chan error, 1)

	go func() { done <- s.DeleteCompleteAndUnspend(ctx, h, spends, true) }()

	waitForLockWait(t, s, ctx, "pg_advisory_xact_lock")
	require.Equal(t, 1, identityCount(t, s, ctx, c), "nothing is deleted while the create holds the lock")

	require.NoError(t, holder.Commit(ctx))
	require.NoError(t, <-done)

	require.Zero(t, identityCount(t, s, ctx, c))
	require.Equal(t, 1, utxoCount(t, s, ctx, p))
}

// TestDeleteCompleteAndUnspendSeesAChildWhoseSpendIsInFlight: the unwind waits for the spend of a
// child that has not committed, and then refuses, so no spent output's transaction is deleted.
func TestDeleteCompleteAndUnspendSeesAChildWhoseSpendIsInFlight(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	p, c := unwindFixture(t, s, ctx)
	spends := offerCreated(t, s, ctx, c)
	child := spendOutput(t, c, 0, 1)

	require.NoError(t, s.ensureSpendJournalPartition(ctx, 101))

	spendTx, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = spendTx.Rollback(context.Background()) }()

	// A child in a block spends through the lock of its parent.
	plan := planSpends([]*spendItem{{tx: child, blockHeight: 101, ignoreFlags: utxo.IgnoreFlags{IgnoreLocked: true}}})
	require.NoError(t, s.runSpendPlan(ctx, spendTx, plan))

	for _, sp := range plan.perItem[0] {
		require.NoError(t, sp.Err)
	}

	done := make(chan error, 1)

	go func() { done <- s.DeleteCompleteAndUnspend(ctx, c.TxIDChainHash(), spends, true) }()

	waitForLockWait(t, s, ctx, "FROM utxo u")

	require.NoError(t, spendTx.Commit(ctx))

	unwind, ok := utxo.AsUnwindError(<-done)
	require.True(t, ok)
	require.Equal(t, utxo.UnwindRefused, unwind.Outcome, "%v", unwind)
	require.Equal(t, 1, identityCount(t, s, ctx, c))
	require.Zero(t, utxoCount(t, s, ctx, p), "the input stays spent")
}

// TestDeleteCompleteAndUnspendAgainstAChildAndAMine races the unwind with a child's spend and a
// block's mined write: all three end, and the transaction is gone only if the child did not spend it.
func TestDeleteCompleteAndUnspendAgainstAChildAndAMine(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	for range 10 {
		p, c := unwindFixture(t, s, ctx)
		spends := offerCreated(t, s, ctx, c)
		child := spendOutput(t, c, 0, 1)

		raceCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		unwound, spent, mined := make(chan error, 1), make(chan error, 1), make(chan error, 1)

		go func() { unwound <- s.DeleteCompleteAndUnspend(raceCtx, c.TxIDChainHash(), spends, true) }()
		go func() {
			_, _, err := s.SpendAndCreate(raceCtx, child, 102, utxo.WithSpendOnly(), utxo.WithIgnoreLocked(true))
			spent <- err
		}()
		go func() {
			_, err := s.SetMinedMulti(raceCtx, []*chainhash.Hash{c.TxIDChainHash()},
				utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 102, OnLongestChain: true})
			mined <- err
		}()

		unwindErr, spendErr, mineErr := <-unwound, <-spent, <-mined

		require.NoError(t, raceCtx.Err(), "none of the three hangs")
		cancel()

		// A mined write is not ordered against the unwind: only MarkBlockSeen, made before a block is
		// accepted, is. So it either succeeds or, after the unwind, finds nothing.
		if mineErr != nil {
			require.ErrorIs(t, mineErr, errors.ErrTxNotFound)
			require.NoError(t, unwindErr)
		}

		if unwindErr == nil {
			require.Error(t, spendErr, "the child cannot have spent an output of a transaction that is gone")
			require.Zero(t, identityCount(t, s, ctx, c))
			require.Zero(t, utxoCount(t, s, ctx, c))
			require.Equal(t, 1, utxoCount(t, s, ctx, p), "a gone record frees its input")

			continue
		}

		unwind, ok := utxo.AsUnwindError(unwindErr)
		require.True(t, ok, "%v", unwindErr)
		require.Equal(t, utxo.UnwindRefused, unwind.Outcome, "%v", unwindErr)
		require.Zero(t, utxoCount(t, s, ctx, p), "a kept record keeps its input spent")
	}
}

// TestDeleteCompleteAndUnspendAgainstAMarkAndAMine races the unwind with a block that marks the
// transaction before it records it mined, as a block check does: the unwind deletes only when the
// mark found the transaction gone, and then nothing is recorded mined.
func TestDeleteCompleteAndUnspendAgainstAMarkAndAMine(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	for range 10 {
		parent, child := unwindFixture(t, s, ctx)
		spends := offerCreated(t, s, ctx, child)
		hash := child.TxIDChainHash()

		unwound, mined := make(chan error, 1), make(chan error, 1)

		var missing []bool

		go func() { unwound <- s.DeleteCompleteAndUnspend(ctx, hash, spends, true) }()
		go func() {
			var err error

			missing, err = s.MarkBlockSeen(ctx, []chainhash.Hash{*hash})
			if err == nil && !missing[0] {
				_, err = s.SetMinedMulti(ctx, []*chainhash.Hash{hash},
					utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 102, OnLongestChain: true})
			}

			mined <- err
		}()

		unwindErr, mineErr := <-unwound, <-mined
		require.NoError(t, mineErr)

		var minedRows int
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1`, hash[:]).Scan(&minedRows))

		if unwindErr == nil {
			require.True(t, missing[0], "the mark reports a transaction the unwind deleted as missing")
			require.Zero(t, minedRows)
			require.Zero(t, identityCount(t, s, ctx, child))
			require.Equal(t, 1, utxoCount(t, s, ctx, parent))

			continue
		}

		unwind, ok := utxo.AsUnwindError(unwindErr)
		require.True(t, ok, "%v", unwindErr)
		require.Equal(t, utxo.UnwindRefused, unwind.Outcome, "%v", unwindErr)
		require.False(t, missing[0])
		require.Equal(t, 1, minedRows)
		require.Zero(t, utxoCount(t, s, ctx, parent), "a kept record keeps its input spent")
	}
}

// TestMarkBlockSeenWithoutAnIdentityRow: the update marks identity rows only, and a hash it did not
// return is looked up. A row the unwind would still delete was marked by nobody, so it is missing.
func TestMarkBlockSeenWithoutAnIdentityRow(t *testing.T) {
	s, ctx := newTestStore(t)

	mined := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 100, OnLongestChain: true})

	cases := []struct {
		name string
		// before writes the transaction before the mark; between runs after the update, before the lookup.
		before, between func(t *testing.T, tx *bt.Tx)
		missing         bool
		fails           bool
	}{
		{name: "an absent transaction is missing", missing: true},
		{name: "a mined transaction is present", before: func(t *testing.T, tx *bt.Tx) {
			_, err := s.Create(ctx, tx, 100, mined)
			require.NoError(t, err)
			require.False(t, identExists(t, s, ctx, tx))
		}},
		{name: "a locked record created after the update is missing", missing: true, between: func(t *testing.T, tx *bt.Tx) {
			_, err := s.Create(ctx, tx, 101, utxo.WithLocked(true))
			require.NoError(t, err)
		}},
		{name: "an unlocked record created after the update is present", between: func(t *testing.T, tx *bt.Tx) {
			_, err := s.Create(ctx, tx, 101)
			require.NoError(t, err)
		}},
		{name: "a lookup that fails is a storage error", fails: true, before: func(t *testing.T, tx *bt.Tx) {
			_, err := s.Create(ctx, tx, 100, mined)
			require.NoError(t, err)

			_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET tx_inpoints = '\x00'::bytea WHERE txid = $1`, hashBytes(tx))
			require.NoError(t, err)
		}},
		// The last: the stamp moves the store's height.
		{name: "a stamped transaction is present", before: func(t *testing.T, tx *bt.Tx) {
			_, err := s.Create(ctx, tx, 100)
			require.NoError(t, err)

			_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 100, OnLongestChain: true})
			require.NoError(t, err)

			stampThrough(t, s, ctx, 100/s.widths.TxMined, map[uint32]uint32{100: 9})
			require.False(t, identExists(t, s, ctx, tx))
		}},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx := mkTx(t, 1, uint64(7_000+i)) //nolint:gosec // a row index is never negative

			if tc.before != nil {
				tc.before(t, tx)
			}

			s.markSeenLookupHook = nil
			if tc.between != nil {
				s.markSeenLookupHook = func() { tc.between(t, tx) }
			}

			missing, err := s.MarkBlockSeen(ctx, []chainhash.Hash{*tx.TxIDChainHash()})
			if tc.fails {
				require.ErrorIs(t, err, errors.ErrStorageError)

				return
			}

			require.NoError(t, err)
			require.Equal(t, []bool{tc.missing}, missing)
		})
	}
}

// TestDeleteCompleteAndUnspendAgainstARecreate races a re-offer of the transaction against its
// unwind. Whichever goes first, the store ends with the record and its spend, or with neither.
func TestDeleteCompleteAndUnspendAgainstARecreate(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	for range 10 {
		p, c := unwindFixture(t, s, ctx)
		spends := offerCreated(t, s, ctx, c)

		unwound, offered := make(chan error, 1), make(chan error, 1)

		go func() { unwound <- s.DeleteCompleteAndUnspend(ctx, c.TxIDChainHash(), spends, true) }()
		go func() {
			_, _, err := s.SpendAndCreate(ctx, c, 102)
			offered <- err
		}()

		require.NoError(t, <-unwound)

		if err := <-offered; err != nil {
			require.ErrorIs(t, err, errors.ErrTxExists, "the re-offer came first and found the record")
		}

		if identityCount(t, s, ctx, c) == 1 {
			require.Equal(t, 2, utxoCount(t, s, ctx, c))
			require.Zero(t, utxoCount(t, s, ctx, p), "a held record keeps its input spent")
		} else {
			require.Zero(t, utxoCount(t, s, ctx, c))
			require.Equal(t, 1, utxoCount(t, s, ctx, p), "a gone record frees its input")
		}
	}
}

// TestLanesHoldOfALoser: a block check that holds a loser notes it at the current height, so the
// pruner counts its retention from the hold, and a removed loser is reported missing.
func TestLanesHoldOfALoser(t *testing.T) {
	s, ctx := newLoserStore(t)
	parent := loserParent(t, s, ctx, 3)
	loser := childOf(t, parent, 0)
	conflictingAt(t, s, ctx, loser, loserPos(1), loserPos(0))
	hashes := []chainhash.Hash{*loser.TxIDChainHash(), *parent.TxIDChainHash()}

	// The hold is 100 blocks after the loss, in the same conflict partition.
	require.NoError(t, s.SetBlockHeight(1_100))

	missing, err := s.MarkBlockSeen(ctx, hashes)
	require.NoError(t, err)
	require.Equal(t, []bool{false, false}, missing)
	require.Equal(t, 1, countWhere(t, s, ctx, "SELECT count(*) FROM conflict_children WHERE child_txid = $1", hashBytes(loser)),
		"the note moved, not copied")

	// A hold at a lower height leaves the note where it is.
	require.NoError(t, s.SetBlockHeight(1_050))
	_, err = s.MarkBlockSeen(ctx, hashes)
	require.NoError(t, err)
	require.Equal(t, 1_100, countWhere(t, s, ctx, "SELECT max(noted_height) FROM conflict_children WHERE child_txid = $1", hashBytes(loser)))

	require.NoError(t, prune(s, ctx, 1_288))
	require.True(t, isStored(t, s, ctx, loser), "one retention after it lost, and held since")

	require.NoError(t, prune(s, ctx, 1_388))
	require.False(t, isStored(t, s, ctx, loser), "one retention after the hold")

	missing, err = s.MarkBlockSeen(ctx, hashes)
	require.NoError(t, err)
	require.Equal(t, []bool{true, false}, missing)
}
