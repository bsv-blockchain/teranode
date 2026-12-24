package utxoset

import (
	"bytes"
	"cmp"
	"context"
	"slices"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/jackc/pgx/v5"
)

// deleteTxSQL removes every trace of a transaction: its UTXOs, the undo records for those
// UTXOs, its serialized bytes and its identity row.
//
// One statement of arrays, so deleting one transaction and deleting a thousand run the same
// code, exactly as spendJournalSQL and createIdentPlanSQL / createMinedPlanSQL do on the write
// paths.
//
// Data-modifying common table expressions share one snapshot, so the five deletes commit
// together. That matters for the same reason it mattered to createIdentPlanSQL and
// createMinedPlanSQL: a half-deleted transaction, its identity or membership row gone and its
// UTXOs left, is a live output that nothing can ever reclaim, because reclaim finds UTXOs
// through their identity or membership row.
//
// UTXOs are found by a RANGE over the packed key rather than by transaction id. The one index
// on that table is on the key, and the key packs the transaction id prefix first precisely so
// that "every output of parent P" is a range scan. See Pack in schema.go. The full 32-byte id
// is still rechecked, because the 96-bit prefix is non-unique by design and can locate a row
// but never authorise acting on one.
//
// The undo records this destroys are the ones where the deleted transaction is the PARENT,
// meaning the payloads for its own already-spent outputs. They must go. Left behind, a later
// unspend would restore a UTXO whose identity row no longer exists: spendable, invisible to
// reclaim, and permanent.
//
// Records where the deleted transaction is the SPENDER are deliberately left alone. They
// authorise restoring OTHER transactions' UTXOs, and the offline rewind tool unspends before
// it deletes, so destroying them here would turn an ordering mistake into unrecoverable UTXO
// loss. They are inert anyway, and retire with their partition.
//
// The body is reached through created_height rather than by transaction id, because
// created_height leads the body's primary key and the id alone cannot use it. This is
// createIdentPlanSQL's and createMinedPlanSQL's claim-gates-the-body join, run backwards, and it
// has to run backwards from BOTH: a mempool transaction's body is claimed by tx_ident, but a
// block-path transaction's is claimed by tx_mined instead (see createMinedPlanSQL), and either
// one may have written a tx_body row. gone -- the UNION of what ident and mined actually deleted
// -- is therefore the only complete set of (created_height, txid) pairs to join tx_body against.
// "May" rather than "always" since utxostore_skipTxBodyBelowCheckpoint: a transaction mined at
// or below the checkpoint has no body to reach, and a DELETE that matches nothing is not an
// error, so the join is unchanged either way.
// Joining through ident alone left a mined-only transaction's body behind: no tx_ident row
// exists to gate it, so nothing found it, and it sat there until its 288-block tx_body partition aged
// out on its own, contradicting Delete's promise to remove every trace immediately.
//
// mined removes the transaction's membership rows, tx_mined's replacement for the identity row
// on a mined transaction. It is keyed by txid alone -- tx_mined has no leaf column, and its
// primary key leads with txid, so this is an index descent per live partition rather than a scan.
// Left behind, a deleted-but-still-a-member transaction would misreport itself as present to
// any later lookup that consults tx_mined, exactly the resurrection the identity delete above
// already guards against for a mempool transaction. It RETURNs created_height and txid for the
// same reason ident does: to feed the body join.
//
// preserved removes the preservation copy of the membership row, if the pruner ever took one.
// It is a COPY rather than a claim, so it contributes nothing to gone and nothing to the count:
// a transaction known only by a preserved row is one whose real rows are already gone. Left
// behind, it would keep answering lookups for a transaction Delete promised to remove every
// trace of, which is the same resurrection the identity and membership deletes guard against.
//
// NO ARM JOINS A TABLE, and that is what keeps each one keyed whatever the planner's estimates
// say. The first form joined k to each table with USING, the shape SetConflicting's flag update
// first had (see setConflictingSQL). On Hetzner mainnet on 2026-10-23 that shape's generic plan
// hash-joined on the transaction id over a sequential scan of all eight UTXO partitions, 4.56
// billion rows for 16 transactions. Delete passes a single hash, which plans as index probes, but deleteIn is the
// multi-delete entry point, so the shape is fixed here rather than at the first batch caller.
// The UTXO and journal arms find their keys through a fenced LATERAL, which can only be a per-key
// index probe, and then delete by those keys as an index condition with the full 32-byte id
// rechecked against the constant txid array. The identity, membership and preservation arms
// match the constant arrays directly: a row whose txid is in the array is a row of a deleted
// transaction, and its leaf is that txid's leaf, so matching leaf and txid as two arrays
// selects exactly the pairs. The body arm matches the heights gone found as an array, so it is
// an index condition on both primary-key columns; a body of a deleted transaction at another
// deleted transaction's height is also a trace to remove, so the unpaired match is still
// exact. TestDeleteStatementNeverScansItsTables pins the plan.
//
// A transaction can hold several tx_mined rows -- one per partition its UTXOs are still claimed
// through, or a coinbase re-org claiming it at more than one height -- all sharing the same
// created_height, so gone runs them through UNION rather than a plain concatenation to collapse
// them to one (created_height, txid) pair before the join.
const deleteTxSQL = `
WITH k AS (
    SELECT * FROM unnest($1::smallint[], $2::bytea[], $3::uuid[], $4::uuid[])
        AS t(leaf, txid, lo, hi)
),
UTXOs AS (
    DELETE FROM utxo u
     WHERE u.leaf = $5::smallint
       AND u.ukey = ANY (ARRAY(
             SELECT c.ukey
               FROM k
              CROSS JOIN LATERAL (
                SELECT x.ukey
                  FROM utxo x
                 WHERE x.leaf = $5::smallint AND x.ukey >= k.lo AND x.ukey <= k.hi AND x.txid = k.txid
                OFFSET 0
              ) AS c))
       AND (u.txid IN (SELECT unnest($2::bytea[]))) IS TRUE
),
undo AS (
    DELETE FROM spend_journal j
     WHERE j.ukey = ANY (ARRAY(
             SELECT c.ukey
               FROM k
              CROSS JOIN LATERAL (
                SELECT sj.ukey
                  FROM spend_journal sj
                 WHERE sj.ukey >= k.lo AND sj.ukey <= k.hi AND sj.txid = k.txid
                OFFSET 0
              ) AS c))
       AND (j.txid IN (SELECT unnest($2::bytea[]))) IS TRUE
),
ident AS (
    DELETE FROM tx_ident i
     WHERE i.leaf = $5::smallint AND i.txid = ANY ($2::bytea[])
    RETURNING i.created_height, i.txid
),
mined AS (
    DELETE FROM tx_mined m
     WHERE m.txid = ANY ($2::bytea[])
    RETURNING m.created_height, m.txid
),
preserved AS (
    DELETE FROM preserved_parent p
     WHERE p.txid = ANY ($2::bytea[])
),
gone AS (
    SELECT created_height, txid FROM ident
    UNION
    SELECT created_height, txid FROM mined
),
body AS (
    DELETE FROM tx_body b
     WHERE b.created_height = ANY (ARRAY(SELECT DISTINCT g.created_height FROM gone g))
       AND b.txid = ANY ($2::bytea[])
)
SELECT count(DISTINCT txid) FROM gone`

// Delete removes a transaction and everything the store holds about it.
//
// A transaction the store does not hold is SUCCESS rather than an error, and that is the
// contract both reference stores keep. Every caller depends on it. The offline rewind tool
// tolerates not-found explicitly, and block assembly's reorg tolerates ONLY a not-found error,
// so returning anything else here aborts a reorg.
//
// Not batched, deliberately. This fires on a reorg and from operator tools, never at validator
// rate, and a batcher would buy nothing but a window in which a caller believes a transaction
// is gone before it is.
func (s *Store) Delete(ctx context.Context, hash *chainhash.Hash) error {
	if hash == nil {
		return errors.NewProcessingError("[utxoset][Delete] nil hash")
	}

	// A restore of the same transaction (Unspend) takes an undo record first and share-locks the
	// identity row after, and the delete takes them the other way round, so the two can deadlock on
	// one transaction. Each attempt is one database transaction that rolls back whole, so it runs
	// again.
	return withDeadlockRetry(ctx, "delete", func() error {
		return s.deleteOnce(ctx, []chainhash.Hash{*hash})
	})
}

// deleteLockSQL takes the identity and containment rows of the transactions being deleted, in a
// statement of its own before deleteTxSQL.
//
// A restore (Unspend) of one of their coins share-locks these rows and inserts the coin in the
// same database transaction. deleteTxSQL alone, run while such a restore was uncommitted, took its
// snapshot without the coin, waited on the identity row, then deleted that row once the restore
// committed and left the coin behind: a live output whose transaction no longer exists, which
// nothing can reclaim. A deadlock retry of the delete lands in exactly that window, since the
// restore it lost to is still running. Under READ COMMITTED each statement sees what had committed
// when it began, so taking the rows first, and running deleteTxSQL only once they are held, gives
// deleteTxSQL a snapshot in which any such restore has committed and its coin is there to delete.
const deleteLockSQL = `
SELECT (SELECT count(*) FROM (
          SELECT 1 FROM tx_ident i
           WHERE i.leaf = $1::smallint AND i.txid = ANY ($2::bytea[])
             FOR UPDATE OF i) AS a),
       (SELECT count(*) FROM (
          SELECT 1 FROM tx_mined m
           WHERE m.txid = ANY ($2::bytea[])
             FOR UPDATE OF m) AS b)`

// deleteOnce is one attempt of Delete: the rows taken first, then the delete, in one database
// transaction. Each leaf's transactions go through the two statements together, leaves in
// ascending order and transactions in key order. PostgreSQL chooses the row-lock order within
// each statement.
func (s *Store) deleteOnce(ctx context.Context, hashes []chainhash.Hash) error {
	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return errors.NewStorageError("[utxoset][Delete] begin", err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	for _, group := range deleteLeafGroups(hashes) {
		txids := make([][]byte, 0, len(group.hashes))

		for i := range group.hashes {
			txids = append(txids, group.hashes[i][:])
		}

		var idents, mined int64

		if err := dbTx.QueryRow(ctx, inline(deleteLockSQL, lit{1, int64(group.leaf)}), txids).Scan(&idents, &mined); err != nil {
			return errors.NewStorageError("[utxoset][Delete] lock", err)
		}

		if err := s.deleteIn(ctx, dbTx, group.hashes); err != nil {
			return err
		}
	}

	if err := dbTx.Commit(ctx); err != nil {
		return errors.NewStorageError("[utxoset][Delete] commit", err)
	}

	return nil
}

// deleteIn is Delete's statement against an arbitrary querier and over a batch, so a future
// multi-delete and any composition inside a database transaction share these predicates rather
// than growing a second copy of them. A single Delete is a batch of one. It is not the whole of
// Delete: run on its own, beside a restore of one of the transactions' coins, it can leave that
// coin behind, so a caller first takes the rows with deleteLockSQL in the same transaction, as
// deleteOnce does.
//
// It does not retry a deadlock itself. Inside a caller's transaction a deadlock has already
// aborted that transaction, so only the caller can run it again from the start.
func (s *Store) deleteIn(ctx context.Context, q querier, hashes []chainhash.Hash) error {
	for _, group := range deleteLeafGroups(hashes) {
		if err := s.deleteLeaf(ctx, q, group); err != nil {
			return err
		}
	}

	return nil
}

// deleteLeafGroup is the transactions of one identity leaf, in key order and without repeats.
type deleteLeafGroup struct {
	leaf   int16
	hashes []chainhash.Hash
}

// deleteLeafGroups splits a batch by leaf, leaves ascending. The two delete statements carry the
// leaf in their text: given a list of leaves, the planner reads a small leaf whole through its
// primary key on leaf alone and tests every row against the batch.
func deleteLeafGroups(hashes []chainhash.Hash) []deleteLeafGroup {
	sorted := slices.Clone(hashes)
	slices.SortFunc(sorted, func(a, b chainhash.Hash) int {
		if la, lb := LeafFor(a[:]), LeafFor(b[:]); la != lb {
			return cmp.Compare(la, lb)
		}

		return bytes.Compare(a[:], b[:])
	})
	sorted = slices.Compact(sorted)

	var groups []deleteLeafGroup

	for _, h := range sorted {
		leaf := LeafFor(h[:])
		if len(groups) == 0 || groups[len(groups)-1].leaf != leaf {
			groups = append(groups, deleteLeafGroup{leaf: leaf})
		}

		groups[len(groups)-1].hashes = append(groups[len(groups)-1].hashes, h)
	}

	return groups
}

// deleteLeaf runs deleteTxSQL for the transactions of one leaf.
func (s *Store) deleteLeaf(ctx context.Context, q querier, group deleteLeafGroup) error {
	hashes := group.hashes
	leaves := make([]int16, 0, len(hashes))
	txids := make([][]byte, 0, len(hashes))
	los := make([][16]byte, 0, len(hashes))
	his := make([][16]byte, 0, len(hashes))

	for i := range hashes {
		leaves = append(leaves, LeafFor(hashes[i][:]))
		txids = append(txids, hashes[i][:])
		los = append(los, Pack(hashes[i][:], 0))
		his = append(his, Pack(hashes[i][:], ^uint32(0)))
	}

	// The count is read rather than discarded so that a future batch form can tell its caller
	// what went, but it is deliberately NOT compared against the number of hashes offered. A
	// transaction the store never held deletes nothing, and that is the contract rather than a
	// miss. It counts distinct transactions found through EITHER path -- a mempool transaction
	// via tx_ident or a block-path transaction via tx_mined -- not identity rows alone, so a
	// mined-only delete is not silently reported as zero.
	var removed int64

	if err := q.QueryRow(ctx, inline(deleteTxSQL, lit{5, int64(group.leaf)}), leaves, txids, los, his).Scan(&removed); err != nil {
		return errors.NewStorageError("[utxoset][Delete] remove", err)
	}

	return nil
}

// DeleteComplete removes a transaction and every record it owns. On this store that is exactly
// what Delete already does, so it delegates, the same as the SQL store.
//
// The interface method exists for paginated backends, where Delete removes only the master record
// and a surviving pagination record could answer a descendant with TX_LOCKED instead of a clean
// missing parent. This store keeps no pagination records and no external blobs: Delete removes
// everything it holds about the transaction, and a transaction it does not hold is already success,
// which is the idempotence DeleteComplete requires.
func (s *Store) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	return s.Delete(ctx, hash)
}

// unwindLockSQL is deleteLockSQL for the unwind of a created transaction: it takes the identity row
// and the containment rows of one transaction ($2, on leaf $1) and returns the identity row's flags,
// NULL when there is no identity row, and the count of containment rows.
const unwindLockSQL = `
WITH i AS (
    SELECT flags FROM tx_ident
     WHERE leaf = $1::smallint AND txid = $2::bytea
       FOR UPDATE
)
SELECT (SELECT flags FROM i),
       (SELECT count(*) FROM (SELECT 1 FROM tx_mined m WHERE m.txid = $2::bytea FOR UPDATE OF m) AS b)`

// unwindOutputsSQL takes every unspent output of one transaction, in key order, so that a child's
// spend in flight commits or rolls back before unwindSpentSQL looks.
const unwindOutputsSQL = `
SELECT 1 FROM utxo u
 WHERE u.leaf = $1::smallint AND u.ukey >= $2::uuid AND u.ukey <= $3::uuid AND u.txid = $4::bytea
 ORDER BY u.ukey
   FOR UPDATE`

// unwindSpentSQL reports whether the journal records a spend of an output of the transaction $3. It
// has no height bound, so it probes every journal partition: the created height is the caller's guess,
// and a child in a block beside the one guessed can be recorded below it. It is a statement of its
// own, after unwindOutputsSQL: under READ COMMITTED only a new statement sees a spend that committed
// while that one waited.
const unwindSpentSQL = `
SELECT EXISTS (
    SELECT 1 FROM spend_journal j
     WHERE j.ukey >= $1::uuid AND j.ukey <= $2::uuid AND j.txid = $3::bytea)`

// unwindPresenceSQL counts what the store holds of one transaction for the spend-only shape of
// DeleteCompleteAndUnspend: its identity row, its containment rows at or above the claim floor
// ($5, inlined with the leaf, $1) and its outputs, each share-locked so none can go before the
// restore commits.
const unwindPresenceSQL = `
SELECT (SELECT count(*) FROM (SELECT 1 FROM tx_ident i
                               WHERE i.leaf = $1::smallint AND i.txid = $2::bytea
                                 FOR SHARE OF i) AS a)
     + (SELECT count(*) FROM (SELECT 1 FROM tx_mined m
                               WHERE m.txid = $2::bytea AND m.mined_height >= $5::int
                                 FOR SHARE OF m) AS b)
     + (SELECT count(*) FROM (SELECT 1 FROM utxo u
                               WHERE u.leaf = $1::smallint AND u.ukey >= $3::uuid AND u.ukey <= $4::uuid AND u.txid = $2::bytea
                               ORDER BY u.ukey LIMIT 1 FOR SHARE OF u) AS c)`

// markBlockSeenSQL sets the flag $3 on the identity rows of one leaf ($1, inlined) and returns the
// transactions it wrote. The sub-select takes the rows in key order before the update, and a row a
// delete holds makes it wait and then find nothing.
const markBlockSeenSQL = `
UPDATE tx_ident i SET flags = i.flags | $3::smallint
 WHERE i.leaf = $1::smallint
   AND i.txid = ANY (ARRAY(
         SELECT l.txid
           FROM tx_ident l
          WHERE l.leaf = $1::smallint AND l.txid = ANY ($2::bytea[])
          ORDER BY l.txid
            FOR NO KEY UPDATE))
RETURNING i.txid`

// MarkBlockSeen marks the identity row of each transaction with FlagBlockSeen, which
// DeleteCompleteAndUnspend refuses. A delete and a mark of one transaction are ordered by its row
// lock. A transaction the update did not return is looked up: a mined one keeps no identity row, and
// the delete refuses it anyway. It is missing when the lookup holds nothing of it, or holds a record
// that the delete would still take, which was created after the update and so carries no mark.
func (s *Store) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	missing := make([]bool, len(hashes))
	if len(hashes) == 0 {
		return missing, nil
	}

	// Where the pruner removes losers the update also says which of the marked rows lost.
	stmt := markBlockSeenSQL
	holds := s.HoldsLosers()

	if holds {
		stmt = markBlockSeenFlagsSQL
	}

	var marked, losers []chainhash.Hash

	err := withDeadlockRetry(ctx, "mark_block_seen", func() error {
		marked, losers = marked[:0], losers[:0]

		for _, group := range deleteLeafGroups(hashes) {
			txids := make([][]byte, 0, len(group.hashes))

			for i := range group.hashes {
				txids = append(txids, group.hashes[i][:])
			}

			written, lost, err := s.markSeenRows(ctx, inline(stmt, lit{1, int64(group.leaf)}), txids, holds)
			if err != nil {
				return errors.NewStorageError("[utxoset][MarkBlockSeen] update", err)
			}

			marked, losers = append(marked, written...), append(losers, lost...)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	seen := make(map[chainhash.Hash]struct{}, len(marked))
	for _, hash := range marked {
		seen[hash] = struct{}{}
	}

	var unmarked []chainhash.Hash

	for _, hash := range hashes {
		if _, ok := seen[hash]; !ok {
			unmarked = append(unmarked, hash)
		}
	}

	if len(losers) > 0 {
		gone, err := s.holdMarkedLosers(ctx, losers)
		if err != nil {
			return nil, err
		}

		for i := range hashes {
			_, removed := gone[hashes[i]]
			missing[i] = removed
		}
	}

	if len(unmarked) == 0 {
		return missing, nil
	}

	if s.markSeenLookupHook != nil {
		s.markSeenLookupHook()
	}

	res, err := s.lookupManyLane(ctx, unmarked, false, true, false)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset][MarkBlockSeen] lookup", err)
	}

	for i := range hashes {
		if _, ok := seen[hashes[i]]; ok {
			continue
		}

		if lookupErr := res.failed[hashes[i]]; lookupErr != nil {
			return nil, errors.NewStorageError("[utxoset][MarkBlockSeen] lookup of %s", hashes[i], lookupErr)
		}

		data, found := res.found[hashes[i]]
		missing[i] = !found || (data.Locked && !data.BlockSeen && !data.Conflicting && len(data.BlockIDs) == 0)
	}

	return missing, nil
}

// markBlockSeenFlagsSQL is markBlockSeenSQL that returns each marked row's flags too.
var markBlockSeenFlagsSQL = laneStatement(markBlockSeenSQL, "RETURNING i.txid", "RETURNING i.txid, i.flags")

// markSeenRows runs a mark statement and returns the rows it marked, and with flags those among
// them that lost.
func (s *Store) markSeenRows(ctx context.Context, stmt string, txids [][]byte, flags bool) (marked, losers []chainhash.Hash, err error) {
	if !flags {
		marked, err = queryTxids(ctx, s.pool, stmt, txids, FlagBlockSeen)

		return marked, nil, err
	}

	rows, err := s.pool.Query(ctx, stmt, txids, FlagBlockSeen)
	if err != nil {
		return nil, nil, err
	}

	defer rows.Close()

	for rows.Next() {
		var (
			txid []byte
			set  int16
		)

		if err := rows.Scan(&txid, &set); err != nil {
			return nil, nil, err
		}

		var hash chainhash.Hash

		copy(hash[:], txid)

		marked = append(marked, hash)

		if set&FlagConflicting != 0 {
			losers = append(losers, hash)
		}
	}

	return marked, losers, rows.Err()
}

// HoldsLosers implements utxo.LoserHolder: at utxostore_laneMigration lanes the pruner removes
// conflict losers (lane_prune.go), so a caller that works on one holds it first.
func (s *Store) HoldsLosers() bool {
	return s.laneRuleDecides() && s.laneColumn
}

// holdMarkedLosers notes each of the losers under its parents at the current height, which keeps
// the pruner from removing it for a retention. It locks the rows first, so a removal comes wholly
// before, and gone lists the losers it took, or wholly after, and finds them noted.
func (s *Store) holdMarkedLosers(ctx context.Context, losers []chainhash.Hash) (gone map[chainhash.Hash]struct{}, err error) {
	height := s.GetBlockHeight()

	if err := s.ensureSpendJournalPartition(ctx, height); err != nil {
		return nil, err
	}

	err = withDeadlockRetry(ctx, "hold_losers", func() error {
		dbTx, err := s.pool.Begin(ctx)
		if err != nil {
			return errors.NewStorageError("[utxoset][MarkBlockSeen] begin the hold", err)
		}

		defer func() { _ = dbTx.Rollback(ctx) }()

		rows, err := s.lockIdentityRows(ctx, dbTx, losers)
		if err != nil {
			return errors.NewStorageError("[utxoset][MarkBlockSeen] lock the losers", err)
		}

		var parents, children [][]byte

		for _, row := range rows {
			if row.flags&FlagConflicting == 0 || len(row.inpoints) == 0 {
				continue
			}

			ip, err := subtree.NewTxInpointsFromBytes(row.inpoints)
			if err != nil {
				return errors.NewStorageError("[utxoset][MarkBlockSeen] decode inpoints %s", row.hash.String(), err)
			}

			for i := range ip.ParentTxHashes {
				parents, children = append(parents, ip.ParentTxHashes[i][:]), append(children, row.hash[:])
			}
		}

		if err := s.noteLosers(ctx, dbTx, height, parents, children); err != nil {
			return err
		}

		if err := dbTx.Commit(ctx); err != nil {
			return errors.NewStorageError("[utxoset][MarkBlockSeen] commit the hold", err)
		}

		gone = make(map[chainhash.Hash]struct{}, len(losers))
		for _, hash := range losers {
			gone[hash] = struct{}{}
		}

		for _, row := range rows {
			delete(gone, row.hash)
		}

		return nil
	})

	return gone, err
}

// identityRow is one identity row as lockIdentityRows reads it.
type identityRow struct {
	hash     chainhash.Hash
	flags    int16
	inpoints []byte
}

// lockIdentityRows locks the identity rows of hashes in (leaf, txid) order against a removal of any
// of them, and returns those it found.
func (s *Store) lockIdentityRows(ctx context.Context, q querier, hashes []chainhash.Hash) ([]identityRow, error) {
	var found []identityRow

	for _, group := range deleteLeafGroups(hashes) {
		txids := make([][]byte, 0, len(group.hashes))
		for i := range group.hashes {
			txids = append(txids, group.hashes[i][:])
		}

		rows, err := q.Query(ctx, inline(lockIdentityRowsSQL, lit{1, int64(group.leaf)}), txids)
		if err != nil {
			return nil, err
		}

		for rows.Next() {
			var (
				txid []byte
				row  identityRow
			)

			if err := rows.Scan(&txid, &row.flags, &row.inpoints); err != nil {
				rows.Close()

				return nil, err
			}

			copy(row.hash[:], txid)
			found = append(found, row)
		}

		rows.Close()

		if err := rows.Err(); err != nil {
			return nil, err
		}
	}

	return found, nil
}

// lockIdentityRowsSQL locks the identity rows of $2 in leaf $1 (inlined), in txid order.
const lockIdentityRowsSQL = `
SELECT i.txid, i.flags, i.tx_inpoints
  FROM tx_ident i
 WHERE i.leaf = $1::smallint AND i.txid = ANY ($2::bytea[])
 ORDER BY i.txid
   FOR NO KEY UPDATE`

// unwindHistoricalSQL counts the spends among $1 (packed keys) of parents $2 that the journal recorded
// for spender $3 at or below $4, inlined so the planner prunes every journal partition above it.
const unwindHistoricalSQL = `
SELECT count(*)
  FROM unnest($1::uuid[], $2::bytea[]) AS k(ukey, txid)
 WHERE EXISTS (SELECT 1 FROM spend_journal j
                WHERE j.ukey >= k.ukey AND j.ukey <= k.ukey AND j.txid = k.txid
                  AND j.spending_txid = $3::bytea
                  AND j.spent_height <= $4::int
               OFFSET 0)`

// DeleteCompleteAndUnspend deletes the transaction's record, when created, and restores the coins
// its spends took, in one database transaction, so a crash leaves both done or neither.
//
// With created true it refuses, with UnwindRefused, a transaction that is not locked, that carries
// FlagBlockSeen or FlagConflicting, that is mined, or one of whose outputs is spent.
//
// It first takes the transaction's advisory lock (lockTxids), which every create of the
// transaction takes before it writes, so no create of it can land between the delete and the
// restore, and none can see the record gone while the coins are still taken. The record cannot
// come back before the restore, so the read-backs the stepwise form needs (DeleteCompleteThenUnspend)
// have nothing to find here. Then it takes the identity and containment rows, as Delete does, and
// deletes; with created false it instead refuses while any identity row, containment row or output
// of the transaction exists, or while a spend to restore is historical (unwindHistoricalSpends). The
// restore follows. A restore that cannot account for every spend
// rolls the whole transaction back, leaving the record and the spends as they were.
func (s *Store) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, created bool) error {
	failed := utxo.UnwindAbsenceUnverified
	if created {
		failed = utxo.UnwindDeleteFailed
	}

	if hash == nil {
		return &utxo.UnwindError{Outcome: failed, Err: errors.NewProcessingError("[utxoset][DeleteCompleteAndUnspend] nil hash")}
	}

	req, err := newUnspendRequest(spends, false)
	if err != nil {
		return &utxo.UnwindError{Outcome: failed, Err: err}
	}

	var (
		refused, unowned, absent, commitFailed bool
		res                                    unspendResult
	)

	err = withDeadlockRetry(ctx, "delete and unspend", func() (err error) {
		refused, unowned, absent, commitFailed, res, err = s.deleteAndUnspendOnce(ctx, *hash, req, created)
		return err
	})

	switch {
	case err != nil && commitFailed:
		return &utxo.UnwindError{Outcome: commitFailedOutcome(created), Err: err}
	case err != nil && created:
		return &utxo.UnwindError{Outcome: utxo.UnwindDeleteFailed, DeleteErr: err, Err: err}
	case err != nil && absent:
		return &utxo.UnwindError{Outcome: utxo.UnwindUnspendFailed, Err: err}
	case err != nil:
		return &utxo.UnwindError{Outcome: utxo.UnwindAbsenceUnverified, Err: err}
	case refused:
		return &utxo.UnwindError{Outcome: utxo.UnwindRefused,
			Err: errors.NewProcessingError("[utxoset][DeleteCompleteAndUnspend][%s] refused: a block check marked it, a child spent an output, or it is no longer locked and unmined", hash)}
	case unowned:
		return &utxo.UnwindError{Outcome: utxo.UnwindUnownedRecord,
			Err: errors.NewProcessingError("[utxoset][DeleteCompleteAndUnspend][%s] record or historical spend present on the spend-only shape", hash)}
	}

	if res.repaired > 0 {
		unspendRepaired.Add(float64(res.repaired))
	}

	return nil
}

// unwindHistoricalSpends counts the spends of req that the journal recorded for hash at least half the
// retention below the store's height: the age rule's historical spends (utxo.IsHistoricalSpend). A
// spend-only call passes a replay of them, and at utxostore_laneMigration lanes the pruner retires a
// settled spender with nothing else of it left, so such a spend is usually a settled transaction's and
// the unwind leaves it spent. A spend this call wrote at an explicit block height that far behind is
// left spent too, since the journal does not say which call wrote it. Aerospike and Sql refuse a
// replay at the spend (error 78) when the recorded spend is at least half the retention below the
// incoming call's height, so a replay at a current height never reaches their unwind; one passed
// an old explicit height can.
func (s *Store) unwindHistoricalSpends(ctx context.Context, dbTx pgx.Tx, hash chainhash.Hash, req unspendRequest) (int64, error) {
	age := utxo.HistoricalSpendAge(s.replayRetention())

	height := s.GetBlockHeight()
	if len(req.ukeys) == 0 || height < age {
		return 0, nil
	}

	var n int64

	if err := dbTx.QueryRow(ctx, inline(unwindHistoricalSQL, lit{4, int64(height - age)}), req.ukeys, req.ptxids, hash[:]).Scan(&n); err != nil {
		return 0, errors.NewStorageError("[utxoset][DeleteCompleteAndUnspend] historical spends", err)
	}

	return n, nil
}

// commitFailedOutcome names a failed commit of the unwind: the delete, or the absence it rests on,
// and the restore may or may not have committed.
func commitFailedOutcome(created bool) utxo.UnwindOutcome {
	if created {
		return utxo.UnwindDeleteUnverified
	}

	return utxo.UnwindAbsenceUnverified
}

// unwindCommit commits the unwind's database transaction; a test swaps it to make the commit fail.
var unwindCommit = func(ctx context.Context, dbTx pgx.Tx) error { return dbTx.Commit(ctx) }

// deleteAndUnspendOnce is one attempt of DeleteCompleteAndUnspend. refused reports a created call the
// record does not allow, and unowned a spend-only call refused because the store holds something of
// the transaction; nothing is written then. absent
// reports a spend-only call that read the store holding nothing of the transaction, so a later
// failure is the restore's. commitFailed reports a failed commit, whose outcome is unknown.
func (s *Store) deleteAndUnspendOnce(ctx context.Context, hash chainhash.Hash, req unspendRequest, created bool) (refused, unowned, absent, commitFailed bool, res unspendResult, err error) {
	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, false, false, false, res, errors.NewStorageError("[utxoset][DeleteCompleteAndUnspend] begin", err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	if err = s.lockTxids(ctx, dbTx, [][]byte{hash[:]}); err != nil {
		return false, false, false, false, res, err
	}

	leaf := LeafFor(hash[:])

	if created {
		if refused, err = unwindRefusedIn(ctx, dbTx, hash); err != nil || refused {
			return refused, false, false, false, res, err
		}

		if err = s.deleteIn(ctx, dbTx, []chainhash.Hash{hash}); err != nil {
			return false, false, false, false, res, err
		}
	} else {
		var held int64

		if err = dbTx.QueryRow(ctx, inline(unwindPresenceSQL, lit{1, int64(leaf)}, lit{5, int64(s.claimFloor())}),
			hash[:], Pack(hash[:], 0), Pack(hash[:], ^uint32(0))).Scan(&held); err != nil {
			return false, false, false, false, res, errors.NewStorageError("[utxoset][DeleteCompleteAndUnspend] presence", err)
		}

		if held == 0 {
			if held, err = s.unwindHistoricalSpends(ctx, dbTx, hash, req); err != nil {
				return false, false, false, false, res, err
			}
		}

		if held > 0 {
			return false, true, false, false, res, nil
		}

		absent = true
	}

	if len(req.ukeys) > 0 {
		if res, err = s.restoreIn(ctx, dbTx, req); err != nil {
			return false, false, absent, false, res, err
		}

		if res.restored+res.alreadyLive+res.otherOwner != res.requested {
			return false, false, absent, false, res, errors.NewProcessingError("[utxoset][DeleteCompleteAndUnspend] restore failed, so the delete rolled back with it: restored %d, already live %d, owned by another spender %d, of %d requested; the rest are beyond journal retention",
				res.restored, res.alreadyLive, res.otherOwner, res.requested)
		}
	}

	if err = unwindCommit(ctx, dbTx); err != nil {
		return false, false, absent, true, res, errors.NewStorageError("[utxoset][DeleteCompleteAndUnspend] commit", err)
	}

	return false, false, absent, false, res, nil
}

// unwindRefusedIn takes the rows of one created transaction in the caller's database transaction and
// reports whether the unwind must leave it: no identity row, no longer locked, marked by a block
// check, conflicting, mined, or with a spent output. The rows stay locked until the caller's
// transaction ends.
func unwindRefusedIn(ctx context.Context, dbTx pgx.Tx, hash chainhash.Hash) (bool, error) {
	leaf := LeafFor(hash[:])

	var (
		flags *int16
		mined int64
	)

	if err := dbTx.QueryRow(ctx, inline(unwindLockSQL, lit{1, int64(leaf)}), hash[:]).Scan(&flags, &mined); err != nil {
		return false, errors.NewStorageError("[utxoset][DeleteCompleteAndUnspend] lock", err)
	}

	if flags == nil || *flags&FlagLocked == 0 || *flags&(FlagBlockSeen|FlagConflicting) != 0 || mined > 0 {
		return true, nil
	}

	lo, hi := Pack(hash[:], 0), Pack(hash[:], ^uint32(0))

	if _, err := dbTx.Exec(ctx, inline(unwindOutputsSQL, lit{1, int64(leaf)}), lo, hi, hash[:]); err != nil {
		return false, errors.NewStorageError("[utxoset][DeleteCompleteAndUnspend] outputs", err)
	}

	var spent bool

	if err := dbTx.QueryRow(ctx, unwindSpentSQL, lo, hi, hash[:]).Scan(&spent); err != nil {
		return false, errors.NewStorageError("[utxoset][DeleteCompleteAndUnspend] spent outputs", err)
	}

	return spent, nil
}
