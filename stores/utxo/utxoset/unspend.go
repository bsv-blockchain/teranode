package utxoset

import (
	"context"
	"math"
	"strings"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/jackc/pgx/v5"
)

// unspendSQL restores UTXOs from the journal and CONSUMES the journal rows doing it.
//
// The journal row IS the authorisation. Deleting it as part of the restore makes the
// operation single-use: a second Unspend of the same outpoint finds no journal row to
// consume. That is what keeps invariant 5 intact -- the restore is authorised by the
// presence of a durable row, not by a counter that could drift. A counter drift is
// exactly what once stamped a live transaction and cascade-deleted it into a
// TX_NOT_FOUND wedge.
//
// A second call on an outpoint the first call already restored must be a no-op success,
// not an error -- BlockAssembler's conflict-intent WAL replay (stores/utxo/process_conflicting.go)
// depends on Unspend tolerating exactly this: a crash between a successful Unspend and the
// completion record for its intent means replay calls Unspend again on UTXOs it already
// restored. The journal being single-use means that second call's DELETE matches nothing,
// which by itself is indistinguishable from the UTXO being genuinely unrestorable (its
// journal partition already reclaimed, or the outpoint re-spent by someone else since). The
// third output column resolves the ambiguity: it counts, from the state as it stood BEFORE this
// statement touched anything (every CTE here reads that same pre-statement snapshot,
// including live_before, so a key this call itself restores is not double-counted), how
// many requested keys already had a live UTXO at that ukey+txid. A key can be in `taken`
// (journal row existed and was consumed) or already live before the call, never both -- a
// UTXO cannot be simultaneously spent-and-journaled and live -- so restored+alreadyLive
// partitions the requested set cleanly between "this call did the work", "someone already
// did", and "genuinely gone". The check deliberately ignores which spender's undo made the
// UTXO live: the UTXO is unspent either way, so a replayed Unspend naming a different (or
// stale) spending_txid than whatever actually restored it is still the correct no-op --
// ownership only gates the journal consume, never the already-live short-circuit.
//
// Three predicates on the journal delete, each load-bearing:
//
//	j.ukey = i.ukey            locates candidates -- and is the journal's only index
//	j.txid = i.ptxid           full 32 bytes: the ukey is a non-unique 96-bit prefix and
//	                           can never establish identity on its own
//	j.spending_txid = i.stxid  THE OWNERSHIP TOKEN. A restore must name the spender that
//	                           actually took the UTXO. A stale reorg record whose output
//	                           has since been re-spent by a DIFFERENT transaction matches
//	                           nothing and is a no-op, rather than resurrecting a UTXO
//	                           that now belongs to someone else.
//
// The NOT EXISTS guard is belt-and-braces: with a non-unique key a concurrent re-create
// could otherwise produce a duplicate live row for one outpoint, which is counterfeit.
//
// It does not cover two journal rows for the same spend. The pruner's carry no longer makes
// them, because it moves the row rather than copying it (copyForwardSQL), but a database
// upgraded from a build whose carry was a copy can hold the original and its copy until the
// next pass over the leaf heals it, and both match all three predicates. Both are consumed,
// which is right, since a copy left behind would be a second authorisation. But the guard reads
// the pre-statement snapshot, in which the UTXO is absent for both, so both used to insert and
// one spent output came back as two live ones. The `one` CTE collapses them to one row per UTXO
// first.
//
// $4 carries the flags to OR in, so a caller asking for flagAsLocked gets the UTXO back
// already locked rather than briefly spendable. IT REACHES BOTH OUTCOMES, the UTXO this call
// restores and the UTXO it found already live, and the second arm was missing.
//
// "Restore these UTXOs AND hold them" is one instruction, and the hold is what stops anyone
// else spending a contested parent while conflict resolution decides which child gets it. ORing
// the flag only into the rows the INSERT produced meant a parent whose UTXO was already live
// came back unheld -- which is exactly the parent SetConflicting now names, and exactly the
// state a crash between the unspend and the lock leaves behind. That parent stayed spendable
// for the whole of the resolution and then had the driver's closing SetLocked(false) applied to
// it anyway, dropping any unrelated lock it happened to carry. The sql reference locks the
// transaction row unconditionally, which is why it has never had this gap.
//
// The locking arm is gated on $4 being non-zero, so an ordinary reorg restore, which asks for no
// hold, issues no update. It matches the live UTXO by its exact (leaf, ukey) with the full
// 32-byte txid rechecked -- the packed-key bound schema.go requires of every by-txid UTXO
// access -- and it cannot collide with the INSERT above: every CTE here reads the same
// pre-statement snapshot, so the rows this arm can see are precisely the ones `restored`
// excluded itself from touching.
//
// THE CONFLICTING BIT IS READ AT RESTORE TIME, never copied off the journal row. The row holds
// the flags the UTXO had when it was spent, and SetConflicting cannot reach it: it flags a
// transaction's LIVE UTXOs, and a spent one is not live. So for P -> A -> B with A and B both
// losing, A's output taken by B comes back from B's journal row carrying whatever A was when B
// spent it, normally not conflicting, and the driver's closing SetLocked(false) then left it
// spendable while A was still a loser. The other direction is the same fault: a UTXO spent
// through IgnoreConflicting while its transaction was conflicting, restored after the mark was
// cleared, came back refused. $7 is FlagConflicting, and the `cf` LATERAL asks the identity row
// and every containment row from the dropped floor up, the same three places SetConflicting
// writes, whether the transaction is conflicting now. A transaction found in none of them keeps
// the journal's bit, which is what this did before: nothing can mark it, since SetConflicting
// refuses a transaction it does not hold.
//
// The locked bit is derived the same way, and it has to be: the journal row records the lock
// the UTXO had when it was spent, and block validation spends a locked parent through
// IgnoreLocked, so a child mined in the same block as its parent journals the parent's lock.
// Copied back, a coin restored after the parent was unlocked came back locked, and nothing
// clears a lock on a transaction already released, so the coin could never be spent again. In
// aerospike the lock belongs to the transaction's record, so a restored UTXO always carries the
// transaction's lock as it is now. $9 is FlagLocked. Only the identity row and containment rows
// at or above the lookup floor ($8) are asked, because SetLocked leaves containment rows below
// it stale. A transaction found in none of them is mined deeper than any lock outlives, so its
// restored UTXO comes back unlocked. $4 is still added on top, for a caller that asks for the
// restore to be locked.
//
// THE ROWS THE LOCK IS READ FROM ARE SHARE-LOCKED, each arm in a derived table of its own
// because a locking clause cannot sit on the UNION. Without the locks a SetLocked running beside
// the restore could give the coin a lock its transaction no longer has, in either order.
// SetLocked updates the transaction's rows in one statement and its UTXOs in a later one, and
// under READ COMMITTED each statement sees only what had committed when it began. A SetLocked
// that had updated the rows but not committed was invisible here, so the coin took the old lock,
// and its UTXO update had already run and missed the coin. A restore that had read the rows but
// not committed was invisible to SetLocked's UTXO update in the same way. With FOR SHARE the
// restore waits for an uncommitted change to those rows and reads the new value, and a SetLocked
// that comes second waits on the share lock, so its UTXO update starts after the restore commits
// and finds the coin. It must be FOR SHARE: FOR KEY SHARE does not conflict with an update that
// changes only flags. A transaction found in neither table has no lock for SetLocked to change,
// because SetLocked keeps the transaction's lock on those same rows. A share lock writes nothing
// to the row's data, but it does set the row's locker, which dirties its page, so every restore
// pays that on each row it reads the lock from.
//
// The containment arm locks from the dropped floor ($5), wider than the lookup floor ($8) the
// lock bit is read from, because the conflicting bit is read from the dropped floor up and
// SetConflicting writes every containment row of the transaction, whatever its height. A row
// between the floors read without the lock would show its bit from before a SetConflicting the
// restore had waited out on another row, the same race the lock bit had. The share lock covers the
// other order too: a SetConflicting that starts after the restore waits on it in its row flips,
// and its UTXO update, a later statement, then finds the restored coin.
//
// The restored UTXO's pair is the copy's own, verbatim, whenever it is non-zero: a non-zero
// pair was final when it was copied and stays final. A copy at (0,0) is the REPAIR's case. The
// UTXO was spent while still unstamped, and if its partition has since been stamped, the stamp
// found no live UTXO to write onto and has deleted the identity row, so nothing would ever
// come back for it. The repair reads the copy's containment rows below the stamp fence ($6),
// at or above the dropped floor ($5). Below the fence every row left names a winner, because
// the stamp deleted the losers in the same transaction that raised the fence, so exactly one
// row means its pair is written onto the restored UTXO here, with no chain access. No row and
// an identity row means the transaction is unmined, or its partition is not yet stamped: (0,0) is
// kept and the stamp will reach it through the identity row. No row and no identity row, or
// more than one row, are the two failures the wrapper turns into a rolled-back storage error.
// The fence itself is read after the shared fence lock, in the same transaction, so it cannot
// move under this statement. Both floors are scalars, so the planner reads only the partitions
// between them.
const unspendSQL = `
WITH items AS (
    SELECT * FROM unnest($1::uuid[], $2::bytea[], $3::bytea[]) AS t(ukey, ptxid, stxid)
),
taken AS (
    DELETE FROM spend_journal j USING items i
     WHERE j.ukey         >= i.ukey AND j.ukey <= i.ukey
       AND j.txid          = i.ptxid
       AND j.spending_txid = i.stxid
    RETURNING j.ukey, j.txid, j.satoshis, j.script, j.created_height,
              j.spendable_from, j.flags, j.hash_override, j.mined_height, j.block_id
),
one AS (
    -- One row per UTXO, whatever the journal held. Two rows for one spend is what a build
    -- whose carry was a copy left between its copy and its drop, until the next pass heals
    -- it, so both match and both are consumed above. The NOT EXISTS below cannot
    -- collapse them, because it reads the same pre-statement snapshot for both. A filled-in
    -- pair beats an unfilled one, which is the only way the two can differ.
    SELECT DISTINCT ON (t.ukey, t.txid) t.*
      FROM taken t
     ORDER BY t.ukey, t.txid, t.mined_height DESC
),
won AS (
    -- Carry the repair result with each output so the insert and verdicts share one probe,
    -- without joining two statement-built sets once for every output.
    SELECT t.*, c.n, c.mined_height AS repair_height, c.block_id AS repair_block_id,
           CASE WHEN t.mined_height = 0 THEN EXISTS (SELECT 1 FROM tx_ident i
                    WHERE i.leaf = (get_byte(t.txid, 0) & 7)::smallint
                      AND i.txid = t.txid) ELSE false END AS has_ident
      FROM one t
     CROSS JOIN LATERAL (
       SELECT count(*) AS n, min(m.mined_height) AS mined_height, min(m.block_id) AS block_id
         FROM tx_mined m
        WHERE m.txid = t.txid
          AND t.mined_height = 0
          AND m.mined_height >= $5::int
          AND m.mined_height <  $6::int
       OFFSET 0
     ) AS c
),
restored AS (
    INSERT INTO utxo (leaf, txid, ukey, satoshis, script, created_height,
                      spendable_from, flags, hash_override, mined_height, block_id)
    SELECT (get_byte(t.txid, 0) & 7)::smallint, t.txid, t.ukey, t.satoshis, t.script,
           t.created_height, t.spendable_from,
           (CASE WHEN cf.known
                 THEN (t.flags & ~$7::smallint)
                      | CASE WHEN cf.conflicting THEN $7::smallint ELSE 0::smallint END
                 ELSE t.flags END & ~$9::smallint)
           | CASE WHEN cf.locked THEN $9::smallint ELSE 0::smallint END
           | $4::smallint,
           t.hash_override,
           CASE WHEN t.mined_height > 0 THEN t.mined_height
                WHEN t.n = 1 THEN t.repair_height ELSE 0 END,
           CASE WHEN t.mined_height > 0 THEN t.block_id
                WHEN t.n = 1 THEN t.repair_block_id ELSE 0 END
      FROM won t
     CROSS JOIN LATERAL (
       SELECT count(*) > 0 AS known, coalesce(bool_or((x.flags & $7::smallint) <> 0), false) AS conflicting,
              coalesce(bool_or((x.flags & $9::smallint) <> 0 AND x.h >= $8::int), false) AS locked
         FROM (SELECT a.flags, a.h FROM (
                 SELECT i.flags, 2147483647 AS h FROM tx_ident i
                  WHERE i.leaf = (get_byte(t.txid, 0) & 7)::smallint
                    AND i.txid = t.txid
                    FOR SHARE OF i) AS a
               UNION ALL
               SELECT b.flags, b.h FROM (
                 SELECT m.flags, m.mined_height AS h FROM tx_mined m
                  WHERE m.txid = t.txid
                    AND m.mined_height >= $5::int
                    FOR SHARE OF m) AS b) AS x
       OFFSET 0
     ) AS cf
     WHERE NOT EXISTS (
           SELECT 1 FROM utxo u
            WHERE u.leaf = (get_byte(t.txid, 0) & 7)::smallint
              AND u.ukey >= t.ukey AND u.ukey <= t.ukey
              AND u.txid = t.txid
           OFFSET 0)
    RETURNING ukey
),
live_before AS (
    -- Requested keys that already had a live UTXO before this statement touched
    -- anything -- a prior Unspend's work, or a UTXO nobody ever spent, seen here
    -- because every CTE in one WITH query reads the same pre-statement snapshot
    -- regardless of execution order. Ownership (stxid) is deliberately not checked:
    -- the UTXO is unspent either way, so it does not matter whose undo put it there.
    --
    -- The keys drive a LATERAL with an OFFSET 0 fence, the shape stampUTXOsSQL uses
    -- and for the identical reason. Written as a plain WHERE EXISTS subquery,
    -- the planner hashes the whole UTXO table against the keys: measured on this
    -- schema at 40,000 UTXOs across all eight partitions with 500 keys, a Hash Semi
    -- Join over a Seq Scan of every one of utxo_p0..p7. LIMIT 1 keeps one row per
    -- requested key, so the count below still partitions the request cleanly.
    SELECT c.leaf, c.ukey, k.ptxid
      FROM unnest($1::uuid[], $2::bytea[]) AS k(ukey, ptxid)
     CROSS JOIN LATERAL (
       SELECT u.leaf, u.ukey
         FROM utxo u
        WHERE u.leaf = (get_byte(k.ptxid, 0) & 7)::smallint
          AND u.ukey = k.ukey
          AND u.txid = k.ptxid
        LIMIT 1 OFFSET 0
     ) AS c
),
held AS (
    -- The hold on the UTXOs this call did not have to restore. Same instruction, same flags,
    -- other outcome. No-op when the caller asked for no flags.
    --
    -- It matches on the exact (leaf, ukey) the fenced read above returned, which is the other
    -- half of stampUTXOsSQL's shape: the read finds the rows by index and the update names
    -- them, rather than the update searching for them itself.
    UPDATE utxo u
       SET flags = u.flags | $4::smallint
      FROM live_before b
     WHERE $4::smallint <> 0
       AND u.leaf = b.leaf
       AND u.ukey >= b.ukey AND u.ukey <= b.ukey
       AND u.txid = b.ptxid
),
other_owner AS (
    -- Requested keys whose UTXO a DIFFERENT transaction took: the journal holds a row for it
    -- under another spender and none under this one. The record names a spender that does not
    -- own the UTXO, so there is nothing for it to restore. Same snapshot as the other CTEs, and
    -- the same LATERAL with an OFFSET 0 fence as live_before, so each key is one index probe on
    -- the journal's ukey rather than a hash over the journal.
    SELECT k.ukey
      FROM unnest($1::uuid[], $2::bytea[], $3::bytea[]) AS k(ukey, ptxid, stxid)
     CROSS JOIN LATERAL (
       SELECT coalesce(bool_or(j.spending_txid = k.stxid), false) AS mine, count(*) AS n
         FROM spend_journal j
        WHERE j.ukey = k.ukey AND j.txid = k.ptxid
       OFFSET 0
     ) AS c
     WHERE c.n > 0 AND NOT c.mine
)
SELECT (SELECT count(*) FROM restored),
       (SELECT count(*) FROM items),
       (SELECT count(*) FROM live_before),
       (SELECT count(*) FROM other_owner),
       (SELECT count(*) FROM won WHERE mined_height = 0 AND n = 1),
       (SELECT count(*) FROM won WHERE mined_height = 0 AND n = 0 AND NOT has_ident),
       (SELECT count(*) FROM won WHERE mined_height = 0 AND n > 1),
       (SELECT string_agg(encode(txid, 'hex'), ',')
          FROM (SELECT DISTINCT txid FROM won WHERE mined_height = 0 AND ((n = 0 AND NOT has_ident) OR n > 1) LIMIT 10) AS bad)`

// Unspend restores previously spent UTXOs from the spend journal.
//
// Used by reorg handling and by conflicting-transaction resolution. Note that a plain
// block disconnect does NOT come through here: a transaction in a disconnected block is
// still valid and returns to assembly unmined, so its spends must STAY -- restoring them
// would create a UTXO that a still-live transaction is already spending.
//
// Nothing in the store bounds how long the restore waits for the rows it share-locks; the
// caller's context does. A writer holding them, a mine of a whole batch until it commits or a
// deadlock until PostgreSQL detects it, can run a short deadline out. A deadline that cuts the wait
// returns a storage error and rolls the attempt back whole: no UTXO of the call is restored and
// every undo record it would have consumed is still there, so a later Unspend of the same spends
// can restore them. A deadline that runs out during the commit leaves the outcome unknown. The
// validator's shed unwind is the caller with a short deadline (validator_shedUnwindTimeout).
func (s *Store) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) error {
	req, err := newUnspendRequest(spends, len(flagAsLocked) > 0 && flagAsLocked[0])
	if err != nil || len(req.ukeys) == 0 {
		return err
	}

	// The restore share-locks the identity and containment rows it reads the lock from, and other
	// writers lock those rows in another order, so PostgreSQL can stop the restore as a deadlock:
	// a SetLocked or a mine naming several of the same transactions, an un-mine even on one
	// shared transaction (unMine deletes containment rows before it updates the identity rows),
	// and a Delete of the restored coin's transaction (it takes the identity rows before the
	// undo records).
	// SetConflicting, MarkTransactionsOnLongestChain and the stamp also write those rows, and can
	// cross the restore when they name several of its transactions. The attempt is one transaction
	// that rolls back whole, so it runs again from the start, as SetLocked, the mine, the un-mine,
	// SetConflicting and Delete do; MarkTransactionsOnLongestChain and the stamp do not retry and
	// hand the deadlock to their caller. Each crossing costs at least PostgreSQL's
	// deadlock_timeout, a second by default, before the retry, and the shared fence lock is held
	// for all of it.
	var res unspendResult

	if err := withDeadlockRetry(ctx, "unspend", func() (err error) {
		res, err = s.unspendOnce(ctx, req)
		return err
	}); err != nil {
		return err
	}

	if res.repaired > 0 {
		unspendRepaired.Add(float64(res.repaired))
	}

	if res.restored+res.alreadyLive+res.otherOwner != res.requested {
		// Silence here would be the dangerous outcome: a reorg that believes it has
		// restored UTXOs which are in fact still missing leaves the UTXO set wrong and
		// consensus-divergent, with nothing to indicate it. Either every requested UTXO
		// is now accounted for -- restored by this call or already live from an earlier
		// one -- or the caller must know it is not.
		//
		// The cause is a journal partition already reclaimed: the spend is older than
		// retention, so nothing records the UTXO at all. A spender mismatch is not part of
		// it: when the journal shows a DIFFERENT transaction took the UTXO (otherOwner), the
		// record is not the owner's, the UTXO is accounted for as spent by its owner, and
		// the restore is a no-op, as on the sql and aerospike stores. A conflict rollback
		// depends on that: it unspends every winner spend it planned, including those the
		// winner never made because the run stopped first. alreadyLive covers the other benign
		// cause -- a replayed Unspend on a UTXO a previous call already restored, or one
		// nobody ever spent -- so it is never itself part of what is missing here. Those
		// UTXOs are a full success rather than a tolerated miss: with flagAsLocked the
		// `held` arm above has just put the hold on them, so the caller gets the UTXO
		// unspent and held, which is the whole instruction.
		//
		// The other cause is a deleted parent, whose outputs' undo rows Delete removed. When every
		// missing spend is proven to be of one, the answer is not found, which the tolerant unspend
		// helpers skip.
		if err := s.deletedParentError(ctx, req); err != nil {
			return err
		}

		return errors.NewProcessingError("[utxoset][Unspend] restored %d, already live %d, owned by another spender %d, of %d requested; the rest are beyond journal retention",
			res.restored, res.alreadyLive, res.otherOwner, res.requested)
	}

	return nil
}

// missingSpendsSQL names, of the spends an Unspend asked for, those nothing records: no live UTXO at
// the outpoint and no undo row of it under any spender.
const missingSpendsSQL = `
SELECT k.ptxid, k.stxid
  FROM unnest($1::uuid[], $2::bytea[], $3::bytea[]) AS k(ukey, ptxid, stxid)
  LEFT JOIN LATERAL (
    SELECT 1 AS found FROM utxo u
     WHERE u.leaf = (get_byte(k.ptxid, 0) & 7)::smallint AND u.ukey = k.ukey AND u.txid = k.ptxid
     LIMIT 1 OFFSET 0 ) AS live ON true
  LEFT JOIN LATERAL (
    SELECT 1 AS found FROM spend_journal j
     WHERE j.ukey = k.ukey AND j.txid = k.ptxid
     LIMIT 1 OFFSET 0 ) AS undo ON true
 WHERE live.found IS NULL AND undo.found IS NULL`

// unexpiredSpendersSQL names those of these spenders whose undo rows a partition drop cannot have
// taken: one waiting to be mined with its inputs recorded, whose rows every drop carries forward
// (unminedInpointsSQL), or one created at or above $2, which is neither before the oldest journal
// partition (see recentlyMinedInpointsSQL) nor at or below the highest checkpoint. It relies on the
// spender having been waiting, or mined inside the journal's retention, at every partition drop, so it
// does not cover a spender un-mined by a reorg deeper than that retention.
const unexpiredSpendersSQL = `
SELECT k.stxid
  FROM unnest($1::bytea[]) AS k(stxid)
  LEFT JOIN LATERAL (
    SELECT i.off_chain_since IS NOT NULL AND length(i.tx_inpoints) > 0 AS waiting, i.created_height
      FROM tx_ident i
     WHERE i.leaf = (get_byte(k.stxid, 0) & 7)::smallint AND i.txid = k.stxid
    OFFSET 0 ) AS ident ON true
  LEFT JOIN LATERAL (
    SELECT min(m.created_height) AS created_height FROM tx_mined m
     WHERE m.txid = k.stxid
    OFFSET 0 ) AS mined ON true
 WHERE ident.waiting OR least(ident.created_height, mined.created_height) >= $2::int`

// maxDeletedParentsNamed is how many parents deletedParentError names.
const maxDeletedParentsNamed = 5

// deletedParentError is errors.ErrTxNotFound when every spend of req that nothing records is proven
// to be of a deleted parent. It is nil when that is not proven, and a storage error when a read fails.
//
// Proven needs both: the store holds nothing on the parent, and the spender's undo row cannot have
// expired. The first alone is not enough, because a parent mined long ago and fully spent is unknown
// too, and a caller told it was deleted would delete the spender.
func (s *Store) deletedParentError(ctx context.Context, req unspendRequest) error {
	rows, err := s.pool.Query(ctx, missingSpendsSQL, req.ukeys, req.ptxids, req.stxids)
	if err != nil {
		return errors.NewStorageError("[utxoset][Unspend] read the missing spends", err)
	}

	defer rows.Close()

	var (
		parents      []chainhash.Hash
		spenders     [][]byte
		seenParents  = make(map[chainhash.Hash]struct{})
		seenSpenders = make(map[chainhash.Hash]struct{})
	)

	for rows.Next() {
		var ptxid, stxid []byte

		if err := rows.Scan(&ptxid, &stxid); err != nil {
			return errors.NewStorageError("[utxoset][Unspend] scan a missing spend", err)
		}

		parent, spender := chainhash.Hash(ptxid), chainhash.Hash(stxid)

		if _, ok := seenParents[parent]; !ok {
			seenParents[parent] = struct{}{}
			parents = append(parents, parent)
		}

		if _, ok := seenSpenders[spender]; !ok {
			seenSpenders[spender] = struct{}{}
			spenders = append(spenders, stxid)
		}
	}

	if err := rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset][Unspend] read the missing spends", err)
	}

	if len(parents) == 0 {
		return nil
	}

	held, err := s.lookupMany(ctx, parents, false, true)
	if err != nil {
		return errors.NewStorageError("[utxoset][Unspend] look up the parents of the missing spends", err)
	}

	if len(held.found) > 0 || len(held.failed) > 0 {
		return nil
	}

	// Read from the database after the restore failed: another process may have dropped partitions.
	start, ok, err := s.oldestReadableUndoStart(ctx)
	if err != nil {
		return err
	}

	if !ok {
		start = math.MaxInt32
	}

	// The netted write, which runs only at or below the highest checkpoint, writes no undo rows, so a
	// created_height there proves nothing.
	start = max(start, model.HighestCheckpointHeight(s.checkpoints)+1)

	unexpired, err := s.pool.Query(ctx, unexpiredSpendersSQL, spenders, int32(start)) //nolint:gosec // heights fit int32
	if err != nil {
		return errors.NewStorageError("[utxoset][Unspend] read the spenders of the missing spends", err)
	}

	defer unexpired.Close()

	proven := 0

	for unexpired.Next() {
		proven++
	}

	if err := unexpired.Err(); err != nil {
		return errors.NewStorageError("[utxoset][Unspend] read the spenders of the missing spends", err)
	}

	if proven != len(spenders) {
		return nil
	}

	names := make([]string, 0, maxDeletedParentsNamed)
	for _, parent := range parents[:min(len(parents), maxDeletedParentsNamed)] {
		names = append(names, parent.String())
	}

	return errors.NewTxNotFoundError("[utxoset][Unspend] %d parents of the spends to restore were deleted: %s",
		len(parents), strings.Join(names, ", "))
}

// oldestReadableUndoStart is the first height of the oldest spend_journal partition a new statement
// reads through the table, and false when there is none. It leaves out a partition pending detach,
// which oldestUndoPartitionStart counts.
func (s *Store) oldestReadableUndoStart(ctx context.Context) (uint32, bool, error) {
	leaves, err := s.listPartitionLeaves(ctx, "spend_journal")
	if err != nil {
		return 0, false, err
	}

	var (
		start uint32
		found bool
	)

	for _, l := range leaves {
		if !l.attached || l.detachPending {
			continue
		}

		if first := l.leaf * s.widths.SpendJournal; !found || first < start {
			start, found = first, true
		}
	}

	return start, found, nil
}

// unspendOnce is one attempt of Unspend, in one database transaction of three statements: the
// shared fence lock first and on its own, because whether a restored pair is (0,0) is not known
// until the undo row has been read; the fence, read after the lock so it cannot move under the
// restore; then the restore.
func (s *Store) unspendOnce(ctx context.Context, req unspendRequest) (unspendResult, error) {
	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return unspendResult{}, errors.NewStorageError("[utxoset][Unspend] begin", err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	res, err := s.restoreIn(ctx, dbTx, req)
	if err != nil {
		return unspendResult{}, err
	}

	if err := dbTx.Commit(ctx); err != nil {
		return unspendResult{}, errors.NewStorageError("[utxoset][Unspend] commit", err)
	}

	return res, nil
}

// unspendLaneSQL is unspendSQL on a database with lane_position on utxo and spend_journal
// (Store.laneCoinColumn): the restored UTXO takes back the lane position its journal row kept, the
// position of the transaction that created the output.
var unspendLaneSQL = laneStatement(unspendSQL,
	"j.spendable_from, j.flags, j.hash_override, j.mined_height, j.block_id\n),", "j.spendable_from, j.flags, j.hash_override, j.mined_height, j.block_id, j.lane_position\n),",
	"spendable_from, flags, hash_override, mined_height, block_id)\n    SELECT (get_byte", "spendable_from, flags, hash_override, mined_height, block_id, lane_position)\n    SELECT (get_byte",
	"WHEN t.n = 1 THEN t.repair_block_id ELSE 0 END\n      FROM won t", "WHEN t.n = 1 THEN t.repair_block_id ELSE 0 END,\n           t.lane_position\n      FROM won t",
)

var _ utxo.OutpointUnspender = (*Store)(nil)

// UnspendsByOutpoint implements utxo.OutpointUnspender: a restore is located by outpoint and spender
// (newUnspendRequest), and the UTXO hash is not read.
func (s *Store) UnspendsByOutpoint() bool { return true }

// unspendRequest is an Unspend call's arguments in the shape unspendSQL binds them.
type unspendRequest struct {
	ukeys      [][16]byte
	ptxids     [][]byte
	stxids     [][]byte
	extraFlags int16
}

func newUnspendRequest(spends []*utxo.Spend, flagAsLocked bool) (unspendRequest, error) {
	req := unspendRequest{
		ukeys:  make([][16]byte, 0, len(spends)),
		ptxids: make([][]byte, 0, len(spends)),
		stxids: make([][]byte, 0, len(spends)),
	}

	if flagAsLocked {
		req.extraFlags |= FlagLocked
	}

	for _, sp := range spends {
		if sp == nil || sp.TxID == nil {
			continue
		}

		if sp.SpendingData == nil || sp.SpendingData.TxID == nil {
			// Without the spender there is no ownership token, and restoring on the
			// outpoint alone could resurrect a UTXO a different transaction now owns.
			// Refuse rather than guess.
			return unspendRequest{}, errors.NewProcessingError("[utxoset][Unspend] %s:%d has no SpendingData; the spender is required as the restore ownership token",
				sp.TxID.String(), sp.Vout)
		}

		req.ukeys = append(req.ukeys, Pack(sp.TxID[:], sp.Vout))
		req.ptxids = append(req.ptxids, sp.TxID[:])
		req.stxids = append(req.stxids, sp.SpendingData.TxID[:])
	}

	return req, nil
}

// unspendResult is what unspendSQL counted.
type unspendResult struct {
	restored, requested, alreadyLive int
	otherOwner                       int
	repaired                         int
}

// restoreIn takes the shared fence lock and runs the restore inside the caller's transaction,
// which commits it. A UTXO it cannot give a pair to fails the call here, before the commit.
func (s *Store) restoreIn(ctx context.Context, dbTx pgx.Tx, req unspendRequest) (unspendResult, error) {
	fence, err := s.takeFenceShared(ctx, dbTx)
	if err != nil {
		return unspendResult{}, err
	}

	var (
		res                 unspendResult
		noSource, ambiguous int
		offending           *string
	)

	stmt := unspendSQL
	if s.laneCoinColumn {
		stmt = unspendLaneSQL
	}

	// The dropped floor, the stamp fence and the lookup floor bound the tx_mined partitions the
	// statement reads, so they are written into its text (inline).
	stmt = inline(stmt, lit{5, int64(fence.droppedFloor)}, lit{6, int64(fence.fence)}, lit{8, int64(s.lookupFloor())})

	if err := dbTx.QueryRow(ctx, stmt, req.ukeys, req.ptxids, req.stxids, req.extraFlags,
		FlagConflicting, FlagLocked). //nolint:gosec // heights fit int32
		Scan(&res.restored, &res.requested, &res.alreadyLive, &res.otherOwner, &res.repaired, &noSource, &ambiguous, &offending); err != nil {
		return unspendResult{}, errors.NewStorageError("[utxoset][Unspend] restore", err)
	}

	// At utxostore_laneMigration lanes a UTXO restored at (0,0) with no containment row and no
	// identity row is a settled transaction's, which nothing stamps and the lookup answers with no
	// block (readUTXOFacts), so it is restored as it is.
	if s.stopsMinedWrites() {
		noSource = 0
	}

	// One bad UTXO fails the whole call, before the commit, so no UTXO of the call is restored
	// and no undo copy is consumed. The accounting check in Unspend runs after the commit and so
	// does NOT behave this way: what it reports missing was never restored, and what was
	// restored stays restored.
	if noSource > 0 || ambiguous > 0 {
		names := ""
		if offending != nil {
			names = *offending
		}

		if noSource > 0 {
			unspendRepairNoSource.Inc()

			return unspendResult{}, errors.NewStorageError("[utxoset][Unspend] %d UTXOs restored at (0,0) have no containment row below the stamp fence %d and no identity row, so nothing could ever stamp them; the call is rolled back (%s)",
				noSource, fence.fence, names)
		}

		unspendRepairAmbiguous.Inc()

		return unspendResult{}, errors.NewStorageError("[utxoset][Unspend] %d UTXOs restored at (0,0) have more than one containment row below the stamp fence %d, where every row should name a winner; the call is rolled back (%s)",
			ambiguous, fence.fence, names)
	}

	return res, nil
}
