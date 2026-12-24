package utxoset

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/jackc/pgx/v5"
)

// BatchDecorate fills in metadata for many transactions at once.
//
// A transaction the store does not hold is reported on ITS OWN entry, not by failing the
// call. The validator turns a missing parent into a rejection for that transaction alone, so
// failing the batch would reject every transaction that happened to be resolved beside it.
//
// The body is read only when a field held in it is named, or no field at all (see wantsBody).
// Apart from that, the field list is accepted and ignored with one exception, as it is on the
// single read:
// whichever step answers returns every column it holds on one row, so narrowing the projection
// would save a little on the wire and hand the caller a partly populated record it might
// dereference. The exception is the contest, which is not on that row at all -- it is keyed on
// the txid in conflict_children, because a contested parent is usually mined -- so it costs a
// statement and is read only when named.
//
// The read order lives in lookupMany, which this, Get and the get batcher all go through, so
// there is one answer to "where does a transaction come from" rather than three.
func (s *Store) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	if len(items) == 0 {
		return nil
	}

	hashes := make([]chainhash.Hash, 0, len(items))
	for _, it := range items {
		hashes = append(hashes, it.Hash)
	}

	res, err := s.lookupManyLane(ctx, hashes, wantsConflictingChildren(fieldNames), !wantsBody(fieldNames),
		wantsLanePosition(fieldNames))
	if err != nil {
		return errors.NewStorageError("[utxoset][BatchDecorate]", err)
	}

	// One record per ENTRY, even where two entries name the same transaction. lookupMany
	// resolves a repeated hash once, and handing both entries the same pointer would let a
	// caller decorating one of them mutate the other's answer.
	given := make(map[chainhash.Hash]struct{}, len(items))

	for _, it := range items {
		// A row that would not decode is reported on its own entry, the same way a miss is.
		// That is this call's whole contract: one corrupt tx_inpoints must not reject every
		// transaction that happened to be resolved beside it.
		if derr, bad := res.failed[it.Hash]; bad {
			it.Err = derr
			continue
		}

		data, ok := res.found[it.Hash]
		if !ok {
			it.Err = errors.NewTxNotFoundError("[utxoset][BatchDecorate] %s", it.Hash.String())
			continue
		}

		if _, dup := given[it.Hash]; dup {
			copied := *data
			data = &copied
		} else {
			given[it.Hash] = struct{}{}
		}

		it.Data = data
	}

	return nil
}

// setLockedSQL flips the locked bit on the transaction row AND on every UTXO it created.
//
// A release writes only a row whose bit is set, as releaseIdentLockSQL does. The end state is the
// same, and an update locks only the rows it writes: a release of a transaction a block has already
// unlocked then locks nothing, which removes most of the lock conflicts with a concurrent mine, and
// writes no dead tuple or WAL for an unchanged row. A lock writes every row, those already locked
// included (see SetLocked).
//
// Both, because they are read by different things. The transaction row is what a caller sees
// through Get; the UTXO row is what the spend path reads, and the spend path never looks at
// the transaction row. Setting only one would leave a transaction reporting itself locked
// while its UTXOs were still spendable, or the reverse.
//
// "The transaction row" is EITHER home, so there are three arms rather than two. A transaction
// lives in exactly one of tx_ident and tx_mined, this call does not know which, and
// minedRow.toMeta reads Locked straight off tx_mined.flags -- copied once by the move and
// updated by nothing afterwards. Without the membership arm a flag set after the stamp was
// invisible to Get, silently, and in the direction that matters: a transaction reporting itself
// locked forever. The two-phase-commit release ordinarily runs long before the stamp, so this
// is narrow, but narrow and silent is the combination worth closing.
//
// The membership arm is a plain txid equality because tx_mined's primary key LEADS with txid,
// so it is one descent per key per live partition, and the update touches every membership row the
// transaction has -- a transaction stamped into two blocks is one transaction and one flag.
//
// The UTXO UPDATE carries the packed-key range, AND it locates its rows through a fenced
// LATERAL first. schema.go states the rule in its own words: "There is deliberately no index on
// txid: every by-txid access is a ukey range scan with a full-txid heap recheck. Any query
// filtering on txid without a ukey range bound is a review failure." This was that query, on
// the two-phase-commit path, one call per mempool transaction, and every sibling statement --
// setConflictingSQL, deleteTxSQL, resetUTXOsSQL, stampUTXOsSQL, utxoFactsSQL -- already carried
// lo/hi. The answer was never wrong, because the full txid was already rechecked.
//
// The bound alone does not buy the plan. Measured at 500 keys against 40,000 UTXO rows: with
// the range added straight to `UPDATE utxo u FROM k`, the planner still hash-joined the keys
// against a Seq Scan of all eight leaf partitions and applied the range as a Join Filter --
// 13.5-14.1 ms, the same plan as without it. That is exactly what resetUTXOsSQL's comment
// records ("the obvious UPDATE ... FROM unnest read all eight UTXO partitions for 98 ms of a
// 108 ms statement"), so this takes resetUTXOsSQL's shape: a CTE that locates the rows through
// a CROSS JOIN LATERAL with an OFFSET 0 fence, then an UPDATE keyed on what it found. The fence
// is what stops the subquery being pulled up into the join, which is what re-admits the scan.
// No LIMIT inside it, because a transaction has as many UTXOs as it has unspent outputs and all
// of them take the flag. Measured, eight runs at 500 keys against 40,000 UTXO rows: 13.2-14.5 ms
// with the bound as a Join Filter, 8.5-9.9 ms fenced, with a Bitmap Index Scan on each leaf's
// ukey index and no Seq Scan on any UTXO partition.
//
// The ident arm used to live in here too, as the same paired-unnest join every other
// identity statement was measured and rejected for: leafGroups (set_mined.go) found it
// 5.19-5.31 ms for 500 keys against 40,000 identity rows, a Hash Join over a Seq Scan of
// all eight partitions, against 0.29-0.33 ms per leaf group for the leaf-scalar form. It is
// now setLockedIdentSQL below, run once per leaf group the same way stampSQL and
// provePresentSQL are, and setLockedDirect wraps that loop, setLockedMinedSQL and this statement
// in one transaction so the three arms still commit or fail together.
//
// The membership arm is its own statement, setLockedMinedSQL, run before this one, and the split
// is a correctness requirement. Unspend share-locks the identity and membership rows it reads the
// lock from, so a restore that started first makes the membership update wait for its commit.
// A UTXO update in the same statement would still read the snapshot taken before that wait and
// miss the coin the restore inserted, so the coin kept the lock the transaction had before this
// call (TestUnlockOfAContainmentRowRacingAnUnspendWaitsForIt). As a later statement it
// takes a fresh snapshot, taken after the wait, and finds the coin. The identity arm is already
// earlier, in setLockedIdentSQL, so the transaction's row waits first whichever table holds it.
const setLockedSQL = `
WITH k AS (
    SELECT * FROM unnest($1::smallint[], $2::bytea[], $3::uuid[], $4::uuid[])
        AS t(leaf, txid, lo, hi)
),
hit AS (
    SELECT c.leaf, c.ukey, k.txid
      FROM k
     CROSS JOIN LATERAL (
       SELECT u.leaf, u.ukey
         FROM utxo u
        WHERE u.leaf = k.leaf AND u.ukey >= k.lo AND u.ukey <= k.hi AND u.txid = k.txid
       OFFSET 0
     ) AS c
)
UPDATE utxo u SET flags = CASE WHEN $5::boolean
                               THEN u.flags | $6::smallint
                               ELSE u.flags & ~$6::smallint END
  FROM hit
 WHERE u.leaf = hit.leaf AND u.ukey >= hit.ukey AND u.ukey <= hit.ukey AND u.txid = hit.txid
   AND ($5::boolean OR (u.flags & $6::smallint) <> 0)`

// setLockedMinedSQL is the membership arm of SetLocked, run before setLockedSQL in the same
// transaction. See setLockedSQL's comment for why it is a statement of its own.
//
// The probe is the txid-leading primary key behind a fenced LATERAL, the shape every by-txid
// probe of tx_mined takes, and the update takes the ids it found as an ARRAY sub-select, the
// shape setConflictingSQL's UTXO arm takes, so it can only be planned as a keyed scan. Planned
// with nested loops off, the plain UPDATE ... FROM unnest join this replaced hash-joined the keys
// against a Seq Scan of the containment partitions, and so did an UPDATE ... FROM the fenced
// probe. The flag test (every row for a lock, a locked row for a release; see SetLocked) is
// repeated on the update so READ COMMITTED's recheck, after waiting on a row, applies it to the row
// as it now stands.
const setLockedMinedSQL = `
UPDATE tx_mined m SET flags = CASE WHEN $2::boolean
                                   THEN m.flags | $3::smallint
                                   ELSE m.flags & ~$3::smallint END
 WHERE m.txid = ANY (ARRAY(
         SELECT c.txid
           FROM unnest($1::bytea[]) AS k(txid)
          CROSS JOIN LATERAL (
            SELECT m2.txid
              FROM tx_mined m2
             WHERE m2.txid = k.txid
               AND m2.mined_height >= $4::int
               AND ($2::boolean OR (m2.flags & $3::smallint) <> 0)
            OFFSET 0
          ) AS c))
   AND m.mined_height >= $4::int
   AND ($2::boolean OR (m.flags & $3::smallint) <> 0)`

// setLockedIdentSQL is the ident arm on its own, in the leaf-scalar shape: LEAF AS A SCALAR
// and the txids as an array, run once per leaf group (leafGroups, set_mined.go) rather than
// joined against a paired unnest(leaf[], txid[]). See setLockedSQL's comment for the
// measurements this shape is chosen on.
const setLockedIdentSQL = `
UPDATE tx_ident i SET flags = CASE WHEN $3::boolean
                                   THEN i.flags | $4::smallint
                                   ELSE i.flags & ~$4::smallint END
 WHERE i.leaf = $1::smallint
   AND i.txid = ANY($2::bytea[])
   AND ($3::boolean OR (i.flags & $4::smallint) <> 0)`

// SetLocked marks transactions as locked for spending, or releases them.
//
// A lock rewrites every row of the transaction, those already locked included, so it waits for any
// writer holding them. The stuck-flag clear (stuck_flags.go) holds them while it judges and clears; a
// lock that skipped an already-locked row would return at once, and the clear would then undo it.
// Every arm does this, not only the identity arm that runs first, because stamping deletes a mined
// transaction's identity row and leaves only its membership and UTXO rows. A release still writes
// only rows whose bit changes.
//
// The release is the two-phase commit path: a transaction created for the mempool is locked,
// and unlocked once it commits. That is one call per transaction on a hot path, which is why
// the sql store batches it, and why this takes a slice.
func (s *Store) SetLocked(ctx context.Context, txHashes []chainhash.Hash, value bool) error {
	if len(txHashes) == 0 {
		return nil
	}

	// A single-hash call is the two-phase commit release, one per mempool transaction, and
	// that is what the batcher is for. A caller that already has many hashes is its own
	// batch and goes straight through.
	if s.lockBatcher != nil && len(txHashes) == 1 {
		errCh := make(chan error, 1)

		// A store that is closing takes the direct path below, so the answer is the pool's
		// closed error and not a panic on the batcher's closed channel.
		if s.enqueue(func() { s.lockBatcher.PutCtx(ctx, &lockItem{hash: txHashes[0], value: value, errCh: errCh}) }) {
			select {
			case err := <-errCh:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	return s.setLockedDirect(ctx, txHashes, value)
}

// lockUnminedIdentSQL takes the row lock of each listed identity row that still carries the
// unmined marker, and returns their transactions. A mine clears the marker before it releases the
// lock, in one transaction (recordMined), so the two orders are: this waits for the mine and then
// finds the marker clear, or the mine waits for this and then releases the lock this writes. At
// utxostore_laneMigration lanes lockUnminedIdentLanesSQL runs instead.
const lockUnminedIdentSQL = `
SELECT i.txid
  FROM tx_ident i
 WHERE i.leaf = $1::smallint
   AND i.txid = ANY($2::bytea[])
   AND i.off_chain_since IS NOT NULL
   FOR UPDATE`

// lockUnminedIdentLanesSQL is lockUnminedIdentSQL at utxostore_laneMigration lanes: it takes the row
// lock of each listed identity row, marked or not. The caller has judged by lane position that no
// block of its chain mined them.
var lockUnminedIdentLanesSQL = laneStatement(lockUnminedIdentSQL, `
   AND i.off_chain_since IS NOT NULL`, "")

// forkMinedSQL returns which of the listed transactions have a containment row at or above the
// lookup floor ($2). It runs after lockUnminedIdentSQL in the same transaction, on transactions
// that still carry the unmined marker, or at lanes that the caller judged unmined, so a row it finds
// is a block off the longest chain. A fork mine that releases the lock writes the identity row, so
// it either committed before the row lock and is seen here, or waits for this transaction. The probe
// is the fenced LATERAL every by-txid probe of tx_mined takes.
const forkMinedSQL = `
SELECT k.txid
  FROM unnest($1::bytea[]) AS k(txid)
 CROSS JOIN LATERAL (
   SELECT 1
     FROM tx_mined m
    WHERE m.txid = k.txid
      AND m.mined_height >= $2::int
    LIMIT 1
   OFFSET 0
 ) AS c`

// LockUnmined locks the listed transactions whose identity row carries the unmined marker, and
// returns them, with those a fork block contains. One with no identity row (mined and stamped, or
// not stored) or a clear marker is skipped. At utxostore_laneMigration lanes the marker is not
// asked, and every listed transaction with an identity row is locked.
func (s *Store) LockUnmined(ctx context.Context, txHashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	if len(txHashes) == 0 {
		return nil, nil, nil
	}

	var locked, forkMined []chainhash.Hash

	err := withDeadlockRetry(ctx, "lock_unmined", func() error {
		var err error

		locked, forkMined, err = s.lockUnminedOnce(ctx, txHashes)

		return err
	})

	return locked, forkMined, err
}

// lockUnminedOnce is one attempt of LockUnmined, in one database transaction.
func (s *Store) lockUnminedOnce(ctx context.Context, txHashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	txids := make([][]byte, len(txHashes))
	for i := range txHashes {
		txids[i] = txHashes[i][:]
	}

	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, errors.NewStorageError("[utxoset][LockUnmined] begin", err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	var unmined []chainhash.Hash

	lockIdent := lockUnminedIdentSQL
	if s.laneRuleDecides() {
		lockIdent = lockUnminedIdentLanesSQL
	}

	for _, g := range leafGroups(txids) {
		hashes, err := queryTxids(ctx, dbTx, inline(lockIdent, lit{1, int64(g.leaf)}), g.txids)
		if err != nil {
			return nil, nil, errors.NewStorageError("[utxoset][LockUnmined] ident", err)
		}

		unmined = append(unmined, hashes...)
	}

	if len(unmined) == 0 {
		return nil, nil, nil
	}

	if err := s.setLockedIn(ctx, dbTx, unmined, true); err != nil {
		return nil, nil, err
	}

	unminedIDs := make([][]byte, len(unmined))
	for i := range unmined {
		unminedIDs[i] = unmined[i][:]
	}

	forkMined, err := queryTxids(ctx, dbTx, inline(forkMinedSQL, lit{2, int64(s.lookupFloor())}), unminedIDs)
	if err != nil {
		return nil, nil, errors.NewStorageError("[utxoset][LockUnmined] fork mined", err)
	}

	if err := dbTx.Commit(ctx); err != nil {
		return nil, nil, errors.NewStorageError("[utxoset][LockUnmined] commit", err)
	}

	return unmined, forkMined, nil
}

// setLockedDirect issues the update, and is what both the direct and the batched path end at.
//
// Two calls naming the same transactions, from concurrent lock batches, a direct caller or a
// mine, can lock those rows in different orders. PostgreSQL then stops one of them as a
// deadlock, and withDeadlockRetry runs it again.
//
// The ident arm runs first, once per leaf group (leafGroups), then the membership statement,
// then the UTXO statement -- all inside ONE transaction, so a caller reading either row
// mid-flight still sees them agree: never a transaction whose identity row is locked and whose UTXO or
// membership row is not, or the reverse.
func (s *Store) setLockedDirect(ctx context.Context, txHashes []chainhash.Hash, value bool) error {
	return withClosedPartitionRetry(ctx, func() error {
		return withDeadlockRetry(ctx, "set_locked", func() error { return s.setLockedOnce(ctx, txHashes, value) })
	})
}

// setLockedOnce is one attempt of setLockedDirect, in one database transaction.
func (s *Store) setLockedOnce(ctx context.Context, txHashes []chainhash.Hash, value bool) error {
	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return errors.NewStorageError("[utxoset][SetLocked] begin", err)
	}

	if err := s.setLockedIn(ctx, dbTx, txHashes, value); err != nil {
		_ = dbTx.Rollback(ctx)

		return err
	}

	if err := dbTx.Commit(ctx); err != nil {
		return errors.NewStorageError("[utxoset][SetLocked] commit", err)
	}

	return nil
}

// setLockedIn runs SetLocked's statements inside the caller's transaction, which commits them.
//
// They go to the server as one pipelined batch: one round trip, executed one after another, each
// with the snapshot it takes when it starts. That is all the split in setLockedSQL's comment needs,
// since a statement that waits on a restore's share lock still finishes before the next one
// begins. Sent one round trip each, the membership statement the split added made a one-hash
// release about a third slower.
func (s *Store) setLockedIn(ctx context.Context, dbTx pgx.Tx, txHashes []chainhash.Hash, value bool) error {
	return s.setLockedInFloor(ctx, dbTx, txHashes, value, s.lookupFloor())
}

// setLockedInFloor is setLockedIn with the containment arm's lookup floor given, so a caller that
// locked the rows at one floor writes the same rows.
func (s *Store) setLockedInFloor(ctx context.Context, dbTx pgx.Tx, txHashes []chainhash.Hash, value bool, floor int32) error {
	leaves := make([]int16, 0, len(txHashes))
	txids := make([][]byte, 0, len(txHashes))
	los := make([][16]byte, 0, len(txHashes))
	his := make([][16]byte, 0, len(txHashes))

	for i := range txHashes {
		leaves = append(leaves, LeafFor(txHashes[i][:]))
		txids = append(txids, txHashes[i][:])
		los = append(los, Pack(txHashes[i][:], 0))
		his = append(his, Pack(txHashes[i][:], ^uint32(0)))
	}

	batch := &pgx.Batch{}
	sites := make([]string, 0, 10)

	for _, g := range leafGroups(txids) {
		batch.Queue(inline(setLockedIdentSQL, lit{1, int64(g.leaf)}), g.txids, value, FlagLocked)
		sites = append(sites, "[utxoset][SetLocked] ident")
	}

	// At lanes the netted write's records are tx_below rows, and tx_mined has rows only while a
	// partition from before the switch is attached.
	lanes := s.stopsMinedWrites()
	if lanes {
		batch.Queue(setLockedBelowSQL, txids, value, FlagLocked)
		sites = append(sites, "[utxoset][SetLocked] tx_below")
	}

	// The containment arm carries the lookup floor, so it plans and locks the same partitions
	// at any stamp lag. A row below the floor never supplies the locked bit to a reader (see
	// the tier-2 read, which masks it), so a copy of the bit left stale there loses nothing.
	if !lanes || s.oldMined.Load() {
		batch.Queue(inline(setLockedMinedSQL, lit{4, int64(floor)}), txids, value, FlagLocked)
		sites = append(sites, "[utxoset][SetLocked] containment")
	}

	batch.Queue(setLockedSQL, leaves, txids, los, his, value, FlagLocked)
	sites = append(sites, "[utxoset][SetLocked]")

	results := dbTx.SendBatch(ctx, batch)

	for _, site := range sites {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()

			return errors.NewStorageError(site, err)
		}
	}

	if err := results.Close(); err != nil {
		return errors.NewStorageError("[utxoset][SetLocked] batch", err)
	}

	return nil
}
