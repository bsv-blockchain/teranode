package utxoset

import (
	"context"
	"fmt"
	"sort"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/jackc/pgx/v5"
)

// TxBodyPartitionBlocks is the width of one tx_body partition at the reference retention of 288;
// a database's own width scales with the retention it was created at (see PartitionWidths). The
// reasoning below is at the reference. Reclaim drops whole partitions, so
// retention is granular to this. It is narrower than the spend journal's 288-block partition
// (SpendJournalPartitionBlocks), so body retention is granular to 48 blocks and journal retention
// to 288. The same pruner session reclaims both.
const TxBodyPartitionBlocks = 48

// DefaultTxBodyRetentionBlocks is how long the serialized bytes are kept at the reference retention.
// The store keeps them for the UTXO store retention, whatever it is set to (see deriveHorizons).
//
// 288, which is global_blockHeightRetention, and it is not a number this store chose. It is
// the horizon at which subtree files are deleted, past which the node physically cannot
// un-mine a block because the un-mine path warns and skips a missing subtree file. Choosing
// 144 instead would not create a new failure class, it would narrow a range that already
// works and make depths 145 to 287 fail quietly inside a band where the rest of the node
// still functions.
const DefaultTxBodyRetentionBlocks = 288

// ensureTxBodyPartition creates the tx_body partition covering height, if absent.
//
// It MUST be called before the caller opens its transaction, for the same reason
// ensureSpendJournalPartition must: the DDL needs its own pool connection, and taking one
// while holding a transaction borrowed from the same pool is a nested acquire. At
// pool_max_conns concurrent writers every connection ends up held by a transaction waiting
// for a connection, and that deadlock has no timeout.
func (s *Store) ensureTxBodyPartition(ctx context.Context, height uint32) error {
	window := height / s.widths.TxBody

	// Only touch the catalog when the partition actually changes. The cache holds its number plus one, so
	// its zero value means "nothing cached yet" rather than "partition 0 is already created",
	// which would make partition 0 permanently unreachable on a fresh store.
	if s.bodyWindow.Load() == window+1 {
		return nil
	}

	s.bodyDDL.Lock()
	defer s.bodyDDL.Unlock()

	if s.bodyWindow.Load() == window+1 {
		return nil
	}

	if err := s.ensureTxBodyWindowPartition(ctx, window); err != nil {
		return err
	}

	// Only cache once the DDL has actually succeeded, or a transient failure becomes
	// permanent: every later write would see a hit, skip the retry, and fail on a partition
	// that was never created.
	s.bodyWindow.Store(window + 1)

	return nil
}

// ensureTxBodyWindowPartition creates and attaches the tx_body partition for window, if absent. It
// touches no cache: the create path's ensure and the pruner's early creation both call it.
func (s *Store) ensureTxBodyWindowPartition(ctx context.Context, window uint32) error {
	lo := window * s.widths.TxBody
	hi := lo + s.widths.TxBody

	// raw_tx is forced out of line on each partition. Keep it for the genuinely large tail,
	// but NOT for the reason the design doc gave: an inline body is not rewritten by an
	// update of another column, because postgres writes only what changed working in from
	// both ends of the row. Do not set toast_tuple_target to force more of it out -- at 128
	// the toaster does not stop at raw_tx, it keeps going and externalises txid too.
	//
	// Built standalone and attached, so the block path never takes the parent's strongest
	// lock at a partition boundary. See ensureAttachedPartition.
	child := fmt.Sprintf("tx_body_w%d", window)
	if err := s.ensureAttachedPartition(ctx, partitionSpec{
		parent: "tx_body",
		child:  child,
		key:    "created_height",
		lo:     int64(lo),
		hi:     int64(hi),
		after:  []string{fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN raw_tx SET STORAGE EXTERNAL`, child)},
	}); err != nil {
		return errors.NewStorageError("[utxoset] create tx_body partition %d", window, err)
	}

	return nil
}

// txBodyWindowSQL lists the tx_body partitions this store owns, in whichever state they are in.
//
// This used to INNER JOIN pg_inherits, which made it blind to the very state a crash produces.
// The three states, all verified against PostgreSQL rather than assumed, and all of them handled
// twelve lines away in spend_journal.go for the journal's own partitions:
//
//   - ATTACHED. The normal case.
//   - ORPHANED. A crash between DETACH and DROP leaves a fully standalone table: relispartition
//     goes FALSE and the pg_inherits row is GONE. An inner join can never see it again, so its
//     disk is never returned and nothing reports it. Found here by name within tx_body's own
//     schema, which is all that still identifies it.
//   - DETACH PENDING. A crash DURING a concurrent detach leaves inhdetachpending set. PostgreSQL
//     then refuses every further ATTACH and DETACH on the parent, so the detach below fails on
//     every call, dropTxBodyWindowsBelow returns an error, and Prune returns before it reaches
//     the journal loop at all. That is the WHOLE cleanup stopped, not one table leaked, and it
//     would also fail the CREATE TABLE ... PARTITION OF that the create path runs at each
//     48-block rollover.
//
// Resolved through regclass so it finds partitions of the SAME table the DROP below will name.
// Matching on a bare name would search every schema in the database, and an unqualified drop
// would then resolve against the search path and fail, aborting the loop before a single real
// partition went.
const txBodyWindowSQL = `
SELECT c.relname,
       c.relispartition,
       COALESCE(i.inhdetachpending, false)
  FROM pg_class c
  LEFT JOIN pg_inherits i
         ON i.inhrelid = c.oid AND i.inhparent = 'tx_body'::regclass
 WHERE c.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = 'tx_body'::regclass)
   AND c.relkind  = 'r'
   AND c.relname ~ '^tx_body_w[0-9]+$'`

// dropTxBodyWindowsBelow discards the serialized transaction bytes that have aged out.
//
// The height passed in is the pruner service's clock, which by default is the last height the
// block persister has archived rather than the chain tip. That matters: the persister is the
// only producer of the permanent archive for a block this node mined, and the store's copy of
// the bytes is its only source. Dropping ahead of it would wedge it permanently, with no
// fallback. If pruner_force_ignore_block_persister_height is ever set, that protection is
// gone and this becomes unsafe.
//
// Before any partition goes, the bodies of transactions still waiting to be mined, or at
// utxostore_laneMigration lanes of those with an identity row, are carried into tx_body_carry
// (carryBodiesAhead), and so are the bodies of transactions mined in a block still
// inside the body horizon of the pruner's height (carryRecentlyMinedBodies). After the drops the
// carried bodies that are no longer needed are deleted (reclaimCarriedBodies). A carry that fails stops the pass before anything
// is dropped: a dropped body cannot be brought back.
func (s *Store) dropTxBodyWindowsBelow(ctx context.Context, height uint32) (int, error) {
	carried, err := s.carryBodiesAhead(ctx, height, false)
	if err != nil {
		return 0, err
	}

	if height <= s.bodyRetention {
		return 0, nil
	}

	cutoff := (height - s.bodyRetention) / s.widths.TxBody

	rows, err := s.pool.Query(ctx, txBodyWindowSQL)
	if err != nil {
		return 0, errors.NewStorageError("[utxoset] list tx_body partitions", err)
	}

	type windowState struct {
		name          string
		window        uint32
		attached      bool
		detachPending bool
	}

	var windows []windowState

	for rows.Next() {
		var w windowState
		if err := rows.Scan(&w.name, &w.attached, &w.detachPending); err != nil {
			rows.Close()
			return 0, errors.NewStorageError("[utxoset] scan tx_body partition", err)
		}

		// A name carrying no partition number is not one of ours. Parsing it here rather than in
		// the drop loop keeps it in one place, so the ordering below and the cutoff test can
		// never disagree about which partition a table is.
		if _, err := fmt.Sscanf(w.name, "tx_body_w%d", &w.window); err != nil {
			continue
		}

		windows = append(windows, w)
	}

	rows.Close()

	if err := rows.Err(); err != nil {
		return 0, errors.NewStorageError("[utxoset] list tx_body partitions", err)
	}

	// Oldest first, for the reason the journal's own loop sorts: the listing query has no
	// ORDER BY, so the catalog returns whatever order it scanned, and with a backlog that
	// decides which disk comes back first and whether the oldest surviving partition is a usable
	// progress measure at all.
	sort.Slice(windows, func(i, j int) bool { return windows[i].window < windows[j].window })

	if len(windows) > 0 && windows[0].window < cutoff {
		// A drop is due, so carry the waiting set again unless this pass already did: a
		// transaction un-mined by a reorg since the partition entered the carry band is waiting
		// again and needs its body.
		if !carried {
			if _, err := s.carryBodiesAhead(ctx, height, true); err != nil {
				return 0, err
			}
		}

		// And carry every body whose block is still inside the body horizon of the pruner's
		// height, on every pass that drops, whatever ran before it. See
		// carryRecentlyMinedBodySQL.
		if _, err := s.carryRecentlyMinedBodies(ctx, cutoff*s.widths.TxBody, height-s.bodyRetention); err != nil {
			return 0, err
		}
	}

	dropped := 0

	for _, w := range windows {
		if w.window >= cutoff {
			continue
		}

		switch {
		case w.detachPending:
			// FINALIZE is the only way out of this state, and until it runs no other partition of
			// this table can be detached either, and no new one can be created.
			if _, err := s.pool.Exec(ctx,
				fmt.Sprintf(`ALTER TABLE tx_body DETACH PARTITION %s FINALIZE`, w.name)); err != nil {
				return dropped, errors.NewStorageError("[utxoset] finalize detach of tx_body partition %s", w.name, err)
			}

		case w.attached:
			// Detach without blocking readers, then drop the now-standalone table. A bare drop
			// on an attached partition briefly takes an exclusive lock on the parent, which
			// would stall every concurrent create.
			if _, err := s.pool.Exec(ctx,
				fmt.Sprintf(`ALTER TABLE tx_body DETACH PARTITION %s CONCURRENTLY`, w.name)); err != nil {
				return dropped, errors.NewStorageError("[utxoset] detach tx_body partition %s", w.name, err)
			}

		default:
			// Already standalone: a previous session was interrupted between its DETACH and its
			// DROP. Nothing to detach, just finish the job.
		}

		removed, err := s.dropStandalonePartition(ctx, w.name, "")
		if err != nil {
			return dropped, errors.NewStorageError("[utxoset] drop tx_body partition %s", w.name, err)
		}
		if !removed {
			continue
		}

		dropped++

		partitionsDropped.WithLabelValues("tx_body").Inc()
	}

	if err := s.reclaimCarriedBodies(ctx, height); err != nil {
		return dropped, err
	}

	return dropped, nil
}

// carryBodiesAhead runs carryUnminedBodies for every partition that drops within one partition of
// the tip, once per new partition, or now when force is set. It reports whether it ran.
//
// The bound is measured from the TIP, one partition ahead of the drop. Below
// utxostore_laneMigration lanes it is not what keeps the body of a transaction mined in a block
// the persister has not archived: that transaction has
// lost its unmined marker, and this pass sees it while it waits only if the pruner happened to
// run then. The drop pass carries those by their block instead (carryRecentlyMinedBodySQL).
//
// The band is entered once per body partition (every 48 blocks at retention 288, every 2 at
// retention 8), and that is the only time carryUnminedBodies runs for it; the drop pass runs it a
// second time (see dropTxBodyWindowsBelow).
func (s *Store) carryBodiesAhead(ctx context.Context, height uint32, force bool) (bool, error) {
	tip := max(s.GetBlockHeight(), height)

	if tip+s.widths.TxBody <= s.bodyRetention {
		return false, nil
	}

	// Every partition below bound drops once the tip is one more partition along.
	bound := (tip + s.widths.TxBody - s.bodyRetention) / s.widths.TxBody
	if bound == 0 || (!force && s.carryBound.Load() == bound+1) {
		return false, nil
	}

	if _, err := s.carryUnminedBodies(ctx, bound*s.widths.TxBody, height); err != nil {
		return false, err
	}

	// Cached only once the copy has committed, so a failure is retried on the next pass.
	s.carryBound.Store(bound + 1)

	return true, nil
}

// carryUnminedBodySQL copies, into tx_body_carry, the body of every transaction still waiting
// to be mined whose body lives below $1, a height.
//
// "Waiting" is the identity row's unmined marker, the predicate the copy-forward's
// collectCopyForward uses below utxostore_laneMigration lanes (unminedInpointsSQL), and the scan is
// driven by the marker's partial index for the same reason: it reads the waiting population and
// nothing else, whatever the size of the partitions. At lanes carryUnminedBodiesLanesSQL runs instead.
//
// Crash safety. The copy commits on its own and the drop comes later, so a crash between them
// carries the same partition again on the next pass. The NOT EXISTS skips a transaction already
// carried before its body is read, and ON CONFLICT is the backstop: the table's key is the
// txid, so a second copy cannot be a second row. Until the partition drops a carried body exists
// twice, once in its partition and once here, and the reader takes the partition's and consults this
// table only when that is gone (readCarriedBodies), so two copies are never two answers.
//
// The body is read through the parent tx_body, so only an attached partition is carried from.
// That is enough: a partition is detached only by a pass that has already carried it.
const carryUnminedBodySQL = `
INSERT INTO tx_body_carry (txid, raw_tx)
SELECT i.txid, b.raw_tx
  FROM tx_ident i
 CROSS JOIN LATERAL (
   SELECT b.raw_tx
     FROM tx_body b
    WHERE b.created_height = i.created_height
      AND b.txid = i.txid
   OFFSET 0
 ) AS b
 WHERE i.off_chain_since IS NOT NULL
   AND i.created_height < $1::int
   AND b.raw_tx IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM tx_body_carry c WHERE c.txid = i.txid OFFSET 0)
ON CONFLICT (txid) DO NOTHING`

// carryUnminedBodiesLanesSQL is carryUnminedBodySQL at utxostore_laneMigration lanes, for a pass
// that cannot run the lane rule: it carries the body of every identity row created below $1, marked
// or not. It reads every identity row below the bound, so it runs inside scanByDesign.
var carryUnminedBodiesLanesSQL = laneStatement(carryUnminedBodySQL,
	`WHERE i.off_chain_since IS NOT NULL
   AND i.created_height < $1::int`, `WHERE i.created_height < $1::int`)

// carryUnminedBodies carries the body of every waiting transaction created below bound into
// tx_body_carry, and returns how many it copied. See carryUnminedBodySQL. At
// utxostore_laneMigration lanes the same read first retires the identity rows the lane index says
// are settled at or below height, the pruner's height, and carries the rows left (retireAndCarry);
// when the lane rule cannot run it carries every identity row below bound.
func (s *Store) carryUnminedBodies(ctx context.Context, bound, height uint32) (int64, error) {
	if s.laneRuleDecides() {
		if n, ok, err := s.retireAndCarry(ctx, bound, height); ok || err != nil {
			return n, err
		}

		return s.carryIdentityBodies(ctx, bound)
	}

	tag, err := s.pool.Exec(ctx, carryUnminedBodySQL, int32(bound)) //nolint:gosec // a height fits int32
	if err != nil {
		return 0, errors.NewStorageError("[utxoset] carry bodies of unmined transactions below height %d", bound, err)
	}

	bodiesCarried.WithLabelValues("unmined").Add(float64(tag.RowsAffected()))

	if n := tag.RowsAffected(); n > 0 {
		s.logger.Infof("[utxoset] carried the bodies of %d unmined transactions created below height %d past their partition", n, bound)
	}

	return tag.RowsAffected(), nil
}

// carryIdentityBodies runs carryUnminedBodiesLanesSQL, and returns how many bodies it copied.
func (s *Store) carryIdentityBodies(ctx context.Context, bound uint32) (int64, error) {
	const carryErr = "[utxoset] carry bodies of the identity rows created below height %d"

	dbTx, err := scanByDesign(ctx, s.pool)
	if err != nil {
		return 0, errors.NewStorageError(carryErr, bound, err)
	}

	defer rollbackScanTx(dbTx)

	tag, err := dbTx.Exec(ctx, carryUnminedBodiesLanesSQL, int32(bound)) //nolint:gosec // a height fits int32
	if err != nil {
		return 0, errors.NewStorageError(carryErr, bound, err)
	}

	if err := dbTx.Commit(ctx); err != nil {
		return 0, errors.NewStorageError(carryErr, bound, err)
	}

	bodiesCarried.WithLabelValues("unmined").Add(float64(tag.RowsAffected()))

	if n := tag.RowsAffected(); n > 0 {
		s.logger.Infof("[utxoset] carried the bodies of %d identity rows created below height %d past their partition", n, bound)
	}

	return tag.RowsAffected(), nil
}

// carryRecentlyMinedBodySQL copies, into tx_body_carry, the body of every transaction created
// below $1, a height, that a block above $2 contains. $2 is the floor reclaimCarriedBodySQL
// applies, the pruner's height less the body horizon, so this carries exactly the mined
// transactions the reclaim would keep: the ones whose block the block persister has still to
// archive, and the ones whose block it archived fewer than 288 blocks ago, which a reorg can
// still un-mine and a remine send back to the persister for the body a second time.
//
// This is the carry's second predicate, beside carryUnminedBodySQL's "still waiting", and it is
// the one that does not depend on when the carry runs. The waiting predicate only holds for a
// transaction carried before it was mined: the tip-ahead pass (carryBodiesAhead) is meant to see
// it while it waits, but that pass runs only when the pruner does, and a pruner whose sessions
// were skipped, or that first runs after the mining, finds a mined transaction with its marker
// already clear. Its partition then dropped under it while its block was within the horizon, and
// the persister failed that block for good, either at once or after a shallow reorg and a
// remine of the transaction. "Mined above the reclaim floor" is a fact about the transaction's
// block and the pruner's height alone, so a drop pass that applies it carries every body the
// node can still need, whatever the pruner did before.
//
// The floor used to be the pruner's height itself, "not yet archived". That kept the body for
// the first archive but not for a remine: a transaction mined a block or two below the archived
// height lost its body to a delayed drop, and when a reorg un-mined that block and the
// transaction was mined again above the archived height, the persister got a nil body. The
// carry and the reclaim now apply one rule, so a body is never dropped that the reclaim would
// have kept.
//
// It reads only the partitions about to drop ($1 is the drop cutoff), and for each of their rows
// probes tx_mined on its txid-leading primary key for a block above $2, through the fenced
// LATERAL every by-txid probe of tx_mined takes. A drop pass therefore costs one probe per
// transaction in the partitions it drops, once per partition. NOT EXISTS and ON CONFLICT make a
// repeat after a crash between the carry and the drop copy nothing twice, as for the waiting
// set. reclaimCarriedBodySQL keeps the copy until the block is 288 blocks below the pruner's
// height.
//
// Rows created at or below $3, the highest checkpoint, are not read. Nothing there qualifies: a
// transaction this node mines was first seen at the tip, above the checkpoint, and a block-path
// create carries its own block's height as created_height, which is below $1 and so can never
// be above $2. Without the bound a sync that writes bodies below the checkpoint would pay one
// containment probe per transaction at every partition drop for nothing.
const carryRecentlyMinedBodySQL = `
INSERT INTO tx_body_carry (txid, raw_tx)
SELECT b.txid, b.raw_tx
  FROM tx_body b
 CROSS JOIN LATERAL (
   SELECT 1
     FROM tx_mined m
    WHERE m.txid = b.txid
      AND m.mined_height > $2::int
    LIMIT 1
   OFFSET 0
 ) AS m
 WHERE b.created_height < $1::int
   AND b.created_height > $3::int
   AND b.raw_tx IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM tx_body_carry c WHERE c.txid = b.txid OFFSET 0)
ON CONFLICT (txid) DO NOTHING`

// carryRecentlyMinedBodies carries the body of every transaction created below bound and
// contained in a block above floor into tx_body_carry, and returns how many it copied. See
// carryRecentlyMinedBodySQL.
func (s *Store) carryRecentlyMinedBodies(ctx context.Context, bound, floor uint32) (int64, error) {
	tag, err := s.pool.Exec(ctx, carryRecentlyMinedBodySQL, int32(bound), int32(floor), //nolint:gosec // heights fit int32
		int32(model.HighestCheckpointHeight(s.checkpoints))) //nolint:gosec // a height fits int32
	if err != nil {
		return 0, errors.NewStorageError("[utxoset] carry bodies of transactions created below height %d and mined above height %d", bound, floor, err)
	}

	bodiesCarried.WithLabelValues("recently_mined").Add(float64(tag.RowsAffected()))

	if n := tag.RowsAffected(); n > 0 {
		s.logger.Infof("[utxoset] carried the bodies of %d transactions created below height %d and mined above height %d past their partition", n, bound, floor)
	}

	return tag.RowsAffected(), nil
}

// reclaimCarriedBodySQL deletes the carried bodies nothing needs any more: the transaction is
// not waiting, and no block that contains it is above $1, the pruner's height less the body
// horizon. A carried transaction therefore keeps its body while it waits and for 288 blocks
// after it is mined, and a transaction deleted outright loses it here too. At
// utxostore_laneMigration lanes reclaimCarriedBodyLanesSQL runs instead.
//
// Both tests read one snapshot, and SetMined records the block and clears the marker in one
// transaction, so a transaction being mined as this runs matches one of them either way.
//
// The same statement records $1 in tx_body_carry_floor, which is what the lookup gates its probe
// of this table on (mayHaveCarriedBody). The latest value is written, not the highest ever: a
// pruner height that went back (a rewind) lowers it, and a lower floor only costs the lookup a
// probe that finds nothing.
const reclaimCarriedBodySQL = `
WITH reclaimed AS (
    DELETE FROM tx_body_carry c
     WHERE NOT EXISTS (
           SELECT 1 FROM tx_ident i
            WHERE i.leaf = (get_byte(c.txid, 0) & 7)::smallint
              AND i.txid = c.txid
              AND i.off_chain_since IS NOT NULL)
       AND NOT EXISTS (
           SELECT 1 FROM tx_mined m
            WHERE m.txid = c.txid
              AND m.mined_height > $1::int)
    RETURNING 1
),
floor AS (
    INSERT INTO tx_body_carry_floor (id, reclaimed_below) VALUES (0, $1::int)
    ON CONFLICT (id) DO UPDATE SET reclaimed_below = EXCLUDED.reclaimed_below
)
SELECT count(*) FROM reclaimed`

// reclaimCarriedBodyLanesSQL is reclaimCarriedBodySQL at utxostore_laneMigration lanes: a carried
// body stays while its transaction has an identity row, marked or not.
var reclaimCarriedBodyLanesSQL = laneStatement(reclaimCarriedBodySQL, `
              AND i.off_chain_since IS NOT NULL)`, `)`)

// carryFloorSQL reads the floor reclaimCarriedBodySQL last recorded.
const carryFloorSQL = `SELECT reclaimed_below FROM tx_body_carry_floor WHERE id = 0`

// reclaimCarriedBodies applies reclaimCarriedBodySQL, or at lanes reclaimCarriedBodyLanesSQL, at
// the pruner height.
func (s *Store) reclaimCarriedBodies(ctx context.Context, height uint32) error {
	const reclaimBodiesErr = "[utxoset] reclaim carried bodies at height %d"
	if height <= s.bodyRetention {
		return nil
	}

	var n int64

	// The reclaim reads all of tx_body_carry by design, so it runs with the planner's scans on.
	dbTx, err := scanByDesign(ctx, s.pool)
	if err != nil {
		return errors.NewStorageError(reclaimBodiesErr, height, err)
	}

	defer rollbackScanTx(dbTx)

	stmt := reclaimCarriedBodySQL
	if s.laneRuleDecides() {
		stmt = reclaimCarriedBodyLanesSQL
	}

	if err := dbTx.QueryRow(ctx, stmt, int32(height-s.bodyRetention)).Scan(&n); err != nil { //nolint:gosec // a height fits int32
		return errors.NewStorageError(reclaimBodiesErr, height, err)
	}

	if err := dbTx.Commit(ctx); err != nil {
		return errors.NewStorageError(reclaimBodiesErr, height, err)
	}

	carriedBodiesReclaimed.Add(float64(n))

	if n > 0 {
		s.logger.Infof("[utxoset] dropped %d carried bodies of transactions mined %d or more blocks ago", n, s.bodyRetention)
	}

	return nil
}

// carryFloor returns the floor the last reclaim of tx_body_carry recorded, read again whenever
// the tip has moved since the last read in this process. The reclaim runs in the pruner, which
// may be another process, so the value is read from the database rather than kept from the
// reclaim. A stale value is never higher than the current one unless a rewind lowered it, and
// either way a floor that is too low only costs the lookup a probe that finds nothing.
func (s *Store) carryFloor(ctx context.Context) (uint32, error) {
	tip := s.GetBlockHeight()
	if s.carryFloorTip.Load() == uint64(tip)+1 {
		return s.carryFloorValue.Load(), nil
	}

	var floor int32

	err := s.pool.QueryRow(ctx, carryFloorSQL).Scan(&floor)

	switch {
	case errors.Is(err, pgx.ErrNoRows):
		floor = 0
	case err != nil:
		return 0, errors.NewStorageError("[utxoset][lookup] read the carried-body floor", err)
	}

	s.carryFloorValue.Store(uint32(max(floor, 0))) //nolint:gosec // non-negative by max
	s.carryFloorTip.Store(uint64(tip) + 1)

	return s.carryFloorValue.Load(), nil
}
