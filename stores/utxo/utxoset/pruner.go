package utxoset

import (
	"context"
	"fmt"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const partitionAheadTimeout = 5 * time.Second

const minedDropTimeout = 2 * time.Second

// dropStandalonePartition reports whether this call removed the table. The optional
// follow-up runs atomically with a successful drop, and still runs if a peer dropped
// the table first.
func (s *Store) dropStandalonePartition(ctx context.Context, name, followUp string) (bool, error) {
	ddl := fmt.Sprintf("DROP TABLE %s", name)
	if followUp == "" {
		_, err := s.pool.Exec(ctx, ddl)
		return err == nil, ignoreUndefinedTable(err)
	}

	ctx, cancel := context.WithTimeout(ctx, minedDropTimeout)
	defer cancel()

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Serialize the floor check in an ahead creator with this drop and floor update.
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1, $2)`, int32(floorLockKey1), int32(floorLockKey2)).Scan(&locked); err != nil {
		return false, err
	}
	if !locked {
		return false, errors.NewProcessingError("[utxoset] partition %s is being created; retry its drop next pass", name)
	}
	if _, err := tx.Exec(ctx, `SAVEPOINT partition_drop`); err != nil {
		return false, err
	}
	removed := true
	if _, err := tx.Exec(ctx, ddl); err != nil {
		if ignoreUndefinedTable(err) != nil {
			return false, err
		}
		if _, err := tx.Exec(ctx, `ROLLBACK TO SAVEPOINT partition_drop`); err != nil {
			return false, err
		}
		removed = false
	}

	if _, err := tx.Exec(ctx, followUp); err != nil {
		return false, err
	}

	return removed, tx.Commit(ctx)
}

func ignoreUndefinedTable(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		return nil
	}
	return err
}

// journalPruner drops what has aged out, and reads nothing to decide it.
//
// There is no DAH sweep here and no pile of spent rows to walk. The DELETE that spends an
// output frees its space and its index entry in the same statement that authorises the
// spend, so the reclaim that dominated the previous store does not exist: its sweep,
// pruner and the vacuum they forced together measured 76.7% of all disk reads and 52% of
// statement write-ahead log volume, with the watermark thousands of blocks behind the tip.
//
// What is left is catalog operations on two horizons. Transaction bodies retire on
// DefaultTxBodyRetentionBlocks; tx_mined partitions, the spend journal and the
// conflict-bookkeeping partitions created alongside its leaves retire on
// DefaultSpendJournalRetentionBlocks. Each is a DROP TABLE of partitions that have aged out,
// so there is no work list, no probe and no per-row cost that can fall behind.
//
// A tx_mined partition drops on the four-part rule of dropStampedTxMinedWindows, which needs
// the completion record the stamp writes. The stamp itself runs on the pruner service's own
// worker through the Stamper interface in stamp.go, never in front of a drop. At
// utxostore_laneMigration lanes the stamp does not run: the rule judges a partition with no record
// at lanesStampedAt, and the pass refreshes the planner statistics the stamp refreshes below lanes.
//
// It runs HERE, rather than on the spend path where it used to, for three reasons. The
// spend path had to swallow the error to avoid failing a spend over old history, and it
// swallowed a real one for the entire life of the branch. DETACH CONCURRENTLY waits for
// every open transaction on the parent, which from inside a spend stalls the pipeline.
// And services/pruner/worker.go already provides exactly the trigger this needs: once per
// block, off its own single-threaded goroutine, with the returned error logged at Errorf
// against a metric and the call timed. Nothing had to be built to get that.
//
// Inherited from that worker, and worth knowing rather than discovering: it gates on block
// assembly being caught up, skips heights at or below pruner_min_block_height, and
// deduplicates to the latest notification when it falls behind. So a session can be
// skipped or can jump several leaves at once. Every drop here absorbs that -- one call
// drops every partition below the cutoff, not one per call -- so a skipped block defers
// the drop rather than losing it, and the store simply carries more history until the
// next session lands.
type journalPruner struct {
	store *Store
}

// Start does nothing. The pruner service drives Prune once per block; there is no
// background loop here to fall behind.
func (journalPruner) Start(_ context.Context) {
	// Deliberately empty: the pruner service calls Prune once per block off its own
	// goroutine, so there is nothing for this store to start and nothing to stop.
}

// Prune keeps the next range's partitions one range ahead (createPartitionsAhead), drops
// the bodies, undo partitions and tx_mined partitions that are due at this height, at
// utxostore_laneMigration lanes refreshes the planner statistics once every 288 blocks
// (TxMinedPartitionBlocks), then rebuilds at most one bloated UTXO index.
//
// The height is the tip, not a retention-adjusted one, so the retention is applied here.
// blockHashStr is that block, which at lanes a lane's floor must be on the chain of to judge a
// tx_below partition.
//
// The steps do not gate each other. Each runs even when an earlier one failed; the errors are
// logged, counted by step, and the first one is returned at the end. Deferring reclaim is the
// shape that filled the volume in September. The one ordering that matters is undo before
// containment: the partition drop's third condition reads which undo partitions are still attached,
// so the undo drop in the same pass is what lets a containment drop succeed.
//
// The stamp is NOT here. It runs on the pruner service's own worker through the Stamper
// interface, beside this pass rather than in front of it, so a long drain never holds back a
// drop.
//
// It reports ZERO records processed, and that is exact rather than evasive. The caller adds
// the return value to a counter of child transaction records deleted by a delete-at-height
// sweep, which this store does not have: it drops partitions, and at utxostore_laneMigration
// lanes deletes the identity rows of settled transactions, which are not child records.
// Reporting either in that counter would put two different units in one metric, so dropped
// partitions are counted in utxoset_prune_partitions_dropped_total and retired identity rows in
// utxoset_prune_identities_retired_total instead.
func (p journalPruner) Prune(ctx context.Context, height uint32, blockHashStr string) (int64, error) {
	var first error

	fail := func(step string, err error) {
		pruneStepErrors.WithLabelValues(step).Inc()
		p.store.logger.Errorf("[utxoset] pruner step %s at height %d: %v", step, height, err)

		if first == nil {
			first = err
		}
	}

	// timed observes how long a step took, a failed one included: a slow step that then fails is
	// still time the pass spent, and the pass time per block is what says whether reclaim keeps up.
	timed := func(step string, started time.Time) {
		pruneStepSeconds.WithLabelValues(step).Observe(time.Since(started).Seconds())
	}

	// Last, whatever failed above: where each table's reclaim stands, from one catalog read. Set
	// here and nowhere else, so no step's failure can leave a gauge stale. A failed read is counted
	// under its own step and leaves the gauges as they were; it reclaims nothing, so it is not
	// returned.
	defer func() {
		started := time.Now()
		err := p.store.observeReclaimHorizons(ctx, height)
		timed("horizon", started)

		if err != nil {
			pruneStepErrors.WithLabelValues("horizon").Inc()
			p.store.logger.Errorf("[utxoset] pruner step horizon at height %d: %v", height, err)
		}
	}()

	// FIRST, because it is the one step with a deadline: the next range's partitions must exist
	// before the first write reaches it, or that write creates them on the write path.
	started := time.Now()
	aheadCtx, cancelAhead := context.WithTimeout(ctx, partitionAheadTimeout)
	_, err := p.store.createPartitionsAhead(aheadCtx, height)
	cancelAhead()
	timed("ahead", started)

	if err != nil {
		fail("ahead", err)
	}

	// The body horizon and the journal horizon are DIFFERENT numbers, 288 against 1440, so
	// the two reclaims must not be gated behind one another. Doing so left the bodies
	// unreclaimed for the whole of early sync, which is exactly when the disk is tightest.
	started = time.Now()
	bodies, err := p.store.dropTxBodyWindowsBelow(ctx, height)
	timed("bodies", started)

	if err != nil {
		fail("bodies", err)
	} else if bodies > 0 {
		p.store.logger.Infof("[utxoset] pruner dropped %d tx_body partitions past the %d-block horizon",
			bodies, p.store.bodyRetention)
	}

	// Undo partitions first, then tx_mined partitions, for the reason above. The undo drop is
	// gated on the journal retention kept (journalKeep, raised at lanes to the retention when the
	// setting is lower): below it nothing has aged out. That gate does NOT extend to
	// the UTXO-index rebuild -- a UTXO index can already be bloated on a chain three blocks
	// deep, and every dev/test net and every from-scratch sync spends most of its life below
	// the journal retention.
	if keep := p.store.journalKeep(); !p.store.retainIndefinitely && height > keep {
		started = time.Now()
		leaves, err := p.store.dropSpendJournalPartitionsBelow(ctx, height-keep)
		timed("undo", started)

		if err != nil {
			fail("undo", err)
		} else if leaves > 0 {
			p.store.logger.Infof("[utxoset] pruner dropped %d spend-journal and conflict partitions below height %d",
				leaves, height-keep)
		}
	}

	started = time.Now()
	windows, err := p.store.dropStampedTxMinedWindows(ctx, height)
	timed("containment", started)

	if err != nil {
		fail("containment", err)
	} else if windows > 0 {
		p.store.logger.Infof("[utxoset] pruner dropped %d tx_mined partitions at height %d", windows, height)
	}

	// The reads of tx_mined at lanes stop once its last partition is gone.
	if p.store.oldMined.Load() {
		if err = p.store.loadOldMined(ctx); err != nil {
			fail("containment", err)
		}
	}

	// At lanes the netted write's records are in tx_below, dropped by the lane floors. Each drop
	// logs its own line.
	if p.store.stopsMinedWrites() {
		started = time.Now()
		_, err = p.store.dropBelowPartitions(ctx, height, blockHashStr)
		timed("below", started)

		if err != nil {
			fail("below", err)
		}
	}

	// At lanes no stamp refreshes the statistics of tx_ident and utxo, so the pass does: on its first
	// run in a process, then once every 288 blocks (TxMinedPartitionBlocks). A skipped or failed
	// refresh is tried again on the next pass.
	if due := uint64(height/TxMinedPartitionBlocks) + 1; p.store.stopsMinedWrites() && p.store.prunedStatistics.Load() != due {
		started = time.Now()
		ran, err := p.store.refreshStatistics(ctx, height)
		timed("statistics", started)

		if err != nil {
			fail("statistics", err)
		} else if ran {
			p.store.prunedStatistics.Store(due)
		}
	}

	// LAST, and unconditional: every session reaches this, regardless of height or
	// journalRetention. It is also deliberately once per session rather than looped: a
	// REINDEX CONCURRENTLY on a big partition can run for minutes, so this call returning is
	// not "the index is now clean", it is "at most one rebuild is in flight". The next
	// block's pruner call runs this again and finds whichever partition is now worst --
	// including the one just finished, back near the 31.5-byte floor -- so the schedule
	// catches up over a run of blocks rather than blocking this one.
	started = time.Now()
	_, err = p.store.rebuildOneBloatedUTXOIndex(ctx, p.store.utxoIndexDecider)
	timed("reindex", started)

	if err != nil {
		fail("reindex", err)
	}

	return 0, first
}

// AddObserver accepts and discards. Observers are notified when a pruning cycle completes,
// and nothing registers one: the SQL pruner's AddObserver is also a no-op and
// services/pruner/server.go never calls it.
func (journalPruner) AddObserver(_ pruner.Observer) {
	// Deliberately empty: nothing registers an observer, and the SQL store's
	// AddObserver is a no-op for the same reason. Storing one here would be dead
	// state that reads as a working notification path.
}

// Stamper returns the store itself: its UTXOs get their block from the deep pass that the
// pruner service's stamp worker drives, and the store implements every step of it.
func (s *Store) Stamper() pruner.Stamper {
	return s
}

// GetPrunerService satisfies pruner.PrunerServiceProvider.
//
// The pruner service is mandatory: services/pruner/server.go type-asserts the UTXO store
// to this interface and refuses to start without it, taking the whole daemon down. It is a
// real value rather than a nil, even though the provider interface documents nil as
// meaning "unsupported", because services/pruner/server.go stores the result and uses it
// without a nil check.
func (s *Store) GetPrunerService() (pruner.Service, error) {
	return journalPruner{store: s}, nil
}

// horizonReadTimeout bounds the catalog read at the end of a prune pass. The read runs even when
// the pass's own context has ended, so a pass that failed on its deadline still reports where
// reclaim stands.
const horizonReadTimeout = 10 * time.Second

// reclaimTables are the tables the prune pass reclaims by dropping partitions.
var reclaimTables = []string{"tx_body", "spend_journal", "conflict_children", "tx_mined"}

// tableHorizon is the oldest partition a table holds, and for tx_mined whether the stamp finished
// it and at which height.
type tableHorizon struct {
	oldest    uint32
	stamped   bool
	stampedAt uint32
}

// observeReclaimHorizons sets utxoset_prune_retained_from_height and utxoset_prune_overdue_blocks
// for every reclaimed table from one catalog read. The gauges change only once the whole read is
// in hand, so a failed read leaves all of them as they were. A table with no partition has
// nothing overdue and no first height to report.
func (s *Store) observeReclaimHorizons(ctx context.Context, height uint32) error {
	const readHorizonsErr = "[utxoset] read reclaim horizons"
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), horizonReadTimeout)
	defer cancel()

	// A read of the catalog, which runs with the planner's scans on.
	dbTx, err := scanByDesign(ctx, s.pool)
	if err != nil {
		return errors.NewStorageError(readHorizonsErr, err)
	}

	defer rollbackScanTx(dbTx)

	rows, err := dbTx.Query(ctx, reclaimHorizonSQL, int64(s.widths.TxMined))
	if err != nil {
		return errors.NewStorageError(readHorizonsErr, err)
	}

	held := map[string]tableHorizon{}

	for rows.Next() {
		var (
			table     string
			oldest    int64
			stampedAt *int32
		)

		if err := rows.Scan(&table, &oldest, &stampedAt); err != nil {
			rows.Close()
			return errors.NewStorageError("[utxoset] scan reclaim horizon", err)
		}

		h := tableHorizon{oldest: uint32(oldest)} //nolint:gosec // a partition number fits a height
		if stampedAt != nil {
			h.stamped, h.stampedAt = true, uint32(*stampedAt) //nolint:gosec // heights are never negative
		}

		held[table] = h
	}

	rows.Close()

	if err := rows.Err(); err != nil {
		return errors.NewStorageError(readHorizonsErr, err)
	}

	for _, table := range reclaimTables {
		h, ok := held[table]
		if !ok {
			retainedFromHeight.DeleteLabelValues(table)
			reclaimOverdue.WithLabelValues(table).Set(0)

			continue
		}

		from, overdue := s.reclaimStanding(table, h, height)
		retainedFromHeight.WithLabelValues(table).Set(float64(from))
		reclaimOverdue.WithLabelValues(table).Set(float64(overdue))
	}

	return nil
}

// reclaimStanding is where one table's reclaim stands at the pruner's height: the first height its
// oldest partition covers, and how many blocks that partition is past the height its drop rule
// makes it due. The rules are the drop functions'. A tx_body partition is due once the height less
// the body retention reaches the partition's end, and a spend_journal or conflict_children
// partition the same with the journal retention. A tx_mined partition is due at stamped_at plus
// the undo lifetime. Below utxostore_laneMigration lanes an unstamped one is not due yet, and the
// stamp's own lag reports it; at lanes its stamped_at is lanesStampedAt. The
// tables the retain-indefinitely setting keeps are never overdue.
func (s *Store) reclaimStanding(table string, h tableHorizon, height uint32) (from, overdue uint32) {
	switch table {
	case "tx_body":
		from = h.oldest * s.widths.TxBody

		return from, overdueBlocks(heightLess(height, s.bodyRetention), from+s.widths.TxBody)

	case "tx_mined":
		from = h.oldest * s.widths.TxMined
		if s.retainIndefinitely || (!h.stamped && !s.stopsMinedWrites()) {
			return from, 0
		}

		stampedAt := h.stampedAt
		if !h.stamped {
			stampedAt = s.lanesStampedAt(h.oldest)
		}

		return from, overdueBlocks(height, stampedAt+s.undoMaxLife())

	default:
		from = h.oldest * s.widths.SpendJournal
		if s.retainIndefinitely {
			return from, 0
		}

		return from, overdueBlocks(heightLess(height, s.journalKeep()), from+s.widths.SpendJournal)
	}
}

// heightLess is height less retention, or zero below it.
func heightLess(height, retention uint32) uint32 {
	if height < retention {
		return 0
	}

	return height - retention
}

// overdueBlocks is how many blocks height is past due, counting the due height itself as one.
func overdueBlocks(height, due uint32) uint32 {
	if height < due {
		return 0
	}

	return height - due + 1
}
