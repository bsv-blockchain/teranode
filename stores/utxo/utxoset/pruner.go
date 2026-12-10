package utxoset

import (
	"context"
	"time"

	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
)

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
// worker through the Stamper interface in stamp.go, never in front of a drop.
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

// Prune drops the bodies, undo partitions and tx_mined partitions that are due at this height,
// then rebuilds at most one bloated UTXO index.
//
// The height is the tip, not a retention-adjusted one, so the retention is applied here.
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
// sweep, which this store does not have: nothing here deletes a row at all, it drops
// partitions. Reporting dropped partitions in that counter would put two different units in
// one metric, so they are logged and counted in utxoset_prune_partitions_dropped_total instead.
func (p journalPruner) Prune(ctx context.Context, height uint32, _ string) (int64, error) {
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

	// The body horizon and the journal horizon are DIFFERENT numbers, 288 against 1440, so
	// the two reclaims must not be gated behind one another. Doing so left the bodies
	// unreclaimed for the whole of early sync, which is exactly when the disk is tightest.
	started := time.Now()
	bodies, err := p.store.dropTxBodyWindowsBelow(ctx, height)
	timed("bodies", started)

	if err != nil {
		fail("bodies", err)
	} else if bodies > 0 {
		p.store.logger.Infof("[utxoset] pruner dropped %d tx_body partitions past the %d-block horizon",
			bodies, p.store.bodyRetention)
	}

	// Undo partitions first, then tx_mined partitions, for the reason above. The undo drop is
	// gated on journalRetention: below it nothing has aged out. That gate does NOT extend to
	// the UTXO-index rebuild -- a UTXO index can already be bloated on a chain three blocks
	// deep, and every dev/test net and every from-scratch sync spends most of its life below
	// the journal retention.
	if !p.store.retainIndefinitely && height > p.store.journalRetention {
		started = time.Now()
		leaves, err := p.store.dropSpendJournalPartitionsBelow(ctx, height-p.store.journalRetention)
		timed("undo", started)

		if err != nil {
			fail("undo", err)
		} else if leaves > 0 {
			p.store.logger.Infof("[utxoset] pruner dropped %d spend-journal and conflict partitions below height %d",
				leaves, height-p.store.journalRetention)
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

// observeRetention records where a table's reclaim stands after a drop pass. oldest is the first
// partition left and width its size in blocks. reclaimAt is the height the drop rule compares
// with, the pruner height less the table's retention: partition p goes once reclaimAt reaches
// (p+1)*width, so a partition still there at that point is overdue by one block, and by one more
// for every block after.
func observeRetention(table string, oldest, width, reclaimAt uint32) {
	retainedFromHeight.WithLabelValues(table).Set(float64(oldest * width))
	reclaimOverdue.WithLabelValues(table).Set(float64(overdueBlocks(reclaimAt, (oldest+1)*width)))
}

// overdueBlocks is how many blocks height is past due, counting the due height itself as one.
func overdueBlocks(height, due uint32) uint32 {
	if height < due {
		return 0
	}

	return height - due + 1
}
