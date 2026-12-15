package utxoset

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// The two guard counters of the containment build. Both are named exactly as the design names
// them, with no namespace prefix, so a dashboard or an abort criterion written from the design
// finds them by the same string.
//
// They are registered at package load rather than behind a sync.Once like the other stores'
// metrics, because nothing here is optional: a Store that exists writes them, and a test that
// reads one must find it registered whether or not a Store was ever opened.
var (
	// noIdentityReached counts an un-mine or a mark-off that reached a non-coinbase
	// transaction which has containment and no identity row. Such a transaction was created
	// through the block path at or below the checkpoint, was seeded, or has been stamped, and
	// no chain change the node admits should ever un-mine or mark off any of those. The
	// un-mine has by then deleted that transaction's only payload, so the counter must stay at
	// zero and is an abort criterion of the soak. Labelled by the operation that reached it.
	noIdentityReached = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "utxoset_no_identity_reached_total",
		Help: "Un-mines and mark-offs that reached a non-coinbase transaction with containment and no identity row",
	}, []string{"op"})

	// The stamp's counters. Their healthy values at or below the checkpoint are stated where
	// they matter: below it tx_ident is empty, so pages stamp nothing and every no-winner and
	// suspect count is expected to be zero. A non-zero value there is an abort criterion of the
	// soak.
	stampWindows = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_windows_total",
		Help: "tx_mined partitions whose stamp completed",
	})
	stampPages = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_pages_total",
		Help: "Stamp pages committed",
	})
	stampPagesNoIdentity = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_pages_no_identity_total",
		Help: "Stamp pages skipped because their slab has no identity row; also counted in utxoset_stamp_pages_total",
	})
	stampUTXOs = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_utxos_total",
		Help: "Live UTXOs the stamp wrote a block onto",
	})
	stampIdentityDeleted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_identity_deleted_total",
		Help: "Identity rows the stamp deleted, one per transaction stamped",
	})
	stampLosersDeleted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_losers_deleted_total",
		Help: "Containment rows of blocks that lost a fork, deleted by the stamp's first step",
	})
	// stampNoWinner splits a transaction with no winner in its partition by marker. Set is normal:
	// the transaction is unmined again. Null alarms: the transaction believes itself mined and
	// no chain-confirmed row exists for it anywhere, so the stamp set its marker.
	stampNoWinner = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "utxoset_stamp_no_winner_total",
		Help: "Transactions with no winning containment row, by the state of their unmined marker",
	}, []string{"marker"})
	stampWinnerMarkerSet = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_winner_marker_set_total",
		Help: "Stamped transactions whose unmined marker was still set, the harmless direction of a wrong marker",
	})
	stampSuspectsDeferred = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_suspects_deferred_total",
		Help: "Suspects not judged because a block between the partition and the anchor had mined_set false",
	})
	stampFenceLockTimeouts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_fence_lock_timeouts_total",
		Help: "Attempts at the stamp's first step that gave up waiting for the exclusive fence lock",
	})
	stampMissingWindows = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_missing_window_total",
		Help: "Partitions with no table that the stamp advanced past as empty",
	})
	stampNotMinedAborts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_not_mined_aborts_total",
		Help: "Partitions not stamped this drain because a main-chain block in them had mined_set false",
	})
	stampTwoWinners = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_two_winners_total",
		Help: "Pages rolled back because a transaction had two winning containment rows in one partition",
	})
	stampAuditViolations = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_audit_violations_total",
		Help: "Sampled winners found with an identity row left or a live UTXO at (0,0) after the stamp; the partition does not complete",
	})
	stampAuditDisagreements = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_audit_disagreements_total",
		Help: "Sampled live UTXOs whose pair is not the winner's",
	})
	stampCompletionMissing = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_stamp_completion_missing_total",
		Help: "Partitions below the stamp-complete floor with no completion record, or a completion floor that moved under a drain; must stay at zero",
	})
	stampDrainsSkipped = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "utxoset_stamp_drains_skipped_total",
		Help: "Drains not run, by reason",
	}, []string{"reason"})

	// The drop's counters.
	dropHeldByUndo = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_window_drop_held_by_undo_total",
		Help: "tx_mined partitions due to drop but held because an attached undo partition covers a height below their stamped_at",
	})
	dropRefused = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_window_drop_refused_total",
		Help: "tx_mined partition drops refused by the pre-drop check: an identity row is still joined to a row of the partition",
	})
	dropDetachWaits = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_window_detach_waits_total",
		Help: "tx_mined partition detaches that did not finish within the timeout and were retried next block",
	})
	dropDetachRecovered = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_window_detach_recovered_total",
		Help: "tx_mined partitions found pending detach or already detached by an interrupted drop, and finished",
	})
	pruneStepErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "utxoset_prune_step_errors_total",
		Help: "Errors from one step of the prune pass, which does not stop the other steps",
	}, []string{"step"})
	retainIndefinitelyGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "utxoset_retain_indefinitely",
		Help: "1 while the operator has asked for every tx_mined partition and undo partition to be kept; the stamp still runs",
	})

	// The prune pass's reclaim, in the units it works in: partitions, carried rows and index
	// rebuilds, never "records deleted", which this store does not do. The counters come from
	// what the pass already holds (a returned count, RowsAffected), so they cost no query; the two
	// horizon gauges come from one catalog read at the end of each pass.
	pruneStepSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "utxoset_prune_step_seconds",
		Help:    "Wall time of one step of the prune pass, failed runs included, labelled like utxoset_prune_step_errors_total",
		Buckets: prometheus.ExponentialBuckets(0.001, 4, 11), // 1 ms to ~17 minutes
	}, []string{"step"})
	partitionsDropped = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "utxoset_prune_partitions_dropped_total",
		Help: "Partitions the prune pass dropped, by parent table",
	}, []string{"table"})
	bodiesCarried = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "utxoset_prune_bodies_carried_total",
		Help: "Transaction bodies copied into tx_body_carry ahead of their partition's drop, by why they are still needed",
	}, []string{"reason"})
	carriedBodiesReclaimed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_prune_carried_bodies_reclaimed_total",
		Help: "Bodies deleted from tx_body_carry once their transaction was mined past the body horizon",
	})
	spendsCarriedForward = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_prune_spends_carried_forward_total",
		Help: "Spend journal rows moved out of a retiring partition into a live one, for spenders still waiting or recently mined",
	})
	indexRebuilds = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_prune_index_rebuilds_total",
		Help: "Bloated UTXO indexes the prune pass rebuilt with REINDEX CONCURRENTLY",
	})
	retainedFromHeight = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "utxoset_prune_retained_from_height",
		Help: "First block height of the oldest partition the table still holds, read from the catalog at the end of each prune pass",
	}, []string{"table"})
	reclaimOverdue = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "utxoset_prune_overdue_blocks",
		Help: "Blocks since the table's oldest partition became due to drop; zero while the prune pass keeps up",
	}, []string{"table"})
)

// Every label value these counters and histograms can take is exported at zero from the start.
// A labelled series is otherwise born at its first event, already at one, and increase() over it
// never shows that event: the first prune step error, drop or stamp alarm after a restart would be
// invisible on the dashboard. With the zero exported, an event after the first scrape shows; one
// before it still cannot. The two gauge families are left out on purpose: the first prune pass's
// catalog read sets them.
func init() {
	for _, step := range []string{"ahead", "bodies", "undo", "containment", "reindex", "horizon"} {
		pruneStepSeconds.WithLabelValues(step)
		pruneStepErrors.WithLabelValues(step)
	}

	for _, table := range []string{"tx_body", "spend_journal", "conflict_children", "tx_mined"} {
		partitionsDropped.WithLabelValues(table)
	}

	for _, reason := range []string{"unmined", "recently_mined"} {
		bodiesCarried.WithLabelValues(reason)
	}

	for _, marker := range []string{"set", "null"} {
		stampNoWinner.WithLabelValues(marker)
	}

	for _, op := range []string{"un_mine", "mark_off"} {
		noIdentityReached.WithLabelValues(op)
	}

	stampDrainsSkipped.WithLabelValues("lock_held")
}

// laneStoreName labels this store's lane position counters.
const laneStoreName = "utxoset"

// copyFallbacks counts the COPYs of new rows that hit a unique violation and were rerun on the
// ON CONFLICT statement, by table. On tx_ident it should stay at zero: the claim's probe runs under
// the advisory lock every identity writer takes, so a fallback there means a writer skipped it. On
// tx_mined it counts a containment row another writer inserted between SetMinedMulti's probe and
// its COPY, which the fallback absorbs.
var copyFallbacks = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "utxoset_copy_fallbacks_total",
	Help: "COPYs of new rows that hit a unique violation and were rerun on the ON CONFLICT statement, by table",
}, []string{"table"})
