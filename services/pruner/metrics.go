package pruner

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	prunerDuration *prometheus.HistogramVec
	prunerSkipped  *prometheus.CounterVec
	prunerErrors   *prometheus.CounterVec
	// prunerLaneFloors counts lanes by what the lane floor writer did with their floor
	prunerLaneFloors *prometheus.CounterVec

	// Pruner operation metrics
	prunerUpdatingParents  prometheus.Counter
	prunerDeletingChildren prometheus.Counter
	prunerCurrentHeight    prometheus.Gauge
	prunerActive           prometheus.Gauge
	// prunerPreserveParentsFailing counts consecutive cycles whose Phase 1 failed; Phase 2
	// deletes nothing while it is above zero, so alert when it stays up
	prunerPreserveParentsFailing prometheus.Gauge

	// Create-first sweep metrics
	prunerCreatingBacklog       prometheus.Gauge
	prunerCreatingSweepFailures prometheus.Counter

	prunerCreatingSweepHandOffPending prometheus.Gauge
	prunerCreatingSweepListed         prometheus.Gauge
	prunerCreatingSweepHandOffDropped prometheus.Counter

	// Blob deletion metrics
	blobDeletionScheduledTotal  *prometheus.CounterVec
	blobDeletionCancelledTotal  *prometheus.CounterVec
	blobDeletionProcessedTotal  prometheus.Counter
	blobDeletionNotFoundTotal   *prometheus.CounterVec
	blobDeletionErrorsTotal     *prometheus.CounterVec
	blobDeletionDurationSeconds *prometheus.HistogramVec
	blobDeletionPendingGauge    prometheus.Gauge

	// Stamp worker metrics. Section 12 of the block-facts design names each one.
	stampDrains           *prometheus.CounterVec // by outcome
	stampWakesSkipped     *prometheus.CounterVec // by reason
	stampAncestryRejected *prometheus.CounterVec // by the check that failed
	stampDrainsAbandoned  prometheus.Counter
	stampStaleAnchorHints prometheus.Counter
	stampTimerDrains      prometheus.Counter
	stampResidualLag      prometheus.Gauge
	stampDrainStarted     prometheus.Gauge
	stampCompleteFloor    prometheus.Gauge
	stampWindowsPerDrain  prometheus.Histogram
	stampPagesPerDrain    prometheus.Histogram
	stampDrainDuration    prometheus.Histogram

	prometheusMetricsInitOnce sync.Once
)

// initPrometheusMetrics initializes all Prometheus metrics for the pruner service.
// This function uses sync.Once to ensure metrics are only initialized once,
// regardless of how many times it's called, preventing duplicate metric registration errors.
func initPrometheusMetrics() {
	prometheusMetricsInitOnce.Do(_initPrometheusMetrics)
}

// _initPrometheusMetrics is the internal implementation that registers all Prometheus metrics
// used by the pruner service. Metrics track:
// - Duration of pruner operations (preserve_parents, expire_preservations, dah_pruner)
// - Operations skipped due to various conditions
// - Successfully processed operations
// - Errors during pruner operations
func _initPrometheusMetrics() {
	prunerDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "duration_seconds",
			Help:      "Duration of pruner operations in seconds",
			Buckets:   prometheus.ExponentialBuckets(1, 2, 10), // 1s to ~17 minutes
		},
		[]string{"operation"}, // "preserve_parents", "expire_preservations", "dah_pruner"
	)

	prunerSkipped = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "skipped_total",
			Help:      "Number of pruner operations skipped",
		},
		[]string{"reason"}, // "block_assembly_timeout", "below_min_height", "fsm_error", "catchup_mode", "preserve_parents_failed"
	)

	prunerErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "errors_total",
			Help:      "Total number of pruner errors",
		},
		[]string{"operation"}, // "preserve_parents", "expire_preservations", "dah_pruner"
	)

	prunerLaneFloors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "lane_floors_total",
			Help:      "Lanes the lane floor writer computed a floor for, by outcome: moved, unchanged (stored again at the new anchor), or refused (no floor could be made)",
		},
		[]string{"outcome"},
	)

	prunerUpdatingParents = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "updating_parents_total",
			Help:      "Total number of unmined transactions whose parents were preserved",
		},
	)

	prunerDeletingChildren = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "deleting_children_total",
			Help:      "Total number of records deleted by the DAH pruner",
		},
	)

	prunerCurrentHeight = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "current_height",
			Help:      "Current block height reached by the pruner",
		},
	)

	prunerActive = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "active",
			Help:      "Whether the pruner is currently active (1) or idle (0)",
		},
	)

	prunerPreserveParentsFailing = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "preserve_parents_consecutive_failures",
			Help:      "Consecutive pruner cycles whose parent preservation (phase 1) failed; nothing is deleted while above zero",
		},
	)

	prunerCreatingBacklog = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "creating_backlog",
			Help:      "Number of stale create-first 'creating' transactions found by the most recent sweep pass (an approximation of the outstanding-creating backlog; capped at the per-pass limit)",
		},
	)

	prunerCreatingSweepFailures = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "creating_sweep_failures_total",
			Help:      "Total create-first records the sweep could not roll forward (left creating for a later pass); a sustained non-zero rate means records are stuck (e.g. a permanently locked parent)",
		},
	)

	prunerCreatingSweepListed = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "creating_sweep_listed",
			Help:      "At utxostore_laneMigration=lanes, creating records the sweep found and keeps on its in-memory list until they are gone or no longer creating",
		},
	)

	prunerCreatingSweepHandOffPending = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "creating_sweep_handoff_pending",
			Help:      "Records the creating sweep rolled forward whose announce to block assembly or unlock is still owed; one that was locked stays so until a later pass or a block assembly reload completes it",
		},
	)

	prunerCreatingSweepHandOffDropped = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "creating_sweep_handoff_dropped_total",
			Help:      "Records dropped from the full retry list of the creating sweep; block assembly's reload at start or reset still announces and unlocks them",
		},
	)

	// Blob deletion metrics
	blobDeletionScheduledTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "blob_deletion_scheduled_total",
			Help:      "Total blob deletions scheduled",
		},
		[]string{"store_id"},
	)

	blobDeletionCancelledTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "blob_deletion_cancelled_total",
			Help:      "Total blob deletions cancelled",
		},
		[]string{"store_id"},
	)

	blobDeletionProcessedTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "blob_deletion_processed_total",
			Help:      "Total blobs successfully deleted from disk",
		},
	)

	blobDeletionNotFoundTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "blob_deletion_not_found_best_effort_total",
			Help:      "Best-effort count of missing-file deletions whose batch completion response reached the pruner. A committed deletion may be missed if its response is lost. A sustained high rate may indicate a volume mount misconfiguration.",
		},
		[]string{"store_id"},
	)

	blobDeletionErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "blob_deletion_errors_total",
			Help:      "Total blob deletion errors",
		},
		[]string{"store_id"},
	)

	blobDeletionDurationSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "blob_deletion_duration_seconds",
			Help:      "Blob deletion duration",
			Buckets:   prometheus.ExponentialBuckets(0.001, 2, 15),
		},
		[]string{"store_id"},
	)

	blobDeletionPendingGauge = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "pruner",
			Name:      "blob_deletion_pending",
			Help:      "Number of pending deletions in queue",
		},
	)

	stampDrains = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pruner_stamp_drains_total",
			Help: "Stamp drains run by the pruner's stamp worker, by how each one ended",
		},
		[]string{"outcome"}, // completed, nothing_stampable, abandoned, ancestry_rejected, error
	)

	stampWakesSkipped = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pruner_stamp_wakes_skipped_total",
			Help: "Stamp worker wakes that ran no drain, by reason",
		},
		[]string{"reason"}, // no_chain_client, lock_held, below_min_height, catchup_mode, fsm_error, block_assembly_timeout
	)

	stampAncestryRejected = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pruner_stamp_ancestry_rejected_total",
			Help: "Chain answers the stamp worker could not prove, by the check that failed",
		},
		[]string{"check"},
	)

	stampDrainsAbandoned = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "pruner_stamp_drains_abandoned_total",
			Help: "Stamp drains abandoned mid-drain because the best chain switched branches",
		},
	)

	stampStaleAnchorHints = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "pruner_stamp_stale_anchor_hints_total",
			Help: "Notifications whose block was no longer on the best chain when the drain started",
		},
	)

	stampTimerDrains = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "pruner_stamp_timer_drains_total",
			Help: "Stamp drains started by the retry timer rather than a notification; healthy value at the tip is zero",
		},
	)

	stampResidualLag = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "pruner_stamp_residual_lag_windows",
			Help: "Partitions stampable at the live tip with no completion record, read as the last drain exited",
		},
	)

	stampDrainStarted = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "pruner_stamp_drain_started_seconds",
			Help: "Unix time the drain in progress started, or zero when no drain is open",
		},
	)

	stampCompleteFloor = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "pruner_stamp_complete_floor_height",
			Help: "First height the stamp has not completed, from the last successful read as a drain exited (0 until the first); the tip less this is how far the stamp trails",
		},
	)

	stampWindowsPerDrain = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "pruner_stamp_windows_per_drain",
			Help:    "Partitions completed by one drain",
			Buckets: prometheus.ExponentialBuckets(1, 2, 8), // 1 to 128
		},
	)

	stampPagesPerDrain = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "pruner_stamp_pages_per_drain",
			Help:    "Pages committed by one drain",
			Buckets: prometheus.ExponentialBuckets(1, 4, 8), // 1 to 16384
		},
	)

	// Every outcome and skip reason is exported at zero from the start, so the first one after a
	// restart shows in increase() rather than being born at one, provided a scrape saw the zero.
	for _, outcome := range []string{"completed", "nothing_stampable", "abandoned", "ancestry_rejected", "error"} {
		stampDrains.WithLabelValues(outcome)
	}

	for _, reason := range []string{"no_chain_client", "lock_held", "below_min_height", "catchup_mode", "fsm_error", "block_assembly_timeout"} {
		stampWakesSkipped.WithLabelValues(reason)
	}

	stampDrainDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "pruner_stamp_drain_seconds",
			Help:    "Wall time of one drain, open to close",
			Buckets: prometheus.ExponentialBuckets(0.1, 2, 14), // 0.1s to ~14 minutes
		},
	)
}
