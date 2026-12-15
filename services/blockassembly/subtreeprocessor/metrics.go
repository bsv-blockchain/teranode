// Package subtreeprocessor provides functionality for processing transaction subtrees in Teranode.
package subtreeprocessor

import (
	"sync"

	"github.com/bsv-blockchain/teranode/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Prometheus metrics variables for monitoring subtree processor operations
// These metrics provide comprehensive observability into the performance and behavior
// of the subtree processor component, including transaction processing rates,
// block movement operations, and state transitions. They are essential for
// performance monitoring, troubleshooting, and capacity planning.
var (
	prometheusSubtreeProcessorAddTx                    prometheus.Counter
	prometheusSubtreeProcessorMoveForwardBlock         prometheus.Counter
	prometheusSubtreeProcessorMoveForwardBlockDuration prometheus.Histogram
	prometheusSubtreeProcessorMoveBackBlock            prometheus.Counter
	// prometheusSubtreeProcessorMoveBackBlocks               prometheus.Counter
	prometheusSubtreeProcessorMoveBackBlockDuration prometheus.Histogram
	// prometheusSubtreeProcessorMoveBackBlocksDuration       prometheus.Histogram
	prometheusSubtreeProcessorProcessCoinbaseTx            prometheus.Counter
	prometheusSubtreeProcessorProcessCoinbaseTxDuration    prometheus.Histogram
	prometheusSubtreeProcessorCreateTransactionMap         prometheus.Counter
	prometheusSubtreeProcessorCreateTransactionMapDuration prometheus.Histogram
	prometheusSubtreeProcessorRemoveTx                     prometheus.Histogram
	prometheusSubtreeProcessorReset                        prometheus.Histogram

	// prometheusSubtreeProcessorReorgPhase is the wall time of each phase of a fork reorg
	// (op="reorgBlocks"), of a reset (op="reset") and, with the fast path on, of the drain that runs
	// after the reorg has answered (op="reorgDrain", phase fast_drain); see phaseTimer.
	prometheusSubtreeProcessorReorgPhase *prometheus.HistogramVec

	// prometheusSubtreeProcessorReorgTipToStart is the time from the start of the block-announcement
	// pass behind a fork reorg to the processor starting it, the processor's queue wait included. It is not a phase of reorg_phase_seconds: those add up to the reorg's total, and
	// this wait comes before it.
	prometheusSubtreeProcessorReorgTipToStart prometheus.Histogram

	// prometheusSubtreeProcessorReorgFastPathDeclined counts the fork reorgs the in-place fast path
	// (blockassembly_reorgFastPath) declined before it changed anything, by the first check that failed.
	// prometheusSubtreeProcessorReorgFastPathApplied counts the ones it applied.
	prometheusSubtreeProcessorReorgFastPathDeclined *prometheus.CounterVec
	prometheusSubtreeProcessorReorgFastPathApplied  prometheus.Counter

	prometheusSubtreeProcessorDynamicSubtreeSize prometheus.Gauge

	// prometheusSubtreeProcessorStoredPrefixOldestUnstored is the age in seconds of the oldest
	// chained subtree that is not in the stored set, 0 when every chained subtree is stored. It
	// grows while a template stays cut short: the alert on a stored prefix that does not advance.
	prometheusSubtreeProcessorStoredPrefixOldestUnstored prometheus.Gauge

	// prometheusSubtreeProcessorBlockMaxSizeResizes counts re-chunks of the queue because
	// the first subtree exceeded blockmaxsize. A resize lasts for one block, so a steadily
	// rising count means it repeats every block, each time rebuilding and storing the queue.
	prometheusSubtreeProcessorBlockMaxSizeResizes prometheus.Counter
	prometheusSubtreeProcessorCurrentState        prometheus.Gauge
	prometheusBlockAssemblySubtreeCompleteHist    prometheus.Histogram
	prometheusSubtreeProcessorDequeuedTxs         prometheus.Counter
	prometheusSubtreeProcessorDiskMapEntries      prometheus.Gauge
	prometheusSubtreeProcessorDiskMapFilterRAM    prometheus.Gauge
	prometheusSubtreeProcessorDiskMapDiskWritten  prometheus.Gauge

	// prometheusSubtreeProcessorOversizeBatchAdmitted counts batches larger than the
	// whole item cap admitted alone onto an otherwise empty ingest queue. Such a batch
	// can never satisfy a reservation, so refusing it would wedge that producer
	// permanently; admitting it lets the cap be transiently exceeded by one batch. A
	// non-zero value means a client's batch size is above this pod's normalized cap.
	prometheusSubtreeProcessorOversizeBatchAdmitted prometheus.Counter

	// prometheusSubtreeProcessorTxEraDropped counts transactions kept out of the template
	// because they were validated under other consensus rules than the next block's, or
	// descend from one that was.
	prometheusSubtreeProcessorTxEraDropped prometheus.Counter

	// The running cap's metrics (running_cap.go).
	prometheusRunningCapOver                  prometheus.Gauge
	prometheusRunningCapArrivals              *prometheus.CounterVec
	prometheusRunningCapDropped               *prometheus.CounterVec
	prometheusRunningCapDroppedSet            prometheus.Gauge
	prometheusRunningCapLockFailures          prometheus.Counter
	prometheusRunningCapReadFailures          prometheus.Counter
	prometheusRunningCapReadmitReadFailures   prometheus.Counter
	prometheusRunningCapReadmitUnlockFailures prometheus.Counter

	// prometheusSubtreeProcessorLateMinedDropped counts handed-off transactions dropped, on arrival
	// or when placed, because a block applied within blockassembly_minedTxSetRetention, plus any
	// double-spend window, already mined them.
	prometheusSubtreeProcessorLateMinedDropped prometheus.Counter

	// prometheusSubtreeProcessorDiskTxMapErrors counts disk tx map storage errors
	// that surface after an operation's commit point, where the underlying state
	// change has already been applied and cannot be rolled back. These are logged
	// rather than returned to the caller (returning would desync callers that
	// treat an error as "not applied" from state that already reflects it); the
	// "where" label identifies the reporting site for troubleshooting.
	prometheusSubtreeProcessorDiskTxMapErrors *prometheus.CounterVec

	// prometheusTxMetaDeleteDropped counts txmeta DELETEs TxMetaEvictor could not
	// publish. Each one leaves subtree validation caching a demoted tx as
	// non-conflicting until the cache rotates it out.
	prometheusTxMetaDeleteDropped prometheus.Counter

	// prometheusReorgDeletedTxsVanished counts txs a move-back locked and meant to save for
	// restoration that were gone from the store by the time they were read back, with no copy in
	// an earlier saved file. They are missing from the restoration file.
	prometheusReorgDeletedTxsVanished prometheus.Counter
)

var (
	prometheusMetricsInitOnce sync.Once
)

// initPrometheusMetrics initializes all Prometheus metrics for the subtree processor.
// This function is called once during package initialization to ensure that
// all metrics are properly registered before any operations occur.
// It leverages sync.Once to guarantee that the initialization happens exactly once,
// even in concurrent environments.
func initPrometheusMetrics() {
	prometheusMetricsInitOnce.Do(_initPrometheusMetrics)
}

// _initPrometheusMetrics is the actual implementation of metrics initialization.
// It creates and registers all Prometheus metrics used by the subtree processor,
// configuring each with appropriate namespace, subsystem, name, and help text.
// The metrics cover various aspects of subtree processing including transaction
// addition, block movements, and performance timing for critical operations.
func _initPrometheusMetrics() {
	prometheusSubtreeProcessorAddTx = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "add_tx",
			Help:      "Number of times a tx is added in subtree processor",
		},
	)

	prometheusSubtreeProcessorMoveForwardBlock = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "move_forward",
			Help:      "Number of times a block is moved up in subtree processor",
		},
	)

	prometheusSubtreeProcessorMoveForwardBlockDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "move_forward_duration",
			Help:      "Histogram of moving up block in subtree processor",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusSubtreeProcessorMoveBackBlock = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "move_back",
			Help:      "Number of times a block is moved down in subtree processor",
		},
	)

	prometheusSubtreeProcessorMoveBackBlockDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "move_back_duration",
			Help:      "Histogram of moving down block in subtree processor",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	// prometheusSubtreeProcessorMoveBackBlocks = promauto.NewCounter(
	// 	prometheus.CounterOpts{
	// 		Namespace: "subtreeprocessor",
	// 		Name:      "move_back_blocks",
	// 		Help:      "Number of times multple blocks moved down in subtree processor",
	// 	},
	// )

	// prometheusSubtreeProcessorMoveBackBlocksDuration = promauto.NewHistogram(
	// 	prometheus.HistogramOpts{
	// 		Namespace: "subtreeprocessor",
	// 		Name:      "move_back_blocks_duration_seconds",
	// 		Help:      "Duration of moving down blocks in subtree processor",
	// 		Buckets:   util.MetricsBucketsSeconds,
	// 	},
	// )

	prometheusSubtreeProcessorProcessCoinbaseTx = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "process_coinbase_tx",
			Help:      "Number of times a coinbase tx is processed in subtree processor",
		},
	)

	prometheusSubtreeProcessorProcessCoinbaseTxDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "process_coinbase_tx_duration",
			Help:      "Duration of processing coinbase tx in subtree processor",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusSubtreeProcessorCreateTransactionMap = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "transaction_map",
			Help:      "Number of times a transaction map is created in subtree processor",
		},
	)

	prometheusSubtreeProcessorCreateTransactionMapDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "transaction_map_duration",
			Help:      "Duration of creating transaction map in subtree processor",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusSubtreeProcessorRemoveTx = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "remove_tx",
			Help:      "Duration of removing tx in subtree processor",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusSubtreeProcessorReset = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "reset",
			Help:      "Duration of resetting subtree processor",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusSubtreeProcessorReorgPhase = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "reorg_phase_seconds",
			Help:      "Wall time of each phase of a fork reorg (op=reorgBlocks), reset (op=reset) or the fast path's drain after a reorg (op=reorgDrain)",
			Buckets:   prometheus.ExponentialBuckets(0.0001, 2, 25),
		},
		[]string{"op", "phase"},
	)

	prometheusSubtreeProcessorReorgTipToStart = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "reorg_tip_to_start_seconds",
			Help:      "Time from the start of the block-announcement pass that leads to a fork reorg (a tip change or a best-tip replay) to the processor starting that reorg",
			Buckets:   prometheus.ExponentialBuckets(0.01, 2, 19),
		},
	)

	prometheusSubtreeProcessorReorgFastPathDeclined = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "reorg_fast_path_declined_total",
			Help:      "Fork reorgs the in-place fast path declined before changing anything, by reason",
		},
		[]string{"reason"},
	)

	prometheusSubtreeProcessorReorgFastPathApplied = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "reorg_fast_path_applied_total",
			Help:      "Fork reorgs applied in place by the fast path",
		},
	)

	prometheusSubtreeProcessorDynamicSubtreeSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "dynamic_subtree_size",
			Help:      "Dynamic subtree size in number of transactions",
		},
	)

	prometheusSubtreeProcessorStoredPrefixOldestUnstored = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "stored_prefix_oldest_unstored_seconds",
			Help:      "Age of the oldest chained subtree not yet in the stored set, with blockassembly_storedPrefixTemplate on",
		},
	)

	prometheusSubtreeProcessorBlockMaxSizeResizes = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "blockmaxsize_resizes",
			Help:      "Number of times the queued subtrees were re-chunked because the first one exceeded blockmaxsize",
		},
	)

	prometheusSubtreeProcessorCurrentState = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "current_state",
			Help:      "Current state of the block assembly process",
		},
	)

	prometheusBlockAssemblySubtreeCompleteHist = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "subtree_complete",
			Help:      "Histogram of subtree completion duration in block assembly",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusSubtreeProcessorDequeuedTxs = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "dequeued_txs",
			Help:      "Number of transactions dequeued from subtree processor",
		},
	)

	prometheusSubtreeProcessorDiskMapEntries = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "diskmap_entries",
			Help:      "Number of entries in disk-backed transaction map",
		},
	)

	prometheusSubtreeProcessorDiskMapFilterRAM = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "diskmap_filter_ram_bytes",
			Help:      "Estimated in-RAM index memory in bytes for disk-backed transaction map",
		},
	)

	prometheusSubtreeProcessorDiskMapDiskWritten = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "diskmap_disk_written_bytes",
			Help:      "Data bytes written to disk for disk-backed transaction map",
		},
	)

	prometheusSubtreeProcessorOversizeBatchAdmitted = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "oversize_batch_admitted_total",
			Help:      "Number of batches larger than the whole item cap admitted alone onto an empty ingest queue",
		},
	)

	prometheusSubtreeProcessorLateMinedDropped = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "late_mined_dropped_total",
			Help:      "Number of handed-off transactions dropped, on arrival or when placed, because a block applied within blockassembly_minedTxSetRetention, plus any double-spend window, already mined them",
		},
	)

	prometheusRunningCapOver = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "running_cap_over",
			Help:      "Pooled transactions whose lane position was below their lane's cap grant at the last block that held transactions, so over the running cap; at shadow before the lane conversion and at lanes they are only counted",
		},
	)

	prometheusRunningCapArrivals = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "running_cap_arrivals_total",
			Help:      "Arriving transactions the running cap met, by reason (over_cap: lane position below its lane's cap grant; late_child: spends a hash the cap dropped; capped_parent: spends a parent unmined on the longest chain whose position is over the cap) and action (counted at shadow before the lane conversion and at lanes, refused at rows and at shadow once converted)",
		},
		[]string{"reason", "action"},
	)

	prometheusRunningCapDropped = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "running_cap_dropped_total",
			Help:      "Pooled transactions the running cap locked and took out of the pool, by kind (over_cap, or descendant of one)",
		},
		[]string{"kind"},
	)

	prometheusRunningCapDroppedSet = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "running_cap_dropped_set",
			Help:      "Hashes the running cap dropped and keeps, so an arriving child of one is refused",
		},
	)

	prometheusRunningCapLockFailures = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "running_cap_lock_failures_total",
			Help:      "Running cap lock calls that failed; the transactions stay as they were and the next block retries",
		},
	)

	prometheusRunningCapReadmitReadFailures = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "running_cap_readmit_read_failures_total",
			Help:      "Blocks after which the store read deciding whether dropped transactions may rejoin the pool failed; the next block retries",
		},
	)

	prometheusRunningCapReadmitUnlockFailures = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "running_cap_readmit_unlock_failures_total",
			Help:      "Unlock calls for dropped transactions put back in the pool that failed; the next block retries",
		},
	)

	prometheusRunningCapReadFailures = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "running_cap_read_failures_total",
			Help:      "Blocks whose lane cap could not be read, or, where the cap acts (not at lanes), had unknown lanes; the previous cap stands",
		},
	)

	prometheusSubtreeProcessorTxEraDropped = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "tx_era_dropped_total",
			Help:      "Number of transactions kept out of the template because they were validated under other consensus rules than the next block's, or because they descend from one that was",
		},
	)

	prometheusSubtreeProcessorDiskTxMapErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "disk_tx_map_errors_total",
			Help:      "Number of disk tx map storage errors reported after their operation's commit point",
		},
		[]string{"where"},
	)

	prometheusTxMetaDeleteDropped = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "txmeta_delete_dropped_total",
			Help:      "Txmeta cache DELETEs for txs demoted to conflicting that were dropped because the txmeta producer buffer was full or stopped",
		},
	)

	prometheusReorgDeletedTxsVanished = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreeprocessor",
			Name:      "reorg_deleted_txs_vanished_total",
			Help:      "Txs locked by a move-back that vanished before they were saved for restoration, so they are missing from the restoration file",
		},
	)
}

// reportDiskMapStats sets Prometheus gauges for the disk-backed transaction map.
func reportDiskMapStats(stats DiskMapStats) {
	prometheusSubtreeProcessorDiskMapEntries.Set(float64(stats.Entries))
	prometheusSubtreeProcessorDiskMapFilterRAM.Set(float64(stats.IndexMemBytes))
	prometheusSubtreeProcessorDiskMapDiskWritten.Set(float64(stats.DiskBytesWritten))
}

// clearDiskMapStats zeroes Prometheus gauges for the disk-backed transaction map.
func clearDiskMapStats() {
	prometheusSubtreeProcessorDiskMapEntries.Set(0)
	prometheusSubtreeProcessorDiskMapFilterRAM.Set(0)
	prometheusSubtreeProcessorDiskMapDiskWritten.Set(0)
}
