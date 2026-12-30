// Package blockassembly provides functionality for assembling Bitcoin blocks in Teranode.
package blockassembly

import (
	"sync"

	"github.com/bsv-blockchain/teranode/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Prometheus metrics variables for monitoring block assembly operations
// These metrics provide observability into the performance, throughput, and health
// of the block assembly service. They are used for monitoring system behavior,
// detecting anomalies, and analyzing performance patterns across various operations.
var (
	// prometheusBlockAssemblyHealth tracks health check calls
	prometheusBlockAssemblyHealth prometheus.Counter

	// prometheusBlockAssemblyAddTx measures transaction addition time
	prometheusBlockAssemblyAddTx prometheus.Histogram

	// prometheusBlockAssemblyAddCounter counts number of transactions added
	prometheusBlockAssemblyAddTxCounter prometheus.Counter

	// prometheusBlockAssemblyRemoveTx measures transaction removal time
	prometheusBlockAssemblyRemoveTx prometheus.Histogram

	// prometheusBlockAssemblyGetMiningCandidateDuration measures mining candidate retrieval time
	prometheusBlockAssemblyGetMiningCandidateDuration prometheus.Histogram

	// prometheusBlockAssemblySubmitMiningSolutionCh tracks mining solution submission queue size
	prometheusBlockAssemblySubmitMiningSolutionCh prometheus.Gauge

	// prometheusBlockAssemblySubmitMiningSolution measures mining solution submission time
	prometheusBlockAssemblySubmitMiningSolution prometheus.Histogram

	// Additional metrics for block assembler operations
	prometheusBlockAssemblerGetMiningCandidate        prometheus.Counter
	prometheusBlockAssemblerLastMiningCandidateTime   prometheus.Gauge
	prometheusBlockAssemblerCandidateTimeClockSkew    prometheus.Counter
	prometheusBlockAssemblerSubtreeCreated            prometheus.Counter
	prometheusBlockAssemblerTransactions              prometheus.Gauge
	prometheusBlockAssemblerQueuedTransactions        prometheus.Gauge
	prometheusBlockAssemblerSubtrees                  prometheus.Gauge
	prometheusBlockAssemblerTxMetaGetDuration         prometheus.Histogram
	prometheusBlockAssemblerReorg                     prometheus.Counter
	prometheusBlockAssemblerCatchUp                   prometheus.Counter
	prometheusBlockAssemblerReorgDuration             prometheus.Histogram
	prometheusBlockAssemblerGetReorgBlocksDuration    prometheus.Histogram
	prometheusBlockAssemblerUpdateBestBlock           prometheus.Histogram
	prometheusBlockAssemblyBestBlockHeight            prometheus.Gauge
	prometheusBlockAssemblyCurrentBlockHeight         prometheus.Gauge
	prometheusBlockAssemblyTipLagBlocks               prometheus.Gauge
	prometheusBlockAssemblyStaleTipCandidates         prometheus.Counter
	prometheusBlockAssemblyProcessingStuck            *prometheus.CounterVec
	prometheusBlockAssemblyCoinbaseDivergence         *prometheus.CounterVec
	prometheusBlockAssemblerCurrentState              prometheus.Gauge
	prometheusBlockAssemblerStateTransitions          *prometheus.CounterVec
	prometheusBlockAssemblerStateDuration             *prometheus.HistogramVec
	prometheusBlockAssemblerGenerateBlocks            prometheus.Histogram
	prometheusBlockAssemblerUtxoIndexReady            *prometheus.GaugeVec
	prometheusBlockAssemblerUnminedUndecidedExcluded  prometheus.Counter
	prometheusBlockAssemblerUtxoIndexWaitDuration     *prometheus.HistogramVec
	prometheusBlockAssemblerGetUnminedTxIteratorTime  *prometheus.HistogramVec
	prometheusBlockAssemblerIteratorProcessingTime    *prometheus.HistogramVec
	prometheusBlockAssemblerIteratorTransactionsTotal *prometheus.CounterVec
	prometheusBlockAssemblerIteratorTransactionsStats *prometheus.CounterVec

	// prometheusReloadCap counts the records an unmined reload judged over the running cap
	// (running_cap.go), by kind and action.
	prometheusReloadCap                                 *prometheus.CounterVec
	prometheusBlockAssemblerMarkTransactionsTime        prometheus.Histogram
	prometheusBlockAssemblerMarkTransactionsCount       prometheus.Counter
	prometheusBlockAssemblerSortTransactionsTime        *prometheus.HistogramVec
	prometheusBlockAssemblerValidateParentChainTime     prometheus.Histogram
	prometheusBlockAssemblerValidateParentChainFiltered prometheus.Counter
	prometheusBlockAssemblerAddDirectlyTime             prometheus.Histogram
	prometheusBlockAssemblerAddDirectlyTotal            prometheus.Counter
	prometheusBlockAssemblerAddDirectlyBatchTime        prometheus.Histogram
	prometheusBlockAssemblerSubtreeStoredHist           prometheus.Histogram
	prometheusBlockAssemblerConflictIntentsPending      prometheus.Gauge
	prometheusBlockAssemblerConflictIntentReplay        *prometheus.CounterVec
	prometheusBlockAssemblerDequeueStalenessSeconds     prometheus.Gauge

	// prometheusBlockAssemblyQueueShed counts transactions shed because the ingest queue was full past the bounded wait
	prometheusBlockAssemblyQueueShed prometheus.Counter

	// prometheusBlockAssemblySubtreeStoreStep times the steps of a subtree store that
	// subtree_stored does not: subtree_stored ends when the writes start. See storeSubtreeData.
	prometheusBlockAssemblySubtreeStoreStep *prometheus.HistogramVec

	// prometheusBlockAssemblySubtreeStoreFailed counts subtree stores reported failed, whatever the
	// cause: a write still failing after the last retry, a meta that could not be built, a subtree
	// that could not be serialized or whose delete-at-height could not be updated.
	prometheusBlockAssemblySubtreeStoreFailed prometheus.Counter

	// prometheusBlockAssemblyLateAnnouncementDropped counts announcements of a stored subtree given up
	// because the notification sender did not take them in time. Nothing records the lost
	// announcement, so a peer fetches that subtree on its own instead.
	prometheusBlockAssemblyLateAnnouncementDropped prometheus.Counter

	// prometheusBlockAssemblyHeldShed counts the subset of those sheds caused by the in-memory transaction limit rather than the ingest queue bound
	prometheusBlockAssemblyHeldShed prometheus.Counter

	// prometheusBlockAssemblyQueueWait measures how long an ingest handler waited for queue room before succeeding or shedding
	prometheusBlockAssemblyQueueWait prometheus.Histogram

	// prometheusBlockAssemblyQueueHeadAge tracks how long the oldest queued batch has been waiting
	prometheusBlockAssemblyQueueHeadAge prometheus.Gauge

	// prometheusBlockAssemblyDiskTxMapDegraded is 1 while block assembly is
	// degraded because a reset for a disk tx map storage error hit a storage
	// error again (a disk fault a fresh rotation can't cure), and 0 otherwise.
	// Storage-triggered resets are suspended while it is 1; any reset that
	// completes without a storage error clears it.
	prometheusBlockAssemblyDiskTxMapDegraded prometheus.Gauge

	// prometheusBlockAssemblyDeepReorgHalted is 1 while block assembly is halted on a reorg
	// deeper than the UTXO retention and waits for an operator reset, and 0 otherwise.
	prometheusBlockAssemblyDeepReorgHalted prometheus.Gauge

	// prometheusBlockAssemblerLivenessHeartbeatAge tracks how long since the main select loop last beat
	prometheusBlockAssemblerLivenessHeartbeatAge prometheus.Gauge
)

var (
	prometheusMetricsInitOnce sync.Once
)

// initPrometheusMetrics initializes all Prometheus metrics.
// This function is called once during package initialization to set up
// all required counters, gauges, and histograms with appropriate labels,
// buckets, and descriptions for monitoring the block assembly service.
// It ensures all metrics are correctly registered with the Prometheus registry.
func initPrometheusMetrics() {
	prometheusMetricsInitOnce.Do(_initPrometheusMetrics)
}

func _initPrometheusMetrics() {
	prometheusBlockAssemblyHealth = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "health",
			Help:      "Number of calls to the health endpoint of the blockassembly service",
		},
	)

	prometheusBlockAssemblyAddTx = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "add_tx",
			Help:      "Histogram of AddTx in the blockassembly service",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	prometheusBlockAssemblyAddTxCounter = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "add_tx_counter",
			Help:      "Number of transactions added in the blockassembly service",
		},
	)

	prometheusBlockAssemblyRemoveTx = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "remove_tx",
			Help:      "Histogram of RemoveTx in the blockassembly service",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusBlockAssemblyGetMiningCandidateDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "get_mining_candidate_duration",
			Help:      "Histogram of GetMiningCandidate in the blockassembly service",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusBlockAssemblySubmitMiningSolutionCh = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "submit_mining_solution_ch",
			Help:      "Number of items in the SubmitMiningSolution channel in the blockassembly service",
		},
	)

	prometheusBlockAssemblySubmitMiningSolution = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "submit_mining_solution",
			Help:      "Histogram of SubmitMiningSolution in the blockassembly service",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockAssemblerGetMiningCandidate = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "block_assembler_get_mining_candidate",
			Help:      "Number of calls to GetMiningCandidate in the block assembler",
		},
	)

	prometheusBlockAssemblerLastMiningCandidateTime = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "last_mining_candidate_timestamp_seconds",
			Help:      "Unix time at which block assembly last served a mining candidate",
		},
	)

	prometheusBlockAssemblerCandidateTimeClockSkew = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "block_assembler_candidate_time_clock_skew",
			Help:      "Mining-candidate polls refused because the parent's median-time-past floor is above the two-hour future bound, so no valid block timestamp exists; a non-zero rate means the local clock is far behind the network and block production has stopped",
		},
	)

	prometheusBlockAssemblerSubtreeStoredHist = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "subtree_stored",
			Help:      "Histogram of subtree stored duration in block assembler",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusBlockAssemblySubtreeStoreStep = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "subtree_store_step_seconds",
			Help:      "Wall time of each step of storing a subtree: meta_build, positions_write, meta_write, subtree_write",
			Buckets:   prometheus.ExponentialBuckets(0.001, 2, 16),
		},
		[]string{"step"},
	)

	prometheusBlockAssemblySubtreeStoreFailed = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "subtree_store_failed_total",
			Help:      "Subtree stores reported failed, whatever the cause",
		},
	)

	prometheusBlockAssemblyLateAnnouncementDropped = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "late_announcement_dropped_total",
			Help:      "Announcements of a stored subtree given up because the notification sender did not take them within the wait; nothing records them, so the subtree is not announced",
		},
	)

	prometheusBlockAssemblerConflictIntentsPending = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "conflict_intents_pending",
			Help:      "Number of pending conflict-resolution WAL intents found at startup (interrupted ProcessConflicting/ReverseProcessConflicting operations awaiting replay)",
		},
	)

	prometheusBlockAssemblerConflictIntentReplay = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "conflict_intent_replay_total",
			Help:      "Total conflict-resolution WAL intent replays at startup, by result",
		},
		[]string{"result"},
	)

	prometheusBlockAssemblerTransactions = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "transactions",
			Help:      "Number of transactions currently in the block assembler subtree processor",
		},
	)

	prometheusBlockAssemblerQueuedTransactions = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "queued_transactions",
			Help:      "Number of transactions currently queued in the block assembler subtree processor",
		},
	)

	prometheusBlockAssemblerSubtrees = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "subtrees",
			Help:      "Number of subtrees currently in the block assembler subtree processor",
		},
	)

	prometheusBlockAssemblerDequeueStalenessSeconds = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "dequeue_staleness_seconds",
			Help:      "Seconds since the subtree processor's consumer goroutine last passed through its dequeue branch. A value growing alongside a non-zero queued_transactions means intake is queuing unboundedly because the consumer is stuck elsewhere (reorg/move-forward-block/reset/etc), not that ingest has merely slowed (issue #1429).",
		},
	)

	prometheusBlockAssemblerTxMetaGetDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "tx_meta_get",
			Help:      "Histogram of reading tx meta data from txmeta store in block assembler",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	prometheusBlockAssemblerReorg = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "reorg",
			Help:      "Number of reorgs in block assembler",
		},
	)

	prometheusBlockAssemblerCatchUp = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "catchup",
			Help:      "Number of forward-only catch-ups (moveBack=0) handled in block assembler",
		},
	)

	prometheusBlockAssemblerReorgDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "reorg_duration",
			Help:      "Histogram of reorg in block assembler",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockAssemblerGetReorgBlocksDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "get_reorg_blocks_duration",
			Help:      "Histogram of GetReorgBlocks in block assembler",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusBlockAssemblerUpdateBestBlock = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "update_best_block",
			Help:      "Histogram of updating best block in block assembler",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusBlockAssemblyBestBlockHeight = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "best_block_height",
			Help:      "Best block height in block assembly",
		},
	)

	prometheusBlockAssemblyCurrentBlockHeight = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "current_block_height",
			Help:      "Current block height in block assembly",
		},
	)

	prometheusBlockAssemblyTipLagBlocks = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "tip_lag_blocks",
			Help:      "Number of blocks block assembly is behind the blockchain tip (0 when caught up). Sustained non-zero values indicate block assembly is stuck (issue #980).",
		},
	)

	prometheusBlockAssemblyStaleTipCandidates = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "stale_tip_candidates_total",
			Help:      "Count of mining candidates answered with an empty block on the blockchain tip because block assembly stayed on an older tip for more than 10 seconds. A sustained non-zero rate means block assembly is stuck behind the chain.",
		},
	)

	prometheusBlockAssemblyProcessingStuck = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "processing_stuck_total",
			Help:      "Count of block assembly catch-up/reorg/move-forward failures that left the assembler behind the tip, labelled by reason (issue #980).",
		},
		[]string{"reason"},
	)

	prometheusBlockAssemblyCoinbaseDivergence = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "coinbase_divergence_total",
			Help:      "Coinbase-divergence events by outcome. Every detection records exactly one follow-up outcome, so detected == repaired + no_gap + escalated + aborted.",
		},
		[]string{"outcome"},
	)

	prometheusBlockAssemblerCurrentState = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "current_state",
			Help:      "Current state of the block assembly process",
		},
	)

	prometheusBlockAssemblerStateTransitions = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "state_transitions_total",
			Help:      "Total number of state transitions",
		},
		[]string{"from", "to"},
	)

	prometheusBlockAssemblerStateDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "state_duration_seconds",
			Help:      "Time spent in each state",
			Buckets:   []float64{0.001, 0.01, 0.1, 0.5, 1, 2, 5, 10, 30, 60},
		},
		[]string{"state"},
	)

	prometheusBlockAssemblerGenerateBlocks = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "generate_blocks",
			Help:      "Histogram of generating blocks in block assembler",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockAssemblerUnminedUndecidedExcluded = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "unmined_undecided_excluded",
			Help:      "Unmined transactions left out of a reload because their inputs could not be checked, permanently or in two loads in a row",
		},
	)

	prometheusBlockAssemblerUtxoIndexReady = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "utxo_index_ready",
			Help:      "Status of UTXO index readiness (0=not ready, 1=ready, 2=error)",
		},
		[]string{"index_name"},
	)

	prometheusBlockAssemblerUtxoIndexWaitDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "utxo_index_wait_seconds",
			Help:      "Time taken waiting for UTXO index to become ready",
			Buckets:   []float64{0.1, 0.5, 1, 5, 10, 30, 60, 120, 300},
		},
		[]string{"index_name", "status"},
	)

	prometheusBlockAssemblerGetUnminedTxIteratorTime = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "get_unmined_tx_iterator_seconds",
			Help:      "Time taken to get unmined transaction iterator from UTXO store",
			Buckets:   []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30},
		},
		[]string{"full_scan", "status"},
	)

	prometheusBlockAssemblerIteratorProcessingTime = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "iterator_processing_seconds",
			Help:      "Time taken to process all transactions from the unmined iterator",
			Buckets:   []float64{0.1, 0.5, 1, 5, 10, 30, 60, 120, 300, 600},
		},
		[]string{"full_scan"},
	)

	prometheusBlockAssemblerIteratorTransactionsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "iterator_transactions_total",
			Help:      "Total number of transactions processed from the unmined iterator",
		},
		[]string{"full_scan"},
	)

	prometheusReloadCap = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "reload_running_cap_total",
			Help:      "Records an unmined reload judged against the running cap, by kind (over_cap: lane position below its lane's cap grant; descendant: spends one the reload skipped; locked: skipped records the reload locked) and action (counted at shadow before the lane conversion, skipped at rows, at shadow once converted and at lanes)",
		},
		[]string{"kind", "action"},
	)

	prometheusBlockAssemblerIteratorTransactionsStats = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "iterator_transactions_stats",
			Help:      "Statistics about transactions processed from the iterator",
		},
		[]string{"full_scan", "category"},
	)

	prometheusBlockAssemblerMarkTransactionsTime = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "mark_transactions_on_longest_chain_seconds",
			Help:      "Time taken to mark transactions as mined on longest chain",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusBlockAssemblerMarkTransactionsCount = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "mark_transactions_on_longest_chain_total",
			Help:      "Total number of transactions marked as mined on longest chain",
		},
	)

	prometheusBlockAssemblerSortTransactionsTime = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "sort_transactions_seconds",
			Help:      "Time taken to sort unmined transactions by createdAt",
			Buckets:   []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10},
		},
		[]string{"transaction_count_bucket"},
	)

	prometheusBlockAssemblerValidateParentChainTime = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "validate_parent_chain_seconds",
			Help:      "Time taken to validate parent chain for unmined transactions",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockAssemblerValidateParentChainFiltered = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "validate_parent_chain_filtered_total",
			Help:      "Total number of transactions filtered out during parent chain validation",
		},
	)

	prometheusBlockAssemblerAddDirectlyTime = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "add_directly_seconds",
			Help:      "Time taken for individual AddDirectly calls to subtree processor",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	prometheusBlockAssemblerAddDirectlyTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "add_directly_total",
			Help:      "Total number of transactions added directly to subtree processor",
		},
	)

	prometheusBlockAssemblerAddDirectlyBatchTime = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "add_directly_batch_seconds",
			Help:      "Time taken to add all unmined transactions to subtree processor",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockAssemblyHeldShed = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "held_limit_shed_total",
			Help:      "Total batches shed because block assembly held its configured maximum of transactions in memory. A subset of queue_shed_total. Sustained growth means no block is being produced or the limit is too tight.",
		},
	)

	prometheusBlockAssemblyQueueShed = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "queue_shed_total",
			Help:      "Total transactions shed because the ingest queue was full past the bounded wait. Any non-zero value should be alerted on alongside processing_stuck_total and tip_lag_blocks; a shed on a healthy node means the cap is too tight.",
		},
	)

	prometheusBlockAssemblyQueueWait = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "queue_wait_seconds",
			Help:      "Time an ingest handler waited for ingest-queue room before succeeding or shedding",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusBlockAssemblyQueueHeadAge = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "queue_head_age_seconds",
			Help:      "Age in seconds of the oldest batch still in the ingest queue (0 when empty). A rising value indicates the dispatcher has stopped draining.",
		},
	)

	prometheusBlockAssemblyDiskTxMapDegraded = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "disk_tx_map_degraded",
			Help:      "1 while auto-reset on a disk tx map storage error is suspended because a storage-triggered reset hit a storage error again (a disk fault a rotation can't cure), 0 otherwise. Any reset that completes without a storage error clears it.",
		},
	)

	prometheusBlockAssemblyDeepReorgHalted = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "deep_reorg_halted",
			Help:      "1 while block assembly is halted on a reorg that moves back at least the UTXO retention and serves no mining candidates until an operator runs resetblockassembly, 0 otherwise.",
		},
	)

	prometheusBlockAssemblerLivenessHeartbeatAge = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockassembly",
			Name:      "liveness_heartbeat_age_seconds",
			Help:      "Seconds since the block assembler main select loop last beat its liveness heartbeat (0 before the loop starts and after it stops). This is the number blockassembly_livenessStallTimeout is compared against, so alert on it and learn its worst case before arming a restart on it (issue 1447).",
		},
	)
}
