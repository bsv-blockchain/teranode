// Package blockvalidation implements block validation for BSV Blockchain nodes in Teranode.
//
// This package provides the core functionality for validating Bitcoin blocks, managing block subtrees,
// and processing transaction metadata. It is designed for high-performance operation at scale,
// supporting features like:
//
// - Concurrent block validation with optimistic mining support
// - Subtree-based block organization and validation
// - Transaction metadata caching and management
// - Automatic chain catchup when falling behind
// - Integration with Kafka for distributed operation
//
// The package exposes gRPC interfaces for block validation operations,
// making it suitable for use in distributed Teranode deployments.
package blockvalidation

import (
	"sync"

	"github.com/bsv-blockchain/teranode/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	prometheusBlockValidationHealth            prometheus.Counter
	prometheusBlockValidationBlockFoundCh      prometheus.Gauge
	prometheusBlockValidationBlockFound        prometheus.Histogram
	prometheusBlockValidationCatchupCh         prometheus.Gauge
	prometheusBlockValidationCatchup           prometheus.Histogram
	prometheusBlockValidationProcessBlockFound prometheus.Histogram

	// block validation
	prometheusBlockValidationValidateBlock      prometheus.Histogram
	prometheusBlockValidationReValidateBlock    prometheus.Histogram
	prometheusBlockValidationReValidateBlockErr prometheus.Histogram

	// expiring cache metrics
	prometheusBlockValidationLastValidatedBlocksCache prometheus.Gauge
	prometheusBlockValidationBlockExistsCache         prometheus.Gauge
	prometheusBlockValidationSubtreeExistsCache       prometheus.Gauge

	// catchup operation metrics
	prometheusCatchupDuration       *prometheus.HistogramVec
	prometheusCatchupBlocksFetched  *prometheus.CounterVec
	prometheusCatchupHeadersFetched *prometheus.CounterVec
	prometheusCatchupErrors         *prometheus.CounterVec
	prometheusCatchupActive         prometheus.Gauge
	prometheusCatchupBlockDataGone  prometheus.Gauge
	prometheusCatchupPeerHealthGate *prometheus.CounterVec

	// prometheusRecoveredPanics counts the panics that the four BV-STARTUP-007 recovers caught,
	// by path. The block hash and the stack are in the PANIC log line.
	prometheusRecoveredPanics *prometheus.CounterVec

	// prometheusBlockValidationQueuedKeeps counts queued blocks' subtree keeps, by result.
	prometheusBlockValidationQueuedKeeps *prometheus.CounterVec

	// catch-up subtree-data prefetch budget metrics. Aggregate counters with no block-hash
	// label, for the cardinality reason recorded below; the block hash is in the log line
	// each of these accompanies.
	prometheusCatchupPrefetchBudgetParked         prometheus.Counter
	prometheusCatchupPrefetchOversizedBlocks      prometheus.Counter
	prometheusCatchupPrefetchUndeclaredSizeBlocks prometheus.Counter

	// priority queue metrics
	prometheusBlockPriorityQueueSize      *prometheus.GaugeVec
	prometheusBlockPriorityQueueAdded     *prometheus.CounterVec
	prometheusBlockPriorityQueueProcessed *prometheus.CounterVec

	// fork processing metrics
	prometheusForkCount             prometheus.Gauge
	prometheusForkProcessingWorkers prometheus.Gauge
	prometheusForkBlocksProcessed   *prometheus.CounterVec

	// enhanced fork lifecycle metrics
	prometheusForkCreated           *prometheus.CounterVec
	prometheusForkLifetime          prometheus.Histogram
	prometheusForkDepth             prometheus.Histogram
	prometheusProcessingBlocksStuck prometheus.Gauge
	prometheusForkAverageDepth      prometheus.Gauge
	prometheusForkLongestDepth      prometheus.Gauge
	prometheusAverageForkLifetime   prometheus.Gauge

	blockQueueSkipCount prometheus.Histogram
	blockQueueWaitTime  prometheus.Histogram

	// setMinedChan retry tracking. These are aggregate counters with no
	// per-blockhash label: using the block hash as a label value would create
	// unbounded Prometheus cardinality (one permanent series per distinct hash
	// over the node's lifetime). The specific block hash is recorded in the
	// accompanying log lines for manual repair.
	prometheusBlockValidationSetMinedRetries         prometheus.Counter
	prometheusBlockValidationSetMinedDrops           prometheus.Counter
	prometheusBlockValidationSetMinedEnqueueOverflow prometheus.Counter

	// unusable-subtree counter: incremented when the invalid-block revert skips a
	// subtree because every stored copy is corrupt. That subtree's transactions keep
	// the invalid block's tag, so a non-zero value needs manual repair.
	prometheusBlockValidationRevertSubtreeCorrupt prometheus.Counter

	// outpoint-only fast-path counter: incremented once per block when the
	// below-checkpoint outpoint-only path is active (setting on, height ≤ highest
	// checkpoint). A rising rate indicates the fast path is in use during IBD.
	prometheusBlockValidationOutpointOnlyBlocks prometheus.Counter

	// quick-validation lane read-backs, at utxostore_laneMigration shadow: records whose lane
	// position a batch read back, and transactions skipped as unspendable that it took as having
	// no record without reading their positions.
	prometheusBlockValidationQuickLaneRecords *prometheus.CounterVec

	// quick-validation commit tail: per-step timings for commitBlock, the shared
	// final commit for the quick-validation path.
	prometheusBlockValidationQuickCommitAddBlock    prometheus.Histogram
	prometheusBlockValidationQuickCommitUnlock      prometheus.Histogram
	prometheusBlockValidationQuickCommitBlockExists prometheus.Histogram
)

var (
	prometheusMetricsInitOnce sync.Once
)

// initPrometheusMetrics initializes all the Prometheus metrics for the blockvalidation service.
// This function uses sync.Once to ensure metrics are only initialized once,
// regardless of how many times it's called, preventing duplicate metric registration errors.
func initPrometheusMetrics() {
	prometheusMetricsInitOnce.Do(_initPrometheusMetrics)
}

// _initPrometheusMetrics is the internal implementation that registers all Prometheus metrics
// used by the blockvalidation service. The metrics are organized into several categories:
//
// - Service health and availability metrics
// - Channel buffer monitoring metrics
// - Performance timing metrics for key operations
// - Cache statistics metrics
// - Transaction processing metrics
//
// These metrics provide comprehensive visibility into the performance, throughput,
// and resource utilization of the block validation service during operation.
func _initPrometheusMetrics() {
	prometheusBlockValidationHealth = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "health",
			Help:      "Number of health checks",
		},
	)

	prometheusBlockValidationBlockFoundCh = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "block_found_ch",
			Help:      "Number of blocks found buffered in the block found channel",
		},
	)

	prometheusBlockValidationBlockFound = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "block_found",
			Help:      "Histogram of calls to BlockFound method",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockValidationCatchupCh = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_ch",
			Help:      "Number of catchups buffered in the catchup channel",
		},
	)

	prometheusBlockValidationCatchup = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup",
			Help:      "Histogram of catchup events",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockValidationProcessBlockFound = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "process_block_found",
			Help:      "Histogram of process block found",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockValidationValidateBlock = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "validate_block",
			Help:      "Histogram of calls to ValidateBlock method",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockValidationReValidateBlock = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "revalidate_block",
			Help:      "Histogram of re-validate block",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockValidationReValidateBlockErr = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "revalidate_block_err",
			Help:      "Number of blocks revalidated with error",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockValidationLastValidatedBlocksCache = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "last_validated_blocks_cache",
			Help:      "Number of blocks in the last validated blocks cache",
		},
	)

	prometheusBlockValidationBlockExistsCache = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "block_exists_cache",
			Help:      "Number of blocks in the block exists cache",
		},
	)

	prometheusBlockValidationSubtreeExistsCache = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "subtree_exists_cache",
			Help:      "Number of subtrees in the subtree exists cache",
		},
	)

	prometheusBlockValidationSetMinedRetries = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "setmined_retry_total",
			Help:      "Total number of setTxMined retries across all blocks. A rising rate indicates blocks with historical-corrupt state that need manual repair; the specific block hash is recorded in the logs.",
		},
	)

	prometheusBlockValidationSetMinedDrops = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "setmined_drops_total",
			Help:      "Total number of blocks dropped from the setTxMined retry loop after exceeding the retry ceiling. Non-zero values are page-worthy and require manual intervention; the specific block hash is recorded in the logs.",
		},
	)

	prometheusBlockValidationRevertSubtreeCorrupt = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "revert_subtree_corrupt_total",
			Help:      "Number of times the invalid-block revert skipped a subtree because no stored copy was usable and at least one was corrupt. A subtree is counted again on each revert attempt that reaches it. Its transactions keep the invalid block's tag; non-zero values require manual intervention, and the block and subtree hashes are in the manual_intervention_required ERROR log line.",
		},
	)

	prometheusBlockValidationQuickLaneRecords = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "quick_lane_records_total",
			Help:      "At utxostore_laneMigration shadow, quick validation's records by what it did for their lane positions after a batch: read_back counts the records of each read of lane positions that quick validation took before its deadline and that the UTXO store answered with no error, for the read or any of its records, a record not found included; these are records the batch found already written, by an earlier attempt or another route; without_record counts transactions skipped as unspendable that it counted as stored without a record, with no read of their positions. A batch that finds no record already written reads nothing back.",
		},
		[]string{"outcome"},
	)

	prometheusBlockValidationOutpointOnlyBlocks = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "outpoint_only_blocks_total",
			Help:      "Total number of blocks that entered the below-checkpoint outpoint-only fast path (OutpointOnlyBelowCheckpoint setting on, height at or below highest checkpoint). Counted once on entry; a block that later falls back to normal validation is still counted. A rising rate during IBD indicates the fast path is active.",
		},
	)

	prometheusBlockValidationSetMinedEnqueueOverflow = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "setmined_enqueue_overflow_total",
			Help:      "Total number of setMined enqueues parked in the overflow set because setMinedChan was full. A sustained rise means producers are outpacing the serial setMined worker; the overflow set is deduped by block hash, so memory stays bounded by the number of distinct blocks.",
		},
	)

	prometheusBlockValidationQuickCommitAddBlock = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "quick_commit_add_block_seconds",
			Help:      "AddBlock duration in the quick-validation commit tail",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockValidationQuickCommitUnlock = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "quick_commit_unlock_seconds",
			Help:      "Unlock pass duration in the quick-validation commit tail",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	prometheusBlockValidationQuickCommitBlockExists = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "quick_commit_block_exists_seconds",
			Help:      "SetBlockExists duration in the quick-validation commit tail",
			Buckets:   util.MetricsBucketsSeconds,
		},
	)

	// Initialize catchup operation metrics
	prometheusCatchupDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_duration_seconds",
			Help:      "Duration of catchup operations in seconds",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
		[]string{"peer_id", "success"},
	)

	prometheusCatchupBlocksFetched = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_blocks_fetched_total",
			Help:      "Total number of blocks fetched during catchup",
		},
		[]string{"peer_id"},
	)

	prometheusCatchupHeadersFetched = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_headers_fetched_total",
			Help:      "Total number of headers fetched during catchup",
		},
		[]string{"peer_id"},
	)

	prometheusCatchupErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_errors_total",
			Help:      "Total number of errors during catchup operations",
		},
		[]string{"peer_id", "error_type"},
	)

	prometheusCatchupActive = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_active",
			Help:      "Number of active catchup operations (0 or 1)",
		},
	)

	prometheusCatchupBlockDataGone = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_block_data_gone",
			Help:      "Set to 1 when catchup stops because every peer it asked answered 404 for the subtree data of a block catchup needs. Set back to 0 when the tip moves past the block's parent, seen after a catchup or on a later catchup request. While it is 1 the node cannot get past that block until a peer serves its data; if none does, it needs a reseed. The block hash is in the logs.",
		},
	)

	prometheusCatchupPrefetchBudgetParked = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_prefetch_budget_parked_total",
			Help:      "Total number of times a catchup prewarm worker parked waiting for catchup prefetch budget. A sustained rise means catchup throughput is being limited by blockvalidation_catchup_prefetch_budget_bytes rather than by peers or storage; the parked block hash is recorded in the logs.",
		},
	)

	prometheusCatchupPrefetchOversizedBlocks = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_prefetch_oversized_blocks_total",
			Help:      "Total number of blocks whose declared size exceeded blockvalidation_catchup_prefetch_budget_bytes (including a declared size too large to represent as an int64) and which therefore parsed their subtrees one at a time. A rising rate means the budget is routinely smaller than the blocks being synced, which slows catchup; the block hash is recorded in the logs.",
		},
	)

	prometheusCatchupPrefetchUndeclaredSizeBlocks = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_prefetch_undeclared_size_blocks_total",
			Help:      "Total number of blocks that declared no size (SizeInBytes 0) and were therefore not trusted with the configured subtree fetch concurrency. Blocks served by a healthy peer carry a declared size, so a sustained rise points at a peer supplying undeclared sizes; the block hash is recorded in the logs.",
		},
	)

	prometheusCatchupPeerHealthGate = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "catchup_peer_health_gate_total",
			Help:      "Total number of times the pre-catchup peer health gate produced a signal, by reason. Each signal sends catchup to alternative peers first. malicious and other refuse the peer outright. low_reputation and low_success_rate count peers that are still used as the catchup source when no alternative can serve the block, so they are not a count of refusals. unknown means the peer is absent from the registry and is NOT refused (fail open) — a rising unknown rate points at registry-population lag (e.g. after a blockchain-service restart), not at bad peers.",
		},
		[]string{"reason"},
	)

	prometheusRecoveredPanics = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "recovered_panics_total",
			Help:      "Total number of panics recovered in block validation, by path: worker (priority-queue block worker), catchup (catchup consumer), kafka (Kafka block message handler), block_found (blockFoundCh worker, and the goroutines of a queued block's subtree keep), or one of three paths for goroutines that those start: catchup_fetch (catchup fetch and validate pipeline), block_validation (parallel work inside one block validation) or service (service start and startup sweeps). Each one is a bug in this node. The node continues to run, and the block hash and stack are in the PANIC log line.",
		},
		[]string{"path"},
	)

	for _, path := range []string{recoveredPanicPathWorker, recoveredPanicPathCatchup, recoveredPanicPathKafka, recoveredPanicPathBlockFound,
		recoveredPanicPathCatchupFetch, recoveredPanicPathBlockValidation, recoveredPanicPathService} {
		prometheusRecoveredPanics.WithLabelValues(path)
	}

	prometheusBlockValidationQueuedKeeps = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "queued_subtree_keeps_total",
			Help:      "Queued blocks whose subtree files the node tried to keep until the block's height plus retention, by result: kept, not_checked (the header failed its check: its difficulty, target or timestamp, no more chain work than the best block, or a failed read or the 5 s check deadline), waiting (the parent is neither stored nor checked yet; the block is held, and counted again when its keep runs once the parent passes its check or is validated), dropped (a waiting block pushed out of the full hold, or listing more subtrees than it holds; its files keep their arrival height), not_bound (the first or last subtree file could not be read, or the fetched list failed the header's merkle binding), no_slot (the keep slot, or both binding slots, stayed taken past the 5 s wait), deadline (stopped before every subtree), store_failure or absent (a listed subtree had neither its subtree nor its to-check file in the store yet; files that arrive later keep their arrival height). A block the node does not keep can lose its subtree files to the pruner before it is validated.",
		},
		[]string{"result"},
	)

	for _, result := range []string{queuedKeepResultKept, queuedKeepResultNotChecked, queuedKeepResultNotBound, queuedKeepResultNoSlot, queuedKeepResultDeadline, queuedKeepResultStoreFailure, queuedKeepResultAbsent, queuedKeepResultWaiting, queuedKeepResultDropped} {
		prometheusBlockValidationQueuedKeeps.WithLabelValues(result)
	}

	// Initialize priority queue metrics
	prometheusBlockPriorityQueueSize = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "priority_queue_size",
			Help:      "Current size of the block priority queue by priority level",
		},
		[]string{"priority"},
	)

	prometheusBlockPriorityQueueAdded = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "priority_queue_added_total",
			Help:      "Total number of blocks added to priority queue by priority level",
		},
		[]string{"priority"},
	)

	prometheusBlockPriorityQueueProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "priority_queue_processed_total",
			Help:      "Total number of blocks processed from priority queue by priority level",
		},
		[]string{"priority", "result"},
	)

	// Initialize fork processing metrics
	prometheusForkCount = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "fork_count",
			Help:      "Current number of active forks being tracked",
		},
	)

	prometheusForkProcessingWorkers = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "fork_processing_workers",
			Help:      "Current number of active fork processing workers",
		},
	)

	prometheusForkBlocksProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "fork_blocks_processed_total",
			Help:      "Total number of blocks processed on forks by fork ID",
		},
		[]string{"fork_id", "result"},
	)

	prometheusForkCreated = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "fork_created_total",
			Help:      "Total number of forks created",
		},
		[]string{"reason"},
	)

	prometheusForkLifetime = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "fork_lifetime_seconds",
			Help:      "Lifetime of forks in seconds",
			Buckets:   prometheus.ExponentialBuckets(1, 2, 15),
		},
	)

	prometheusForkDepth = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "fork_depth_blocks",
			Help:      "Depth of forks in blocks",
			Buckets:   prometheus.LinearBuckets(1, 1, 20),
		},
	)

	prometheusProcessingBlocksStuck = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "processing_blocks_stuck",
			Help:      "Number of blocks stuck in processing state",
		},
	)

	prometheusForkAverageDepth = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "fork_average_depth",
			Help:      "Average depth of active forks in blocks",
		},
	)

	prometheusForkLongestDepth = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "fork_longest_depth",
			Help:      "Longest active fork depth in blocks",
		},
	)

	prometheusAverageForkLifetime = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "fork_average_lifetime_seconds",
			Help:      "Average lifetime of active forks in seconds",
		},
	)

	blockQueueSkipCount = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "queue_skip_count",
			Help:      "Number of times blocks were skipped before processing",
			Buckets:   []float64{1, 5, 10, 20, 50},
		},
	)

	blockQueueWaitTime = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "blockvalidation",
			Name:      "queue_wait_seconds",
			Help:      "Time blocks spend in queue before processing",
			Buckets:   prometheus.DefBuckets,
		},
	)
}
