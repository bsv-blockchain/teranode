// Package subtreevalidation provides functionality for validating subtrees in a blockchain context.
// It handles the validation of transaction subtrees, manages transaction metadata caching,
// and interfaces with blockchain and validation services.
package subtreevalidation

import (
	"sync"

	"github.com/bsv-blockchain/teranode/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Prometheus metrics for monitoring subtree validation service performance and health.
//
// These metrics provide comprehensive observability into the subtree validation service,
// enabling monitoring of operation durations, success/failure rates, retry patterns,
// and overall service health. The metrics are automatically registered with Prometheus
// and can be scraped by monitoring systems.
//
// Metric Categories:
//   - Health metrics: Service availability and readiness checks
//   - Operation metrics: Duration and success rates of validation operations
//   - Retry metrics: Tracking of retry attempts and patterns
//   - Handler metrics: Performance of individual API handlers
//   - Processing metrics: Internal processing step performance
//
// All histogram metrics use standard duration buckets appropriate for blockchain
// validation operations, typically ranging from milliseconds to seconds.
var (
	// prometheusHealth tracks the duration of health check operations.
	// This histogram measures how long health checks take to complete,
	// which is important for monitoring service responsiveness.
	prometheusHealth prometheus.Histogram

	// prometheusSubtreeValidationCheckSubtree tracks the duration of subtree existence checks.
	// This histogram measures the time taken to verify if a subtree already exists
	// in storage, which is a common optimization operation.
	prometheusSubtreeValidationCheckSubtree prometheus.Histogram

	// prometheusSubtreeValidationCachedConflictProbes counts transactions whose
	// conflicting flag was read from the UTXO store while blessing a block's
	// already-cached subtrees. This is the cost the cached path took on to stop
	// depending on the ConflictingNodes trailer (issue #1742), and it scales with
	// transactions per block, so it is worth being able to see rather than infer.
	prometheusSubtreeValidationCachedConflictProbes prometheus.Counter

	// prometheusSubtreeValidationStoredVerdictRechecks counts stored transactions a block
	// checked again in full, scripts included, because no height their record proves was
	// under the block's script rules (txrules.Era.Holds), including a height no longer known
	// (a backdated unmined_since). A tx validated above the block, or with a lock time, gets
	// the narrower height checks instead and is not counted.
	prometheusSubtreeValidationStoredVerdictRechecks prometheus.Counter

	// prometheusSubtreeValidationValidateSubtree tracks the duration of complete subtree validation operations.
	// This is the primary metric for monitoring the core validation functionality,
	// measuring end-to-end validation time including all sub-operations.
	prometheusSubtreeValidationValidateSubtree prometheus.Histogram

	// prometheusSubtreeValidationValidateSubtreeRetry counts retry attempts during subtree validation.
	// This counter tracks how often validation operations need to be retried,
	// which helps identify reliability issues or transient failures.
	prometheusSubtreeValidationValidateSubtreeRetry prometheus.Counter

	// prometheusSubtreeValidationValidateSubtreeHandler tracks the duration of validation API handler operations.
	// This histogram measures the time spent in the gRPC handler layer,
	// including request processing and response generation.
	prometheusSubtreeValidationValidateSubtreeHandler prometheus.Histogram

	// prometheusSubtreeValidationValidateSubtreeDuration tracks detailed validation processing time.
	// This histogram provides granular timing information for the internal
	// validation logic, separate from handler overhead.
	prometheusSubtreeValidationValidateSubtreeDuration prometheus.Histogram

	// prometheusSubtreeValidationBatchStep times each step of the catch-up batch
	// path (precheck, resolve, check, check_after_reads, write, fallback) per
	// load batch. resolve and check overlap, so their sum overstates the time;
	// check_after_reads is the check time left once every parent read is back.
	prometheusSubtreeValidationBatchStep *prometheus.HistogramVec

	// prometheusSubtreeValidationBatchTxs counts the catch-up batch path's
	// transactions by outcome: created by SpendAndCreateMulti, or sent through
	// the per-transaction path.
	prometheusSubtreeValidationBatchTxs *prometheus.CounterVec

	// prometheusSubtreeValidationBatchParentOutputs counts previous outputs the
	// catch-up batch path resolved, by source: memory (a parent in the same load
	// batch) or store (ParentOutputsForValidation).
	prometheusSubtreeValidationBatchParentOutputs *prometheus.CounterVec

	// prometheusSubtreeValidationBatchLists counts SpendAndCreateMulti lists.
	prometheusSubtreeValidationBatchLists prometheus.Counter

	// prometheusSubtreeValidationBlessMissingTransaction tracks the duration of bless missing transaction operations.
	// This histogram measures the time taken to handle missing transactions,
	// which is an important aspect of subtree validation.
	prometheusSubtreeValidationBlessMissingTransaction prometheus.Histogram

	// prometheusSubtreeValidationBlessUnlockFailed counts transactions that were accepted
	// but whose two-phase-commit unlock failed, and were blessed anyway.
	prometheusSubtreeValidationBlessUnlockFailed prometheus.Counter

	// prometheusSubtreeValidationBlessUnlockRecovered counts transactions in that set that
	// the per-level retry in unlockAcceptedTransactions did manage to unlock.
	prometheusSubtreeValidationBlessUnlockRecovered prometheus.Counter

	// prometheusSubtreeValidationConflictingKeptAside counts txs of peer subtrees kept aside
	// because they conflict with txs this node accepted, until a block references them. It
	// counts per validation pass: a subtree validated again after an interrupted pass counts again.
	prometheusSubtreeValidationConflictingKeptAside prometheus.Counter

	// prometheusSubtreeValidationBlessUnlockRetryFailedBatches counts unlock retry calls that
	// returned an error. SetLocked reports the first error without per-record results, so the
	// unit is one call, not one transaction: on a failed call some or all of its hashes stay
	// locked until they are mined. The same goes for a retry left unrun because the unlock
	// context was already done.
	prometheusSubtreeValidationBlessUnlockRetryFailedBatches prometheus.Counter

	// prometheusSubtreeValidationSetTXMetaCacheKafkaBatch tracks the duration of processing one
	// SetCacheMulti batch from a Kafka message. One observation per Kafka message that contained
	// at least one ADD entry, regardless of how many entries the batch held.
	prometheusSubtreeValidationSetTXMetaCacheKafkaBatch prometheus.Histogram

	// prometheusSubtreeValidationSetTXMetaCacheKafkaCount counts individual ADD entries
	// processed from Kafka (attempts, not successes — failures are tracked separately by
	// prometheusSubtreeValidationSetTXMetaCacheKafkaErrors, matching the pre-batching
	// behaviour where the histogram was observed regardless of cache write outcome).
	// Pre-batching this was the auto-emitted "set_tx_meta_cache_kafka_count" of the
	// duration histogram; the batched dispatch path emits one histogram observation per
	// Kafka message, so the per-entry rate moved to this explicit counter to keep
	// `rate(set_tx_meta_cache_kafka_count[…])` reading entries/sec.
	prometheusSubtreeValidationSetTXMetaCacheKafkaCount prometheus.Counter

	// prometheusSubtreeValidationDelTXMetaCacheKafka tracks the duration of deleting tx meta cache from kafka operations.
	// This histogram measures the time taken to remove transaction metadata from the cache
	// based on Kafka messages, which is an important maintenance operation.
	prometheusSubtreeValidationDelTXMetaCacheKafka prometheus.Histogram

	// prometheusSubtreeValidationSetTXMetaCacheKafkaErrors counts errors setting tx meta cache from kafka operations.
	// This counter tracks how often errors occur when updating the transaction metadata cache
	// from Kafka messages, which helps identify issues with the cache or Kafka connection.
	prometheusSubtreeValidationSetTXMetaCacheKafkaErrors prometheus.Counter

	// prometheusSubtreeKafkaMalformed counts malformed Kafka subtree messages that were dropped,
	// labelled by the reason for the drop. Returning nil from the consumer for permanently-malformed
	// messages preserves Kafka offset progression (avoids a poison-pill retry loop), but ops still
	// need a signal so they can detect malformed-message bursts that would otherwise be invisible.
	// Reason labels: nil_message, too_short, unmarshal_failure, bad_hash, bad_url.
	prometheusSubtreeKafkaMalformed *prometheus.CounterVec

	// prometheusSubtreeAlreadyExistsSkipped counts subtree Kafka messages skipped because the
	// subtree already exists. This is individually benign (best-effort, no retries), but without
	// a metric a spike in the rate would be invisible.
	prometheusSubtreeAlreadyExistsSkipped prometheus.Counter

	// prometheusRecentlyFailedPeerSubtreesSkipped counts peer subtree announcements skipped because
	// the subtree failed validation within subtreevalidation_failedSubtreeNegativeCacheTTL.
	prometheusRecentlyFailedPeerSubtreesSkipped prometheus.Counter

	// prometheusBlockMissingSubtrees counts subtrees that a block listed and the node did not hold.
	prometheusBlockMissingSubtrees prometheus.Counter

	// prometheusBlockMissingSubtreesOutstanding is the number of those subtrees still being fetched and validated.
	prometheusBlockMissingSubtreesOutstanding prometheus.Gauge

	// prometheusSkippedSubtrees counts peer subtrees announced while the node was catching up, by
	// outcome: recorded (newly kept), evicted (oldest dropped when full), expired (announced more
	// than skippedSubtreeMaxAge before its replay), requeued (kept again because the node was
	// catching up again), dropped (the node was IDLE at replay), replayed (validated or already
	// stored), replay_failed.
	prometheusSkippedSubtrees *prometheus.CounterVec

	// prometheusPeerSubtreeAdmissionWait tracks how long a peer subtree waited for a
	// subtreevalidation_peerSubtreeConcurrency slot, and prometheusPeerSubtreeAdmissionWaiting
	// how many are waiting now. Together they show whether the limit is too low.
	prometheusPeerSubtreeAdmissionWait    prometheus.Histogram
	prometheusPeerSubtreeAdmissionWaiting prometheus.Gauge
)

var (
	prometheusMetricsInitOnce sync.Once
)

func InitPrometheusMetrics() {
	prometheusMetricsInitOnce.Do(_initPrometheusMetrics)
}

func _initPrometheusMetrics() {
	prometheusHealth = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "health",
			Help:      "Histogram of calls to health endpoint",
			Buckets:   util.MetricsBucketsMilliLongSeconds,
		},
	)

	prometheusSubtreeValidationCheckSubtree = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "check_subtree",
			Help:      "Duration of calls to checkSubtree endpoint",
			Buckets:   util.MetricsBucketsMilliLongSeconds,
		},
	)

	prometheusSubtreeValidationCachedConflictProbes = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "cached_subtree_conflict_probes_total",
			Help:      "Transactions of already-cached subtrees whose conflicting flag was read from the UTXO store during block blessing",
		},
	)

	prometheusSubtreeValidationStoredVerdictRechecks = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "stored_verdict_rechecks_total",
			Help:      "Stored transactions a block checked again in full because their stored verdict does not hold at the block's height",
		},
	)

	prometheusSubtreeValidationValidateSubtree = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "validate_subtree",
			Help:      "Histogram of subtrees validated",
			Buckets:   util.MetricsBucketsMilliLongSeconds,
		},
	)

	prometheusSubtreeValidationValidateSubtreeRetry = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "validate_subtree_retry",
			Help:      "Number of retries when subtrees validated",
		},
	)

	prometheusSubtreeValidationValidateSubtreeHandler = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "validate_subtree_handler",
			Help:      "Duration of subtree handler",
			Buckets:   util.MetricsBucketsMilliLongSeconds,
		},
	)

	prometheusSubtreeValidationValidateSubtreeDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "validate_subtree_duration",
			Help:      "Duration of validate subtree",
			Buckets:   util.MetricsBucketsMilliLongSeconds,
		},
	)

	prometheusSubtreeValidationBatchStep = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "batch_step",
			Help:      "Duration of each step of the catch-up batch path, per load batch; resolve and check overlap, check_after_reads is the check time after the last parent read",
			Buckets:   util.MetricsBucketsMilliLongSeconds,
		},
		[]string{"step"},
	)

	prometheusSubtreeValidationBatchTxs = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "batch_txs",
			Help:      "Transactions handled by the catch-up batch path, by outcome",
		},
		[]string{"outcome"},
	)

	prometheusSubtreeValidationBatchParentOutputs = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "batch_parent_outputs",
			Help:      "Previous outputs resolved by the catch-up batch path, by source",
		},
		[]string{"source"},
	)

	prometheusSubtreeValidationBatchLists = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "batch_lists",
			Help:      "SpendAndCreateMulti lists written by the catch-up batch path",
		},
	)

	prometheusSubtreeValidationBlessMissingTransaction = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "bless_missing_transaction",
			Help:      "Duration of bless missing transaction",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusSubtreeValidationBlessUnlockFailed = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "bless_unlock_failed",
			Help:      "Accepted transactions blessed although their two-phase-commit unlock failed",
		},
	)

	prometheusSubtreeValidationBlessUnlockRecovered = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "bless_unlock_recovered",
			Help:      "Accepted transactions the per-level unlock retry unlocked, subset of bless_unlock_failed",
		},
	)

	prometheusSubtreeValidationConflictingKeptAside = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "conflicting_kept_aside",
			Help:      "Transactions of peer subtrees kept aside because they conflict with accepted transactions, until a block references them, counted per validation pass",
		},
	)

	prometheusSubtreeValidationBlessUnlockRetryFailedBatches = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "bless_unlock_retry_failed_batches",
			Help:      "Unlock retry calls that returned an error, per call not per transaction, the unlocked set of such a call is unknown",
		},
	)

	prometheusSubtreeValidationSetTXMetaCacheKafkaBatch = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "set_tx_meta_cache_kafka_batch",
			Help:      "Duration of one SetCacheMulti batch from a Kafka txmeta message (per Kafka message, not per entry)",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	prometheusSubtreeValidationSetTXMetaCacheKafkaCount = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "set_tx_meta_cache_kafka_count",
			Help:      "Number of ADD entries processed from Kafka (per-entry; attempts, not successes — failures separately in *_errors)",
		},
	)

	prometheusSubtreeValidationDelTXMetaCacheKafka = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "del_tx_meta_cache_kafka",
			Help:      "Duration of deleting tx meta cache from kafka",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	prometheusSubtreeValidationSetTXMetaCacheKafkaErrors = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "set_tx_meta_cache_kafka_errors",
			Help:      "Number of errors setting tx meta cache from kafka",
		},
	)

	prometheusSubtreeKafkaMalformed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "kafka_malformed_messages_total",
			Help:      "Number of malformed Kafka subtree messages dropped, by reason",
		},
		[]string{"reason"},
	)

	prometheusSubtreeAlreadyExistsSkipped = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "subtree_already_exists_skipped_total",
			Help:      "Number of subtree Kafka messages skipped because the subtree already exists",
		},
	)

	prometheusRecentlyFailedPeerSubtreesSkipped = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "recently_failed_peer_subtrees_skipped_total",
			Help:      "Peer subtree announcements skipped because the subtree failed validation within subtreevalidation_failedSubtreeNegativeCacheTTL",
		},
	)

	prometheusBlockMissingSubtrees = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "block_missing_subtrees_total",
			Help:      "Number of subtrees that a block listed and the node did not hold",
		},
	)

	prometheusBlockMissingSubtreesOutstanding = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "block_missing_subtrees_outstanding",
			Help:      "Number of missing block subtrees still being fetched and validated",
		},
	)

	prometheusSkippedSubtrees = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "skipped_peer_subtrees_total",
			Help:      "Peer subtrees announced while the node was catching up, by outcome (recorded, evicted, expired, requeued, dropped, replayed, replay_failed)",
		},
		[]string{"outcome"},
	)

	prometheusPeerSubtreeAdmissionWait = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "peer_subtree_admission_wait",
			Help:      "Seconds a peer subtree waited for a validation slot (subtreevalidation_peerSubtreeConcurrency)",
			Buckets:   util.MetricsBucketsMilliLongSeconds,
		},
	)

	prometheusPeerSubtreeAdmissionWaiting = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "subtreevalidation",
			Name:      "peer_subtree_admission_waiting",
			Help:      "Peer subtrees waiting for a validation slot (subtreevalidation_peerSubtreeConcurrency)",
		},
	)
}

// prometheusSubtreeValidationTxMetaBucketsMismatch counts v2 txmeta batches
// received with a producer BucketsCount different from this binary's
// compile-time cache count, labelled by the producer's count. Non-zero means
// producer and receiver cache bucket ranges overlap and the Kafka partition
// alignment has degraded to lock contention; see txmetaHandler.
var prometheusSubtreeValidationTxMetaBucketsMismatch = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "subtree_validation_txmeta_buckets_mismatch_total",
		Help: "Total v2 txmeta batches whose producer BucketsCount differs from this binary's compile-time cache BucketsCount, by producer count",
	},
	[]string{"producer_buckets"},
)
