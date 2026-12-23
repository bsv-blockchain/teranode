// Package aerospike provides an Aerospike-based implementation of the UTXO store interface.
// It offers high performance, distributed storage capabilities with support for large-scale
// UTXO sets and complex operations like freezing, reassignment, and batch processing.
//
// # Architecture
//
// The implementation uses a combination of Aerospike Key-Value store and Lua scripts
// for atomic operations. Transactions are stored with the following structure:
//   - Main Record: Contains transaction metadata and up to utxostore_utxoBatchSize UTXOs (default 128)
//   - Pagination Records: Additional records for transactions with more outputs than utxostore_utxoBatchSize (default 128)
//   - External Storage: Optional blob storage for large transactions
//
// # Features
//
//   - Efficient UTXO lifecycle management (create, spend, unspend)
//   - Support for batched operations with LUA scripting
//   - Automatic cleanup of spent UTXOs through DAH
//   - Alert system integration for freezing/unfreezing UTXOs
//   - Metrics tracking via Prometheus
//   - Support for large transactions through external blob storage
//
// # Usage
//
//	store, err := aerospike.New(ctx, logger, settings, &url.URL{
//	    Scheme: "aerospike",
//	    Host:   "localhost:3000",
//	    Path:   "/test/utxos",
//	    RawQuery: "expiration=3600&set=txmeta",
//	})
//
// # Database Structure
//
// Normal Transaction:
//   - inputs: Transaction input data
//   - outputs: Transaction output data
//   - utxos: List of UTXO hashes
//   - totalUtxos: Total number of UTXOs
//   - spentUtxos: Number of spent UTXOs
//   - blockIDs: Block references
//   - isCoinbase: Coinbase flag
//   - spendingHeight: Coinbase maturity height
//   - frozen: Frozen status
//
// Large Transaction with External Storage:
//   - Same as normal but with external=true
//   - Transaction data stored in blob storage
//   - Multiple records when outputs exceed utxostore_utxoBatchSize
//
// # Thread Safety
//
// The implementation is fully thread-safe and supports concurrent access through:
//   - Atomic operations via Lua scripts
//   - Batched operations for better performance
//   - Lock-free reads with optimistic concurrency
package aerospike

import (
	"sync"

	"github.com/bsv-blockchain/teranode/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	prometheusUtxoMapGet    prometheus.Counter
	prometheusUtxoMapSpend  prometheus.Counter
	prometheusUtxoMapReset  prometheus.Counter
	prometheusUtxoMapDelete prometheus.Counter
	prometheusUtxoMapErrors *prometheus.CounterVec

	prometheusUtxoPartialSpendRollbacks *prometheus.CounterVec
	prometheusUtxoSpendRollbackFailed   prometheus.Counter
	prometheusUtxoSpendAbortInFlight    prometheus.Counter

	// prometheusAerospikeNativeRouting says, per route, whether the store sends the operation as a
	// native mod-teranode op (1) or on the UDF or filtered-expression path (0). A native-ops
	// deployment on a server build that fails a probe falls back silently otherwise.
	prometheusAerospikeNativeRouting *prometheus.GaugeVec

	// prometheusAerospikeConflictingTransactions is the size of the list ConflictingTxHashes last
	// read at utxostore_laneMigration lanes (conflicting_index.go).
	prometheusAerospikeConflictingTransactions prometheus.Gauge

	prometheusUtxoCreateBatch              prometheus.Histogram
	prometheusUtxoCreateBatchSize          prometheus.Histogram
	prometheusUtxoSpendBatch               prometheus.Histogram
	prometheusUtxoSpendBatchSize           prometheus.Histogram
	prometheusUtxoSpendExpressionLuaRetry  prometheus.Counter
	prometheusUtxoSpendExpressionLuaRetryN prometheus.Counter

	prometheusTxMetaAerospikeMapGet                   prometheus.Counter
	prometheusConflictWALFallbackScans                prometheus.Counter
	prometheusUtxostoreCreate                         prometheus.Counter
	prometheusTxMetaAerospikeMapErrors                *prometheus.CounterVec
	prometheusTxMetaAerospikeMapGetMulti              prometheus.Counter
	prometheusTxMetaAerospikeMapGetMultiN             prometheus.Counter
	prometheusTxMetaAerospikeMapGetCounterConflicting prometheus.Histogram
	prometheusTxMetaAerospikeMapGetConflicting        prometheus.Histogram

	prometheusTxMetaAerospikeMapSetMinedBatch     prometheus.Counter
	prometheusTxMetaAerospikeMapSetMinedBatchN    prometheus.Counter
	prometheusTxMetaAerospikeMapSetMinedBatchErrN prometheus.Counter

	// expired preservations whose master could not be restored after a failed child DAH follow-up
	prometheusTxMetaAerospikeExpiredPreservationRestoreFailed prometheus.Counter

	// longest-chain DAH updates whose master could not be restored after a failed page write
	prometheusTxMetaAerospikeLongestChainRestoreFailed prometheus.Counter

	// unmined transactions the block assembly scan left out because their external file is missing
	prometheusUnminedMissingExternalSkipped prometheus.Counter

	// metrics for external transactions
	prometheusTxMetaAerospikeMapGetExternal prometheus.Histogram
	prometheusTxMetaAerospikeMapSetExternal prometheus.Histogram

	// external parents the outpoint lookup read, by path: whole (a file read and parsed whole),
	// indexed (a 2.0 file read by position) and indexed_reread_whole (a 2.0 file read whole after
	// the check against the record could not settle it)
	prometheusExternalOutputReads *prometheus.CounterVec

	prometheusMetricsInitOnce sync.Once
)

// InitPrometheusMetrics initializes all Prometheus metrics for the Aerospike UTXO store.
// This function is safe to call multiple times as it uses sync.Once to ensure
// initialization happens only once. It should be called before any UTXO store
// operations that generate metrics.
func InitPrometheusMetrics() {
	prometheusMetricsInitOnce.Do(_initPrometheusMetrics)
}

// _initPrometheusMetrics performs the actual initialization of all Prometheus metrics.
// This is called only once via sync.Once from InitPrometheusMetrics.
func _initPrometheusMetrics() {
	prometheusUnminedMissingExternalSkipped = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "unmined_missing_external_skipped",
			Help:      "Unmined transactions the block assembly scan left out because the external store has no file for them",
		},
	)
	prometheusConflictWALFallbackScans = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "conflict_wal_fallback_scans",
			Help:      "Reads of the conflict WAL that scanned the namespace because the WAL index was missing or not built",
		},
	)
	prometheusTxMetaAerospikeMapGet = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "txmeta_get",
			Help:      "Number of txmeta get calls done to aerospike",
		},
	)
	prometheusUtxostoreCreate = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_store",
			Help:      "Number of Create calls done to aerospike",
		},
	)

	prometheusTxMetaAerospikeMapErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "txmeta_errors",
			Help:      "Number of txmeta map errors",
		},
		[]string{
			"function", // function raising the error
			"error",    // error returned
		},
	)
	prometheusTxMetaAerospikeMapGetMulti = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "txmeta_get_multi",
			Help:      "Number of txmeta get_multi calls done to aerospike map",
		},
	)
	prometheusTxMetaAerospikeMapGetMultiN = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "txmeta_get_multi_n",
			Help:      "Number of txmeta get_multi txs done to aerospike map",
		},
	)

	prometheusTxMetaAerospikeMapGetCounterConflicting = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "txmeta_get_counter_conflicting",
			Help:      "Duration of getting counter conflicting transactions from the blob store",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusTxMetaAerospikeMapGetConflicting = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "txmeta_get_conflicting",
			Help:      "Duration of getting conflicting transactions from the blob store",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusTxMetaAerospikeMapSetMinedBatch = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "txmeta_set_mined_batch",
			Help:      "Number of txmeta set_mined_batch calls done to aerospike map",
		},
	)
	prometheusTxMetaAerospikeMapSetMinedBatchN = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "txmeta_set_mined_batch_n",
			Help:      "Number of txmeta set_mined_batch txs done to aerospike map",
		},
	)
	prometheusTxMetaAerospikeExpiredPreservationRestoreFailed = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "expired_preservation_restore_failed",
			Help:      "Number of expired preservations whose master could not be restored after a failed child DAH follow-up",
		},
	)
	prometheusTxMetaAerospikeLongestChainRestoreFailed = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "longest_chain_restore_failed",
			Help:      "Number of longest-chain DAH updates whose master could not be restored after a failed pagination-record write",
		},
	)
	prometheusTxMetaAerospikeMapSetMinedBatchErrN = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "txmeta_set_mined_batch_err_n",
			Help:      "Number of txmeta set_mined_batch txs errors to aerospike map",
		},
	)

	prometheusUtxoMapGet = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_get",
			Help:      "Number of utxo get calls done to aerospike",
		},
	)
	// prometheusUtxoMapStore = promauto.NewCounter(
	// 	prometheus.CounterOpts{
	// 		Name: "aerospike_map_utxo_store",
	// 		Help: "Number of utxo store calls done to aerospike",
	// 	},
	// )
	// prometheusUtxoMapStoreSpent = promauto.NewCounter(
	// 	prometheus.CounterOpts{
	// 		Name: "aerospike_map_utxo_store_spent",
	// 		Help: "Number of utxo store calls that were already spent to aerospike",
	// 	},
	// )
	// prometheusUtxoMapReStore = promauto.NewCounter(
	// 	prometheus.CounterOpts{
	// 		Name: "aerospike_map_utxo_restore",
	// 		Help: "Number of utxo restore calls done to aerospike",
	// 	},
	// )
	prometheusUtxoMapSpend = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_spend",
			Help:      "Number of utxo spend calls done to aerospike",
		},
	)

	prometheusUtxoMapReset = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_reset",
			Help:      "Number of utxo reset calls done to aerospike",
		},
	)
	prometheusUtxoMapDelete = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_delete",
			Help:      "Number of utxo delete calls done to aerospike",
		},
	)
	prometheusUtxoMapErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_errors",
			Help:      "Number of utxo errors",
		},
		[]string{
			"function", // function raising the error
			"error",    // error returned
		},
	)

	// Rollback of partial spends is a corruption-prevention invariant (#1214), so
	// its outcome has to be observable: "fired" means the spends were reverted,
	// "spender_exists" means the ref was not dangling and the slots were left
	// alone, "indeterminate" means the existence probe failed and a ref may have
	// been left behind.
	prometheusUtxoPartialSpendRollbacks = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_partial_spend_rollbacks",
			Help:      "Outcome of rolling back the successful spends of a failed spend batch (fired|spender_exists|indeterminate|transient_lock|transient_creating)",
		},
		[]string{
			"outcome", // utxo.RollbackOutcomes: fired | spender_exists | indeterminate | transient_lock | transient_creating
		},
	)

	prometheusUtxoSpendRollbackFailed = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_spend_rollback_failed",
			Help:      "Spends that could not be reverted by a partial-spend rollback, i.e. potential dangling spender refs left behind (a count of spends, not of calls)",
		},
	)

	prometheusAerospikeNativeRouting = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "native_routing",
			Help:      "For replay_protection (spendMulti, spend and addDeletedChildren) and outpoint_only (outpoint-only spends): 1 when sent as a native mod-teranode op, 0 on the UDF or filtered-expression path. For outpoint_only_mode: 1 when the server proved on the UDF that it skips the utxo hash for outpoint-only spends",
		},
		[]string{"route"},
	)

	prometheusAerospikeConflictingTransactions = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "conflicting_transactions",
			Help:      "Number of transactions in the store that lost a double spend, set at utxostore_laneMigration lanes when block validation reads the list, which happens for a block with already-checked subtrees. At lanes losers are never deleted, so it only falls when one wins",
		},
	)

	prometheusUtxoSpendAbortInFlight = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_spend_abort_in_flight",
			Help:      "Spend items still in flight when the batch aborted, excluded from the rollback set and applied by the dispatcher afterwards (residual dangling-ref window, see #1291)",
		},
	)

	prometheusUtxoCreateBatch = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_create_batch",
			Help:      "Duration of utxo create batch",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusUtxoCreateBatchSize = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_create_batch_size",
			Help:      "Size of utxo create batch",
			Buckets:   util.MetricsBucketsSizeSmall,
		},
	)

	prometheusUtxoSpendBatch = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_spend_batch",
			Help:      "Duration of utxo spend batch",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusUtxoSpendBatchSize = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_spend_batch_size",
			Help:      "Size of utxo spend batch",
			Buckets:   util.MetricsBucketsSizeSmall,
		},
	)

	prometheusUtxoSpendExpressionLuaRetry = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_spend_expression_lua_retry",
			Help:      "Number of expression spend batches that triggered a retry through Lua because at least one record was filtered out (typically by the conservative utxoSpendableIn guard).",
		},
	)

	prometheusUtxoSpendExpressionLuaRetryN = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "utxo_spend_expression_lua_retry_records",
			Help:      "Number of individual records re-dispatched through Lua after being FILTERED_OUT by the expression path.",
		},
	)

	prometheusExternalOutputReads = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "external_output_reads",
			Help:      "External parents the outpoint lookup and output-only field reads take from the blob store, by path: whole (a whole read of a parent started, a failed one included; a cache hit or a joined read starts none), indexed (a 2.0 file read by position), indexed_reread_whole (a fall back to the whole parent after the record could not confirm the outputs read by position) and indexed_fault_whole (a fall back to the whole parent after the 2.0 file could not be read by position). A fall back is counted when asked for, and the cache or another lookup's read may answer it.",
		},
		[]string{"path"},
	)

	prometheusTxMetaAerospikeMapGetExternal = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "get_external",
			Help:      "Duration of getting an external transaction from the blob store",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusTxMetaAerospikeMapSetExternal = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "aerospike",
			Name:      "set_external",
			Help:      "Duration of setting an external transaction to the blob store",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)
}
