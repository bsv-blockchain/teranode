/*
Package validator implements comprehensive BSV Blockchain transaction validation functionality
for the Teranode blockchain node. This service provides critical validation operations
including transaction structure validation, script execution, UTXO verification, and
consensus rule enforcement to ensure blockchain integrity and compliance.

The validator service integrates with multiple Teranode components:
- UTXO store for unspent transaction output verification
- Script engine for Bitcoin script execution and validation
- Block processor for coordinated validation workflows
- Mempool for transaction pre-validation before block inclusion

This metrics.go file implements Prometheus metrics collection for the validator service,
providing detailed monitoring and observability of transaction validation operations.
The metrics track performance, error rates, validation times, and resource utilization
to enable comprehensive monitoring of the validation pipeline's health and efficiency.

Key metrics categories include:
- Health check monitoring and service availability
- Transaction validation performance and timing
- Script validation execution metrics
- Batch processing performance tracking
- UTXO operations and database interactions
- Error rates and validation failure analysis
*/
package validator

import (
	"sync"

	"github.com/bsv-blockchain/teranode/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Prometheus metrics collectors
var (
	// prometheusHealth tracks the number of health check calls
	prometheusHealth prometheus.Counter

	// prometheusInvalidTransactions counts the total number of transactions that failed validation.
	// This counter increments for each transaction that violates consensus rules, has invalid scripts,
	// or fails structural validation checks. High values may indicate network attacks or client issues.
	prometheusInvalidTransactions prometheus.Counter

	// prometheusMissingParentTransactions counts Kafka-sourced transactions rejected only because
	// their parent UTXO has not been seen yet (ErrTxMissingParent). Kept separate from
	// prometheusInvalidTransactions because this is an ordering artifact of the validatortxs
	// topic's concurrent per-partition consumption, not a genuinely invalid or attack transaction.
	prometheusMissingParentTransactions prometheus.Counter

	// prometheusValidatorDAHGraceBlessed counts transactions returned as already validated because
	// their parent record is gone and their own record is mined on the current chain.
	prometheusValidatorDAHGraceBlessed prometheus.Counter

	// prometheusValidatorDAHGraceFault counts grace decisions aborted by a store or blockchain
	// fault, labelled by stage (meta_read, chain_check).
	prometheusValidatorDAHGraceFault *prometheus.CounterVec

	// prometheusHeldLimitShedTransactions counts Kafka-sourced transactions that block assembly
	// refused at its in-memory transaction limit. Kept separate from
	// prometheusInvalidTransactions because the transaction was valid; the node had no room for
	// it, and the validator unwound and dropped it.
	prometheusHeldLimitShedTransactions prometheus.Counter

	// prometheusValidatorParentCommitRetries counts retries spent waiting for a parent
	// transaction to finish its own commit, labelled by condition (TX_LOCKED or
	// TX_CREATING). Paired with prometheusValidatorParentCommitExhausted, this gives the
	// denominator the logs cannot: a node retrying often but succeeding looks identical in
	// the logs to one that is fine, because only the give-up path warns. Counted rather
	// than logged per retry — at Teranode's transaction rates a log line per retry is a
	// flood, and the useful question ("how close are we to the budget?") is a rate.
	prometheusValidatorParentCommitRetries *prometheus.CounterVec

	// prometheusValidatorParentCommitExhausted counts transactions rejected because the
	// retry budget ran out while the parent was still committing, labelled by condition.
	// This is the alertable one: the transaction was valid, and on every intake path
	// except legacy p2p relay (which parks it in netsync's orphan pool) nothing is
	// holding it, so the increment marks a transaction the node lost.
	prometheusValidatorParentCommitExhausted *prometheus.CounterVec

	// prometheusValidatorUnlockFailed counts accepted transactions whose two-phase-commit
	// unlock failed or timed out. The transaction was spent and created; it stays locked
	// until it is mined, so its descendants are answered TX_LOCKED until then.
	prometheusValidatorUnlockFailed prometheus.Counter

	// prometheusTransactionValidateTotal measures the complete end-to-end validation time for transactions.
	// This histogram tracks the total time spent validating a transaction from initial receipt through
	// final validation completion, including all validation steps and database operations. Units: seconds.
	prometheusTransactionValidateTotal prometheus.Histogram

	// prometheusTransactionValidate measures the time spent in individual transaction validation steps.
	// This histogram captures the duration of core validation operations excluding script execution,
	// such as structure validation, input/output checks, and consensus rule verification. Units: seconds.
	prometheusTransactionValidate prometheus.Histogram

	// prometheusTransactionExend measures transaction extension operations
	prometheusTransactionExtend prometheus.Histogram

	// prometheusTransactionValidateScripts measures individual validation script steps
	prometheusTransactionValidateScripts prometheus.Histogram

	// prometheusTransactionValidateBatch measures the performance of batch validation operations.
	// This histogram tracks the time required to validate multiple transactions together, enabling
	// analysis of batch processing efficiency and optimization opportunities. Units: seconds.
	prometheusTransactionValidateBatch prometheus.Histogram

	// prometheusTransactionSpendUtxos measures the time spent processing UTXO spending operations.
	// This histogram tracks database operations for retrieving, validating, and marking UTXOs as spent
	// during transaction validation. High values may indicate database performance issues. Units: seconds.
	prometheusTransactionSpendUtxos prometheus.Histogram

	// getTransactionInputBlockHeights measures the time taken to retrieve UTXO block heights.
	// This histogram tracks database queries to determine the block height of transaction inputs,
	// which is required for certain consensus rules and validation checks. Units: seconds.
	getTransactionInputBlockHeights prometheus.Histogram

	// prometheusTransaction2PhaseCommit measures the time spent in 2-phase commit operations.
	// This histogram tracks the duration of distributed transaction coordination, including
	// prepare and commit phases for ensuring data consistency across multiple services. Units: seconds.
	prometheusTransaction2PhaseCommit prometheus.Histogram

	// prometheusValidateTransaction measures the overall time spent processing transactions.
	// This histogram captures the complete transaction processing pipeline from receipt through
	// final validation, including all validation steps, database operations, and result handling. Units: seconds.
	prometheusValidateTransaction prometheus.Histogram

	// prometheusTransactionSize tracks the distribution of transaction sizes processed by the validator.
	// This histogram provides insights into transaction size patterns, helping optimize memory allocation
	// and processing strategies for different transaction types. Units: bytes.
	prometheusTransactionSize prometheus.Histogram

	// prometheusValidatorSendToBlockAssembly measures the time spent sending validated transactions to block assembly.
	// This histogram tracks the duration of communication with the block assembly service, including
	// message serialization, network transmission, and acknowledgment processing. Units: seconds.
	prometheusValidatorSendToBlockAssembly prometheus.Histogram

	// prometheusValidatorSendToBlockValidationKafka measures Kafka publishing operations for block validation events.
	// This histogram tracks the time required to publish validation results to Kafka topics used for
	// block validation coordination and inter-service communication. Units: seconds.
	prometheusValidatorSendToBlockValidationKafka prometheus.Histogram

	// prometheusValidatorSendToP2PKafka measures Kafka publishing operations for peer-to-peer network events.
	// This histogram tracks the duration of publishing transaction validation results to P2P Kafka topics,
	// enabling efficient propagation of validation status across the network. Units: seconds.
	prometheusValidatorSendToP2PKafka prometheus.Histogram

	// prometheusValidatorSetTxMeta measures the time spent updating transaction metadata.
	// This histogram tracks database operations for storing and updating transaction metadata,
	// including validation status, processing timestamps, and related transaction information. Units: seconds.
	prometheusValidatorSetTxMeta prometheus.Histogram

	// prometheusKafkaBackpressurePaused is 1 while the backpressure controller
	// has the tx Kafka consumer paused, 0 otherwise.
	prometheusKafkaBackpressurePaused prometheus.Gauge

	// prometheusKafkaCheckpointPaused is 1 while the unmined transaction gate
	// has the tx Kafka consumer paused because height reads fail, 0 otherwise.
	prometheusKafkaCheckpointPaused prometheus.Gauge

	// prometheusKafkaBackpressurePauseTotal counts pause transitions.
	prometheusKafkaBackpressurePauseTotal prometheus.Counter

	// prometheusKafkaBackpressureResumeTotal counts resume transitions (including
	// fail-open and max-pause resumes).
	prometheusKafkaBackpressureResumeTotal prometheus.Counter

	// prometheusKafkaBackpressurePausedSecondsTotal accumulates total seconds the
	// consumer has spent paused by the controller.
	prometheusKafkaBackpressurePausedSecondsTotal prometheus.Counter

	// prometheusKafkaBackpressurePauseSeconds holds how long the current pause has run, in
	// seconds, under the cause label age, fill or held, and 0 once the consumer resumes.
	prometheusKafkaBackpressurePauseSeconds *prometheus.GaugeVec

	// prometheusKafkaBackpressureReadErrors tracks the current consecutive
	// queue-stats read-error streak (resets to 0 on a good read).
	prometheusKafkaBackpressureReadErrors prometheus.Gauge

	// prometheusValidatorShedUnwindTotal counts attempted unwinds of a queue-full
	// shed's store work (delete the record, then unspend the inputs).
	prometheusValidatorShedUnwindTotal prometheus.Counter

	// prometheusValidatorShedRolledForwardKept counts queue-full sheds of a record this
	// attempt only rolled forward. The record is not this attempt's work, so it is not
	// unwound: it stays finalized and locked for the unmined reload.
	prometheusValidatorShedRolledForwardKept prometheus.Counter

	// prometheusValidatorShedUnwindFailures counts unwinds whose delete or unspend
	// returned an error, whatever the outcome then was. It is the "something in the
	// unwind failed at all" signal and deliberately overlaps the two counters below:
	// a delete that failed after the master record had already gone still counts
	// here, even though the unwind went on to unspend the inputs successfully —
	// shed_unwind_residue_total is the one that says so. What every increment
	// guarantees is an error log carrying the txid and the outpoints; what it no
	// longer implies on its own is that the transaction was left locked or its
	// inputs left spent.
	//
	// It counts UNWINDS, not failing operations: one unwind moves it by at most one,
	// including on the residue arm where the delete failed and the unspend then
	// failed too. That is what keeps it comparable against shed_unwind_total and
	// pairable with the residue, aborted and unverified counters — the arithmetic
	// the metrics reference asks operators to do.
	prometheusValidatorShedUnwindFailures prometheus.Counter

	// prometheusValidatorShedUnwindAborted counts unwinds abandoned by the
	// verify-after-delete guard because the store reported a successful delete but the
	// record was still readable. Kept distinct from the failure counter so "the store
	// did not honour Delete" is visibly different from "the unspend failed", and
	// distinct from the unverified counter below because this one is a store-contract
	// violation an operator fixes by wiring, not by reconciling outpoints.
	prometheusValidatorShedUnwindAborted prometheus.Counter

	// prometheusValidatorShedUnwindUnverified counts unwinds abandoned because the
	// record's absence could not be CONFIRMED after the bounded retry — a read that
	// kept failing, rather than a record that was still there. It covers both
	// read-back rounds, the one after the delete and the one before the unspend. The
	// inputs are left spent by a record whose deletion is unconfirmed; the error log
	// carries the txid and the outpoints to reconcile from.
	prometheusValidatorShedUnwindUnverified prometheus.Counter

	// prometheusValidatorShedUnwindResidue counts unwinds whose complete delete
	// failed AFTER the master record had already gone: the record cannot be mined
	// unless another submission creates the transaction again, the inputs are
	// unspent unless the read before the unspend stops it or the unspend fails, and orphan
	// pagination children and/or an
	// external blob may remain. Counted in addition to shed_unwind_failures_total,
	// which is the "the delete failed at all" signal.
	prometheusValidatorShedUnwindResidue prometheus.Counter

	// prometheusValidatorShedDroppedTotal counts transactions dropped after the
	// bounded block-assembly handoff retry on the Kafka ingest path. Propagation has
	// already returned success to the submitter by then, so these drops are silent
	// from the client's point of view — this is the counter to alert on.
	prometheusValidatorShedDroppedTotal prometheus.Counter

	// prometheusValidatorShedInBlockDroppedTotal counts block-context transactions
	// kept Locked outside the block-assembly template because the ingest queue was
	// full. The transaction is valid and stays Locked; it is simply not
	// mineable by this node until the next unmined reload. The validator schedules a
	// check for each burst of them and resets block assembly if no block has unlocked
	// them (prometheusValidatorShedInBlockRecoveryResets). The reload reads Locked
	// unmined records, adds them to the template and unlocks them.
	prometheusValidatorShedInBlockDroppedTotal prometheus.Counter

	// prometheusValidatorShedInBlockRecoveryResets counts the block assembly resets the
	// validator requested to recover transactions an in-block shed kept Locked.
	prometheusValidatorShedInBlockRecoveryResets prometheus.Counter

	// prometheusValidatorShedUnwindReappeared counts shed unwinds aborted because the
	// record was CONCLUSIVELY readable again immediately before the unspend: another
	// submission of the same txid now owns those spends, and clearing them would free
	// the inputs of a live transaction. A pre-unspend read that merely kept failing is
	// shed_unwind_unverified_total instead, so this counter stays a clean signal that
	// concurrent same-txid submissions are real in this deployment.
	prometheusValidatorShedUnwindReappeared prometheus.Counter

	// prometheusValidatorShedUnwindUnownedRecord counts shed unwinds aborted on the
	// spend-only (SkipUtxoCreation) shape because a record this call did not create is
	// present, or on utxoset the journal recorded a spend to restore at least half the
	// retention below the store's height, so its inputs are left spent. Through the validator
	// that happens only at off or shadow: at strict lane input it refuses the spend-only shape
	// with block assembly before spending. Kept apart from the reappearance
	// counter deliberately: that one means a record came back after this call deleted
	// it, while this one means a record, or on utxoset such an old spend, was there when
	// the unwind read — a different operator problem, and folding them would destroy the reappearance counter as the signal
	// that per-txid serialisation is needed.
	prometheusValidatorShedUnwindUnownedRecord prometheus.Counter

	// prometheusValidatorShedUnwindRefused counts shed unwinds the store refused, so the
	// transaction stays stored with its inputs spent. reason is block_or_child when a block
	// check or a child spend relies on the record, or it is no longer locked and unmined, and
	// large when it has pagination records or more inputs than one claim can free.
	prometheusValidatorShedUnwindRefused *prometheus.CounterVec

	// prometheusValidatorHandoffDeadlineTotal counts block-assembly handoffs that hit
	// the validator's own handoff deadline instead of returning a shed or a success. A
	// recurring non-zero value points at a settings skew between this process's copy of
	// blockassembly_queueFullWaitTimeout and the value the block-assembly process
	// enforces: the deadline then fires before the shed arrives, so the shed is neither
	// classified nor unwound and the transaction is left locked for the unmined reload.
	prometheusValidatorHandoffDeadlineTotal prometheus.Counter

	// prometheusValidatorExistingTxLockedUnmined counts resubmits that found an
	// existing record locked, unmined and not conflicting. The causes are a conflict
	// resolution in flight, a submission interrupted before its hand-off, and a
	// block-context transaction shed from the ingest queue, which is left Locked
	// outside the template on purpose. The store cannot distinguish them, so a
	// rising value is not by itself a fault; compare it with
	// shed_inblock_dropped_total.
	prometheusValidatorExistingTxLockedUnmined prometheus.Counter

	// prometheusValidatorExistingTx counts transactions skipped because the UTXO
	// store already holds them.
	prometheusValidatorExistingTx prometheus.Counter
)

// Synchronization primitives
var (
	// prometheusMetricsInitOnce ensures metrics are initialized only once
	prometheusMetricsInitOnce sync.Once
)

// initPrometheusMetrics initializes all Prometheus metrics
// This function is called once during service startup
func initPrometheusMetrics() {
	prometheusMetricsInitOnce.Do(_initPrometheusMetrics)
}

// _initPrometheusMetrics is the actual initialization function for Prometheus metrics
// This function creates and registers all metrics with appropriate configuration
func _initPrometheusMetrics() {
	// Health check counter
	prometheusHealth = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "health",
			Help:      "Number of calls to the health endpoint",
		},
	)

	// Invalid transactions counter
	prometheusInvalidTransactions = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "invalid_transactions",
			Help:      "Number of transactions found invalid by the validator service",
		},
	)

	// Missing-parent transactions counter (Kafka intake only)
	prometheusMissingParentTransactions = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "missing_parent_transactions",
			Help:      "Number of Kafka-sourced transactions rejected because their parent UTXO had not been seen yet (ordering artifact, not necessarily invalid)",
		},
	)

	prometheusValidatorDAHGraceBlessed = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "dah_grace_blessed_total",
			Help:      "Number of transactions accepted without re-validation because their parent was gone and they are mined on the current chain",
		},
	)

	prometheusValidatorDAHGraceFault = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "dah_grace_fault_total",
			Help:      "Number of DAH-evicted-parent grace decisions aborted by a store or blockchain fault, by stage",
		},
		[]string{"stage"},
	)

	// Held-limit shed counter (Kafka intake only)
	prometheusHeldLimitShedTransactions = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "held_limit_shed_transactions",
			Help:      "Number of Kafka-sourced transactions dropped because block assembly refused them at its in-memory transaction limit (valid transactions, not invalid ones)",
		},
	)

	// Total validation time histogram
	prometheusTransactionValidateTotal = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "transactions_validate_total",
			Help:      "Histogram of total transaction validation",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	// Individual validation steps histogram
	prometheusTransactionValidate = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "transactions_validate",
			Help:      "Histogram of transaction validation",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	prometheusTransactionExtend = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "transactions_extend",
			Help:      "Histogram of transaction extension operations",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	// Individual validation script steps histogram
	prometheusTransactionValidateScripts = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "transactions_validate_scripts",
			Help:      "Histogram of transaction script validation",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	// Batch validation histogram
	prometheusTransactionValidateBatch = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "transactions_validate_batch",
			Help:      "Histogram of transaction batch validation",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	// UTXO spending operations histogram
	prometheusTransactionSpendUtxos = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "transactions_spend_utxos",
			Help:      "Histogram of transaction spending utxos",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	// UTXO heights histogram
	getTransactionInputBlockHeights = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "transactions_input_block_heights",
			Help:      "Histogram of transaction input block heights",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	// 2-phase commit operations histogram
	prometheusTransaction2PhaseCommit = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "transactions_2phase_commit",
			Help:      "Histogram of 2-phase commit operations",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	// Overall transaction processing histogram
	prometheusValidateTransaction = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "transactions",
			Help:      "Histogram of transaction processing by the validator service",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	// Transaction size histogram
	prometheusTransactionSize = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "transactions_size",
			Help:      "Size of transactions processed by the validator service",
			Buckets:   util.MetricsBucketsSize,
		},
	)

	// Parent-commit retry counters
	prometheusValidatorParentCommitRetries = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "parent_commit_retries",
			Help:      "Retries spent waiting for a parent transaction to finish committing, by condition",
		},
		[]string{"condition"},
	)

	prometheusValidatorParentCommitExhausted = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "parent_commit_exhausted",
			Help:      "Transactions rejected because the parent-commit retry budget ran out, by condition",
		},
		[]string{"condition"},
	)

	prometheusValidatorUnlockFailed = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "unlock_failed",
			Help:      "Accepted transactions whose two-phase-commit unlock failed and stay locked until mined",
		},
	)

	// Block assembly operations histogram
	prometheusValidatorSendToBlockAssembly = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "send_to_block_assembly",
			Help:      "Histogram of sending transactions to block assembly",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	// Block validation Kafka operations histogram
	prometheusValidatorSendToBlockValidationKafka = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "send_to_blockvalidation_kafka",
			Help:      "Histogram of sending transactions to block validation kafka",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	// P2P Kafka operations histogram
	prometheusValidatorSendToP2PKafka = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "send_to_p2p_kafka",
			Help:      "Histogram of sending rejected transactions to p2p kafka",
			Buckets:   util.MetricsBucketsMicroSeconds,
		},
	)

	// Transaction metadata operations histogram
	prometheusValidatorSetTxMeta = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "set_tx_meta",
			Help:      "Histogram of validator set tx meta",
			Buckets:   util.MetricsBucketsMilliSeconds,
		},
	)

	prometheusKafkaCheckpointPaused = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "kafka_checkpoint_paused",
			Help:      "1 while the unmined transaction gate has the tx Kafka consumer paused because the best height cannot be read, 0 otherwise",
		},
	)

	prometheusKafkaBackpressurePaused = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "kafka_backpressure_paused",
			Help:      "1 while the backpressure controller has the tx Kafka consumer paused, 0 otherwise",
		},
	)

	prometheusKafkaBackpressurePauseTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "kafka_backpressure_pause_total",
			Help:      "Number of times the backpressure controller paused the tx Kafka consumer",
		},
	)

	prometheusKafkaBackpressureResumeTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "kafka_backpressure_resume_total",
			Help:      "Number of times the backpressure controller resumed the tx Kafka consumer (including fail-open and max-pause resumes)",
		},
	)

	prometheusKafkaBackpressurePausedSecondsTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "kafka_backpressure_paused_seconds_total",
			Help:      "Total seconds the tx Kafka consumer has spent paused by the backpressure controller",
		},
	)

	prometheusKafkaBackpressurePauseSeconds = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "kafka_backpressure_pause_seconds",
			Help:      "Seconds the current backpressure pause has run, by cause (age, fill or held), 0 once the consumer resumes",
		},
		[]string{"cause"},
	)

	prometheusKafkaBackpressureReadErrors = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "kafka_backpressure_read_errors",
			Help:      "Current consecutive queue-stats read-error streak (resets to 0 on a good read)",
		},
	)

	prometheusValidatorShedUnwindTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_unwind_total",
			Help:      "Number of times a queue-full shed's store work was unwound (record deleted, then inputs unspent)",
		},
	)

	prometheusValidatorShedRolledForwardKept = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_rolled_forward_kept_total",
			Help:      "Number of queue-full sheds of a record this attempt only rolled forward; the record is left finalized and locked for the unmined reload instead of being unwound",
		},
	)

	prometheusValidatorShedUnwindFailures = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_unwind_failures_total",
			Help:      "Number of shed unwinds whose delete or unspend returned an error; pair with shed_unwind_residue_total, shed_unwind_aborted_total and shed_unwind_unverified_total to see what the failure left behind",
		},
	)

	prometheusValidatorShedUnwindAborted = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_unwind_aborted_total",
			Help:      "Number of shed unwinds abandoned because the record was still readable after a delete the store reported as successful",
		},
	)

	prometheusValidatorShedUnwindUnverified = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_unwind_unverified_total",
			Help:      "Number of shed unwinds abandoned because the record's deletion could not be confirmed after the bounded retry, leaving its inputs spent",
		},
	)

	prometheusValidatorShedUnwindResidue = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_unwind_residue_total",
			Help:      "Number of shed unwinds where the master record was deleted but the rest of the cascade failed, leaving orphan pagination children or an external blob",
		},
	)

	prometheusValidatorShedDroppedTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_dropped_total",
			Help:      "Number of transactions dropped after the bounded block assembly handoff retry on the Kafka ingest path, whose submitter was already told the transaction was accepted",
		},
	)

	prometheusValidatorShedInBlockDroppedTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_inblock_dropped_total",
			Help:      "Number of block-context transactions kept Locked outside the block-assembly template because the ingest queue was full; a block assembly reset or restart restores them",
		},
	)

	prometheusValidatorShedInBlockRecoveryResets = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_inblock_recovery_resets_total",
			Help:      "Number of block assembly resets the validator requested because transactions an in-block shed kept Locked were still outside the template",
		},
	)

	prometheusValidatorShedUnwindReappeared = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_unwind_reappeared_total",
			Help:      "Number of shed unwinds aborted because the record was present again immediately before the unspend, so another submission owns those spends",
		},
	)

	prometheusValidatorShedUnwindUnownedRecord = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_unwind_unowned_record_total",
			Help:      "Number of shed unwinds aborted on the spend-only (SkipUtxoCreation) shape because a record this call did not create is present, or on utxoset the journal recorded a spend to restore at least half the retention below the store's height, so its inputs are left spent",
		},
	)

	prometheusValidatorShedUnwindRefused = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "shed_unwind_refused_total",
			Help:      "Number of shed unwinds the store refused, so the transaction stays stored with its inputs spent, by reason: block_or_child or large",
		},
		[]string{"reason"},
	)

	prometheusValidatorHandoffDeadlineTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "handoff_deadline_total",
			Help:      "Number of block assembly handoffs that hit the validator's own handoff deadline, so the shed was neither classified nor unwound",
		},
	)

	prometheusValidatorExistingTxLockedUnmined = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "existing_tx_locked_unmined_total",
			Help:      "Number of resubmits that found an existing transaction record locked, unmined and not conflicting. Causes include a conflict resolution in flight, an interrupted submission and a block-context transaction left outside the template by a queue shed",
		},
	)

	prometheusValidatorExistingTx = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "validator",
			Name:      "existing_tx_total",
			Help:      "Number of transactions skipped because the UTXO store already holds them",
		},
	)
}
