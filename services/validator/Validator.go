/*
Package validator implements BSV Blockchain transaction validation functionality.

This package provides comprehensive transaction validation for BSV Blockchain nodes,
including BDK transaction validation, UTXO management, and policy enforcement.
*/
package validator

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-batcher/v2"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/batchermetrics"
	"github.com/bsv-blockchain/teranode/util/health"
	"github.com/bsv-blockchain/teranode/util/kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/rejectedtx"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/cespare/xxhash/v2"
	"github.com/ordishs/gocore"
	"google.golang.org/protobuf/proto"
)

// Constants defining key validation parameters and limits for Bitcoin consensus rules.
// These constants establish the fundamental constraints that govern transaction and block validation,
// ensuring compliance with Bitcoin protocol specifications and network consensus requirements.
const (
	// MaxSatoshis defines the maximum number of satoshis that can exist in the Bitcoin SV ecosystem (21M BSV).
	// This represents the absolute monetary supply limit, with each BSV consisting of 100,000,000 satoshis.
	// Any transaction that would create more satoshis than this limit violates consensus rules and must be
	// rejected to maintain the integrity of the monetary system and prevent inflation attacks.
	MaxSatoshis = 21_000_000_00_000_000

	// maxAggregatedSpendErrs caps how many per-spend errors are wrapped into the
	// aggregate attached to a failed-validation error. The failure count scales
	// with the tx's input count; an uncapped chain makes error construction and
	// every errors.Is on it quadratic. See errors.JoinCapped.
	maxAggregatedSpendErrs = 10

	// kafkaShedRetryBackoff is the pause between in-place block-assembly handoff
	// retries on the Kafka ingest path when the queue is full. Short so the
	// transaction reaches a mining template promptly once the queue drains,
	// while the loop selects on the request context so shutdown aborts it.
	kafkaShedRetryBackoff = 5 * time.Millisecond

	// inBlockShedWarnInterval is the shortest gap between warnings that a block transaction was
	// left outside the template. The state lasts for as long as the queue is full, so one warning
	// per transaction would flood the log during the very episode it reports.
	inBlockShedWarnInterval = 10 * time.Second

	// defaultBlockAssemblyShedRetryTimeout bounds the in-place handoff retry when
	// Validator.BlockAssemblyShedRetryTimeout is unset. It mirrors the setting's
	// documented default so a Settings struct built directly in a test still gets
	// a bounded retry rather than none at all.
	defaultBlockAssemblyShedRetryTimeout = 2 * time.Second

	// shedUnwindVerifyAttempts and shedUnwindVerifyBackoff bound ONE verify pass, and
	// the unwind runs two of them on the created-record shape — one confirming Delete
	// actually deleted, one immediately before the unspend confirming the record has
	// not come back (see unwindShed). So the worst case across an unwind is twice
	// these numbers, which is what the sizing rule in the longdescs is keyed on.
	//
	// Within a pass, a single read conflates "the record survived" with "the read
	// failed", and only the first justifies aborting; retrying converts most transient
	// store errors into a definitive answer before the unwind gives up. Small on
	// purpose: this runs on a path that only executes when the node is already
	// shedding.
	shedUnwindVerifyAttempts = 3
	shedUnwindVerifyBackoff  = 5 * time.Millisecond

	// defaultHandoffRoundTripSlack is the allowance added to block assembly's own
	// bounded queue wait when sizing the per-attempt hand-off deadline. It covers the
	// gRPC round trip, the batcher dispatch and the server's queue-full poll
	// granularity.
	//
	// Deliberately small, because it is subtracted from the ingest retry window (see
	// Validator.handoffFloor). Operators size it with validator_handoffRoundTripSlack;
	// this is the fallback for a Settings struct that never went through the loader.
	defaultHandoffRoundTripSlack = 500 * time.Millisecond

	// defaultShedUnwindTimeout is the fallback for validator_shedUnwindTimeout, which
	// bounds the whole unwind. The context reaching the unwind is detached from the
	// caller by design, so this is what stops a wedged store from parking an ingest
	// goroutine on a best-effort cleanup path. It sits OUTSIDE the hand-off budget —
	// the unwind only starts once the hand-off has given up — so an ingest goroutine's
	// total retention is BlockAssemblyShedRetryTimeout + ShedUnwindTimeout.
	//
	// It is ONE budget for the whole sequence, not a per-phase one, and the sequence has
	// more in it than the name suggests: the complete delete (a master read, the master
	// delete, then on a paginated transaction the batched pagination-child passes and
	// the blob deletes), then TWO verify passes of up to shedUnwindVerifyAttempts reads
	// each with shedUnwindVerifyBackoff between them, then the Unspend — all sharing
	// this one deadline. Under a slow store each pass therefore gets fewer attempts than
	// shedUnwindVerifyAttempts before the context short-circuits it, and the second pass
	// can be cut short entirely by a budget the cascade and the first pass already
	// spent, leaving the unwind failing closed having effectively tried once — which is
	// why the setting's longdesc carries a sizing rule keyed on the store's P99 rather
	// than just a default.
	//
	// The master read is the one step this deadline cannot cut short: the Aerospike Go
	// client does not observe the context on it, so it is bounded by
	// aerospike_readPolicy instead. It counts toward the P99 the sizing rule asks for,
	// but not toward what this bound can interrupt.
	//
	// 2s covers that whole sequence — including both verify passes — against a store
	// whose healthy latency is sub-millisecond.
	defaultShedUnwindTimeout = 2 * time.Second

	// defaultTwoPhaseCommitTimeout is the fallback for validator_twoPhaseCommitTimeout,
	// which bounds the 2PC unlock. The context reaching it is detached from the caller
	// by design, so this is what stops a wedged store from parking an ingest goroutine
	// on post-acceptance bookkeeping. It does NOT widen the retention figure the
	// validator_blockAssemblyShedRetryTimeout longdesc quotes: the shed unwind and the
	// 2PC unlock are mutually exclusive (a shed returns at Validate's send-failure arm
	// and never reaches the commit), so the worst case is
	// max(ShedUnwindTimeout, TwoPhaseCommitTimeout), not their sum.
	//
	// It applies to EVERY caller whose record was created Locked, not only the shed
	// path, which is why it is operator-tunable rather than compiled in.
	defaultTwoPhaseCommitTimeout = 2 * time.Second

	// txLockedBaseBackoff and txLockedMaxSafeRetries shape the TX_LOCKED/TX_CREATING
	// retry a child performs while its parent is still committing. They are
	// package-level because childLockBudget derives the child's total budget from
	// them and the retry loop consumes them, and a startup check computed from a
	// second copy of these numbers would silently stop matching the loop.
	txLockedBaseBackoff = 10 * time.Millisecond

	// Caps the backoff (2^10 * 10ms is already ~10s for one sleep).
	txLockedMaxSafeRetries = 10
)

// DefaultTwoPhaseCommitTimeout is the fallback behind validator_twoPhaseCommitTimeout, the
// budget that bounds a two-phase-commit unlock. Exported so a caller that performs the unlock
// on the validator's behalf uses the SAME budget rather than a copy that can drift: subtree
// validation retries the unlock for transactions the validator accepted but could not unlock
// (see services/subtreevalidation unlockAcceptedTransactions) and has no setting of its own
// for it. Read validator_twoPhaseCommitTimeout in preference to this when you have settings.
const DefaultTwoPhaseCommitTimeout = defaultTwoPhaseCommitTimeout

// childLockBudget returns how long a child spending a still-committing parent keeps
// retrying before it is lost: the sum of the loop's exponential backoffs, which for
// maxRetries retries of txLockedBaseBackoff doubling each time is
// baseBackoff * (2^maxRetries - 1). It applies the same clamps as the loop so the
// two cannot drift.
func childLockBudget(maxRetries int) time.Duration {
	if maxRetries < 0 {
		maxRetries = 0
	}

	if maxRetries > txLockedMaxSafeRetries {
		maxRetries = txLockedMaxSafeRetries
	}

	return txLockedBaseBackoff * time.Duration((int64(1)<<maxRetries)-1)
}

const (

	// coinbaseTxID represents the special transaction ID used for coinbase transactions.
	// Coinbase transactions are the first transaction in each block and create new bitcoins as mining rewards.
	// This constant is used to identify and handle coinbase transactions differently from regular transactions
	// during validation, as they have special rules and don't spend existing UTXOs.
	coinbaseTxID = "0000000000000000000000000000000000000000000000000000000000000000"

	// DustLimit defines the minimum output value in satoshis (1 satoshi)
	// Outputs with less than this value are considered dust unless they are
	// not spendable (OP_FALSE OP_RETURN).  This applies to outputs after the
	// Genesis upgrade.
	DustLimit = uint64(1)

	// unconfirmedParentHeight is the teranode-internal sentinel written into
	// utxoHeights when a parent transaction is not present in the UTXO store
	// with recorded block heights (i.e. the parent UTXO is not yet confirmed).
	//
	// Chosen as 0xFFFFFFFF — an impossible block height (no real chain reaches
	// 4.29 billion blocks) — so it cannot collide with any value produced by
	// the only other height-population branch (a UTXO-store hit, which uses the
	// real stored height). The collision matters because in mainline block
	// validation `blockState.Height + 1` equals the candidate height, making
	// height-based identification of unconfirmed slots ambiguous.
	//
	// It is **distinct** from BDK / svnode's MEMPOOL_HEIGHT = 0x7FFFFFFF on
	// purpose: that constant is a BDK-adapter concept and lives only inside
	// ScriptVerifierGoBDK.ValidateTransaction, which translates this sentinel
	// outward (→ MEMPOOL_HEIGHT in consensus mode so BDK rejects with
	// bad-txns-unconfirmed-input-in-block; → the candidate block height in
	// policy mode, matching svnode's GetInputScriptBlockHeight conversion at
	// bitcoin-sv/src/validation.cpp:2668).
	unconfirmedParentHeight uint32 = 0xFFFFFFFF
)

// Txmeta Kafka wire-format constants live in stores/txmetacache (see wire.go
// in that package). They are imported here as the single source of truth
// shared between the producer (this package) and all consumers
// (services/subtreevalidation, services/legacy/netsync, ...).

// txmetaBatchItem represents an item to be batched for TxMeta Kafka messages.
type txmetaBatchItem struct {
	hash      *chainhash.Hash
	metaBytes []byte
	isDelete  bool
	// action is the wire action of an entry that is not a delete: txmetacache.WireActionADD for
	// MetaBytes, WireActionADDLane for the lane metadata encoding (meta.LaneMetaBytesInto), or
	// WireActionADDOwn for MetaBytes with the own lane position (meta.CacheBytesInto).
	action byte
}

// wireAction is the action byte the txmeta wire carries for the item.
func (it *txmetaBatchItem) wireAction() byte {
	switch {
	case it.isDelete:
		return txmetacache.WireActionDELETE
	default:
		return it.action
	}
}

// Validator implements comprehensive BSV Blockchain transaction validation and manages the complete lifecycle
// of transactions from initial validation through block assembly integration. This struct serves as the
// primary validation engine, coordinating between multiple components to ensure transaction validity
// according to Bitcoin consensus rules and policy constraints.
//
// The Validator orchestrates the validation process by:
// - Performing structural and semantic transaction validation
// - Executing Bitcoin scripts and verifying signatures
// - Managing UTXO state transitions and double-spend prevention
// - Coordinating with block assembly for transaction inclusion
// - Handling both individual and batch validation scenarios

type Validator struct {
	// logger provides structured logging capabilities for the validator, enabling comprehensive
	// monitoring and debugging of validation operations. All validation activities, errors, and
	// performance metrics are logged through this component for operational visibility and troubleshooting.
	logger ulogger.Logger

	// settings contains the complete configuration for the validator, including consensus parameters,
	// policy rules, network settings, and operational thresholds. These settings control the behavior
	// of all validation operations and determine how strictly various rules are enforced.
	settings *settings.Settings

	// laneJudges holds, for the lane index snapshot laneJudgesSnap, one lane judge per candidate
	// parent (laneJudge), so the validations of one candidate block load its chain's view once.
	laneJudgesMu   sync.Mutex
	laneJudgesSnap *lane.IndexSnapshot
	laneJudges     map[chainhash.Hash]*lanereader.ParentJudge

	// txValidator performs the core transaction-specific validation checks including structure validation,
	// input/output verification, script execution, and consensus rule enforcement. This component
	// implements the detailed validation logic that determines transaction validity.
	txValidator TxValidatorI

	// utxoStore manages the UTXO set and transaction metadata, providing access to unspent transaction
	// outputs for input validation and double-spend prevention. This store maintains the current state
	// of all UTXOs and enables efficient lookup and verification of transaction inputs.
	utxoStore utxo.Store

	// blockAssembler handles block template creation and transaction ordering for mining operations.
	// This component coordinates with the validator to include validated transactions in block templates
	// and manages the prioritization and selection of transactions for block inclusion.
	blockAssembler blockassembly.Store

	// blockchainClient provides access to the blockchain service for block-related operations,
	// including block height retrieval, chain state verification, and FSM synchronization.
	// This client is used to ensure the validator service remains synchronized with the blockchain.
	blockchainClient blockchain.ClientI

	// stats tracks validator performance metrics
	stats *gocore.Stat

	// txmetaKafkaProducerClient publishes transaction metadata events
	txmetaKafkaProducerClient kafka.KafkaAsyncProducerI

	// rejectedTxKafkaProducerClient publishes rejected transaction events
	rejectedTxKafkaProducerClient kafka.KafkaAsyncProducerI

	// policyRejectedTxKafkaProducerClient publishes consensus-valid transactions that were
	// rejected by local policy (ErrTxPolicy). A policy script failure whose consensus
	// re-run timed out, found no free slot or reached the policy stack memory cap is
	// published unconfirmed (see classifyPolicyScriptError), so consumers must validate
	// what they take from it, as subtree validation does. This is a separate topic from
	// rejectedTxKafkaProducerClient for two reasons:
	//   1. Different message schema: this topic carries the full raw tx bytes
	//      (KafkaTxPolicyRejectedTopicMessage.RawTx) so that consumers can reconstruct
	//      the transaction without an extra HTTP roundtrip. The rejected-tx topic only
	//      carries {TxHash, Reason, PeerId} and is not suitable for raw-byte delivery.
	//   2. Different consumers: subtree validation pods consume this topic to populate a
	//      local cache of policy-rejected txs; the rejected-tx topic is consumed by P2P
	//      gossip components that only need the hash and rejection reason.
	// Merging the two topics would require either sending raw bytes for every rejection
	// (wasted bandwidth) or adding a type tag that consumers must filter (added complexity).
	policyRejectedTxKafkaProducerClient kafka.KafkaAsyncProducerI

	// txmetaKafkaBatcher batches TxMeta Kafka messages for efficient publishing
	txmetaKafkaBatcher *batcher.Batcher[txmetaBatchItem]

	// mtpStore is a dense in-memory array of Median Time Past values indexed by block height.
	// mtpStore[h] = MTP for block h. Loaded from height 0 through blockHeight before the
	// transactions of a block in the BIP68 range (CSVHeight <= height < GenesisActivationHeight)
	// are validated, then extended on demand as new heights arrive; never loaded outside it.
	//
	// An entry is the median below one block, so it changes only when a reorg replaces that
	// block; mtpIDs records which block, and loads repair entries a reorg replaced.
	// Memory cost: ~8 MB per million blocks (a uint32 here and one in mtpIDs per block),
	// negligible for any foreseeable chain length.
	//
	// mtpMu guards concurrent access to mtpStore and mtpLoadWindows.
	//   - EnsureMTPLoaded serializes fetches with mtpLoadMu, leaving readers free
	//     during RPCs. It takes mtpMu only to inspect or publish the store.
	//   - validateTransaction acquires the read lock around its MTP lookups. This protects
	//     against the cross-block case where block N's per-tx goroutines are still reading
	//     while block N+1's EnsureMTPLoaded is appending or patching overlap entries (the
	//     append re-allocates the backing array; the in-place patch mutates indices that
	//     readers may be addressing).
	// Same-block contention is negligible: EnsureMTPLoaded runs once per block before per-tx
	// goroutines start, and per-tx readers only contend with each other on the read lock,
	// unless the store does not hold the candidate's base (as after a reorg); then the first
	// transaction to see it reloads the store under mtpLoadMu and the others wait for it.
	mtpLoadMu sync.Mutex
	mtpMu     sync.RWMutex
	mtpStore  []uint32
	// mtpIDs[h] is the ID of the block at height h-1, the block whose ancestry mtpStore[h] is
	// the median of; 0 for h = 0 and for an entry above the tip, and also genesis's own ID in the
	// SQL store, so entry 1 is 0 too. It lets a candidate check that the store holds its own
	// chain (Options.CandidateBaseID) and lets a load tell where a reorg left the stored chain.
	// Same length as mtpStore; guarded by mtpMu.
	mtpIDs []uint32
	// mtpUnheld remembers a base a reload just failed to bring into the store, and when, so
	// the other transactions of the same block fail at once instead of each reloading again.
	// Guarded by mtpLoadMu.
	mtpUnheld   mtpBase
	mtpUnheldAt time.Time
	// mtpLoadWindows tracks the height ranges ([from, to)) that in-flight
	// EnsureMTPLoaded calls are about to patch for reorg repair. Guarded by mtpMu.
	// EnsureMTPLoaded's fast path (see comment there) must fall through to
	// mtpLoadMu when the requested height falls inside a published window, even
	// though the store already covers it, since the in-flight loader may be about
	// to overwrite that entry. mtpLoadMu today serializes loaders one at a time,
	// so at most one window is ever published, but this is kept as a collection
	// so correctness does not depend on that serialization staying single-loader.
	mtpLoadWindows []mtpLoadWindow

	// inBlockShedWarnedAt is the unix nanosecond instant of the last warning about a block
	// transaction left outside the template, and inBlockShedSuppressed counts those since. They
	// keep a sustained shed to one warning per inBlockShedWarnInterval.
	inBlockShedWarnedAt   atomic.Int64
	inBlockShedSuppressed atomic.Int64

	// heldShedWarnedAt and heldShedSuppressed do the same for ingest transactions dropped because
	// block assembly holds its in-memory limit. That state lasts until a block connects and every
	// transaction reaches it, so a warning per transaction would flood the log at ingest rate.
	heldShedWarnedAt   atomic.Int64
	heldShedSuppressed atomic.Int64

	// heldGate is the validator's view of block assembly's in-memory transaction limit, or nil
	// when there is no block-assembly client that reports queue stats.
	heldGate *heldLimitGate

	// txLocks serialises the create, hand-off and unwind of one transaction id between a mempool
	// submission that can be shed and a block's InBlock validation of the same transaction.
	txLocks txidLocks

	// shedRecovery tracks the transactions an in-block shed kept Locked outside the template, and
	// inBlockShedRecoveryDelay overrides inBlockShedRecoveryDelay for tests; zero means the default.
	shedRecovery             shedRecovery
	inBlockShedRecoveryDelay time.Duration

	// stuckFlagJudge, when set, replaces the judge refusedSpendCheck builds for the lane migration
	// step, so a test can judge at rows and lanes without a lane index.
	stuckFlagJudge utxo.StuckFlagJudge
	// stuckFlagChecks limits each refused parent to one stuck-flag check a window; nil checks every time.
	stuckFlagChecks *utxo.RecentStuckFlagChecks
}

// mtpLoadWindow is a half-open height range [From, To) that an in-flight
// EnsureMTPLoaded call may rewrite while repairing reorg-invalidated MTP
// entries. See mtpLoadWindows.
type mtpLoadWindow struct {
	From uint32
	To   uint32
}

// New creates a new Validator instance with the provided configuration.
// It initializes the validator with the given logger, UTXO store, and Kafka producers.
// Returns an error if initialization fails.
func New(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, store utxo.Store,
	txMetaKafkaProducerClient kafka.KafkaAsyncProducerI, rejectedTxKafkaProducerClient kafka.KafkaAsyncProducerI,
	policyRejectedTxKafkaProducerClient kafka.KafkaAsyncProducerI,
	blockAssemblyClient blockassembly.ClientI, blockchainClient blockchain.ClientI) (Interface, error) {
	initPrometheusMetrics()

	var ba blockassembly.Store

	if !tSettings.BlockAssembly.Disabled {
		ba = blockAssemblyClient
	}

	v := &Validator{
		logger:                              logger,
		settings:                            tSettings,
		txValidator:                         NewTxValidator(logger, tSettings),
		utxoStore:                           store,
		blockAssembler:                      ba,
		stats:                               gocore.NewStat("validator"),
		stuckFlagChecks:                     utxo.NewRecentStuckFlagChecks(refusedSpendCheckWindow),
		txmetaKafkaProducerClient:           txMetaKafkaProducerClient,
		rejectedTxKafkaProducerClient:       rejectedTxKafkaProducerClient,
		policyRejectedTxKafkaProducerClient: policyRejectedTxKafkaProducerClient,
		blockchainClient:                    blockchainClient,
	}

	if reader, ok := ba.(queueStatsReader); ok {
		v.heldGate = newHeldLimitGate(ctx, tSettings.Validator.KafkaBackpressure, reader)
	}

	// The ingest hand-off subtracts the per-attempt floor from the retry window, so a
	// window that cannot accommodate even one attempt leaves no room to retry at all.
	// That is a legal configuration and it stays honoured — a shed must always be
	// given the remote's full queue wait or it comes back misclassified — but the
	// effective bound is then the floor rather than the configured window, which an
	// operator should not have to derive from the source.
	if floor := v.handoffFloor(); floor >= v.shedRetryTimeout() {
		logger.Warnf("[Validator] validator_blockAssemblyShedRetryTimeout=%s is not greater than the block-assembly handoff floor %s (blockassembly_queueFullWaitTimeout=%s plus validator_handoffRoundTripSlack=%s), so a queue-full handoff makes one bounded attempt with no retries and the effective ingest stall bound is %s, not the configured window; to restore retries either raise validator_blockAssemblyShedRetryTimeout above the floor or lower validator_handoffRoundTripSlack", v.shedRetryTimeout(), floor, tSettings.BlockAssembly.QueueFullWaitTimeout, v.handoffRoundTripSlack(), floor)
	}

	// The batched block-assembly client honours the caller's context, so the
	// per-hand-off handoffFloor deadline now also bounds the batcher's effective
	// first-item flush wait. At the shipped default that wait is a few milliseconds,
	// comfortably inside the floor, but an operator who sets it large makes every
	// hand-off exceed the floor and land in the ambiguous-hand-off-failure branch,
	// which deliberately does not unwind — leaving the transaction UNMINED AND
	// LOCKED.
	//
	// Both exits from that state are recoveries, so what the trap costs is the
	// window rather than permanent strandedness: the batcher may still dispatch the
	// item and the transaction be mined, at which point setMined clears the locked
	// bin, or it is not, at which point the next block-assembly start's unmined
	// reload clears it. For the duration of that window, though, descendants
	// spending its outputs are answered TX_LOCKED, burn
	// validator_txlocked_maxRetries and are lost, with no mempool holding them —
	// which is what the warning is for.
	//
	// The effective wait depends on the active batcher mode (see
	// effectiveBatcherFlushWait), so the guard compares against that rather than a
	// single key.
	if flush, key, bounded := v.effectiveBatcherFlushWait(); bounded && flush >= v.handoffFloor() {
		logger.Warnf("[Validator] %s=%s is the block-assembly batcher's effective first-item flush wait, which is not less than the block-assembly handoff floor %s, so in batch mode every hand-off can exceed its deadline and land in the ambiguous-hand-off-failure branch that leaves the transaction locked; lower %s below %s", key, flush, v.handoffFloor(), key, v.handoffFloor())
	}

	// A shed's in-place retry holds the parent Locked for the whole window while a
	// child spending it gets only the TX_LOCKED budget, and nothing in the settings
	// relates the two. At the shipped defaults the window outruns the budget by ~20x,
	// so children of a shed parent exhaust their retries many times over and are lost
	// with no mempool to hold them. Gated on a positive cap because only then can a
	// shed happen at all. A startup check, no behaviour change.
	if tSettings.BlockAssembly.MaxQueueItems > 0 || tSettings.BlockAssembly.MaxTransactionsInMemory > 0 {
		window := v.shedRetryTimeout() - v.handoffFloor()
		budget := childLockBudget(tSettings.Validator.TxLockedMaxRetries)

		if window > budget {
			logger.Warnf("[Validator] the block-assembly handoff retry window %s (validator_blockAssemblyShedRetryTimeout minus the handoff floor) exceeds the child TX_LOCKED budget %s (validator_txlocked_maxRetries=%d), so children spending a shed parent exhaust their retries while it is still locked and are lost silently; watch teranode_validator_parent_commit_exhausted, then lower validator_blockAssemblyShedRetryTimeout or raise validator_txlocked_maxRetries", window, budget, tSettings.Validator.TxLockedMaxRetries)
		}
	}

	// The guard above models the batcher's first-item flush wait; it cannot model the
	// wait for a dispatch slot, because that is (producers queued ahead / limit) x
	// per-send latency and neither factor is a configured value. Any number computed
	// here would be fabricated, so this is a disclosure rather than a guard. It fires
	// on any positive limit because one derivable fact makes the statement exact: each
	// hand-off is itself deadlined at handoffFloor(), so a single in-flight send can
	// consume the whole floor and a producer waiting behind it for a slot has none
	// left. Info, not Warn: the setting's own recommendation is a positive value, and a
	// warning on every correctly configured node trains operators to ignore it.
	if _, _, bounded := v.effectiveBatcherFlushWait(); bounded && tSettings.BlockAssembly.SendBatchMaxConcurrent > 0 {
		logger.Infof("[Validator] blockassembly_sendBatchMaxConcurrent=%d blocks for a dispatch slot, a wait additive to the first-item flush wait that the block-assembly handoff floor %s does not model and cannot; a saturated batcher can therefore strand a transaction locked - watch teranode_validator_handoff_deadline_total, then align blockassembly_queueFullWaitTimeout across both settings contexts or raise validator_handoffRoundTripSlack", tSettings.BlockAssembly.SendBatchMaxConcurrent, v.handoffFloor())
	}

	txmetaKafkaURL := v.settings.Kafka.TxMetaConfig
	if txmetaKafkaURL == nil {
		return nil, errors.NewConfigurationError("missing Kafka URL for txmeta")
	}

	if v.txmetaKafkaProducerClient != nil { // tests may not set this
		v.txmetaKafkaProducerClient.Start(ctx, make(chan *kafka.Message, 10_000))
	}

	if v.rejectedTxKafkaProducerClient != nil { // tests may not set this
		v.rejectedTxKafkaProducerClient.Start(ctx, make(chan *kafka.Message, 10_000))
	}

	if v.policyRejectedTxKafkaProducerClient != nil {
		v.policyRejectedTxKafkaProducerClient.Start(ctx, make(chan *kafka.Message, 10_000))
	}

	// Initialize TxMeta Kafka batcher if batch size is configured
	txmetaKafkaBatchSize := tSettings.Validator.TxMetaKafkaBatchSize
	txmetaKafkaBatchTimeout := tSettings.Validator.TxMetaKafkaBatchTimeoutMs
	if txmetaKafkaBatchSize > 0 && v.txmetaKafkaProducerClient != nil {
		duration := time.Duration(txmetaKafkaBatchTimeout) * time.Millisecond
		sendBatch := func(batch []*txmetaBatchItem) {
			v.sendTxMetaBatch(batch)
		}
		b := batcher.NewWithPool(txmetaKafkaBatchSize, duration, sendBatch, true,
			batcher.WithName("validator_txmeta_kafka"),
			batcher.WithLogger(logger),
			batcher.WithMetrics(batchermetrics.Provider()),
			batcher.WithTracer(tracing.Tracer("validator").OTelTracer()),
		)
		if ms := tSettings.Validator.TxMetaKafkaBatchTickerIntervalMillis; ms > 0 {
			b.SetTickInterval(time.Duration(ms) * time.Millisecond)
		}
		v.txmetaKafkaBatcher = b
		logger.Infof("TxMeta Kafka batching enabled: batchSize=%d, timeout=%dms", txmetaKafkaBatchSize, txmetaKafkaBatchTimeout)
	}

	// A validator creates records, so it takes its lane lease now rather than on its first create:
	// readiness waits for the lease, and a validator that is not ready gets no traffic, so a lazy
	// start would never happen. The lease opens in the background; a failure here is only logged,
	// because readiness reports it.
	if store != nil {
		if holder, ok := utxo.As[utxo.LanePositionHolder](store); ok {
			if err := holder.StartLanePositions(ctx); err != nil {
				logger.Warnf("[Validator] could not start the lane lease: %v", err)
			}
		}
	}

	// v2 txmeta routing partitions records by a configured count; the topic has
	// its own partition count from a different setting (kafka_txmetaConfig),
	// and the async producer contract is "MUST set Partition" with no fallback.
	// Reconcile the two once, loudly, at start-up instead of shipping records
	// to non-existent partitions forever.
	if tSettings.Validator.TxMetaWireFormat == "v2" {
		v.checkTxMetaPartitionAgreement(ctx)
	}

	return v, nil
}

// txmetaTopicMetadataTimeout bounds the start-up topic metadata request so an
// unreachable broker cannot stall validator construction.
var txmetaTopicMetadataTimeout = 10 * time.Second

// checkTxMetaPartitionAgreement reconciles validator_txmeta_numPartitions
// against everything it must match for v2 txmeta routing to be sound:
// the cache bucket count (the routing divides BucketsCount into partition
// ranges, so an exact multiple is a correctness constraint, not a style
// preference) and the topic's partition count. The topic count is taken from
// the producer via metadata where the producer can answer (real clients can;
// test doubles need not), and falls back to the partitions parameter of the
// kafka_txmetaConfig URL - the number that topic is created with. Disagreement
// is reported as an error, not a warning, and does not stop the service:
// routing named partitions 8-31 on an 8-partition topic in the default
// settings context (numPartitions 32, KAFKA_PARTITIONS_HIGH 8), a mismatch
// that must be impossible to miss because the failure it causes - records to
// unknown partitions from a producer with no fallback - is a data-loss path.
func (v *Validator) checkTxMetaPartitionAgreement(ctx context.Context) {
	numPartitions := v.settings.Validator.TxMetaNumPartitions
	if numPartitions <= 0 {
		numPartitions = 1
	}

	if txmetacache.BucketsCount%numPartitions != 0 {
		v.logger.Errorf("[Validator] validator_txmeta_numPartitions=%d does not divide the txmeta cache BucketsCount=%d; v2 routing ranges would overlap - choose a divisor",
			numPartitions, txmetacache.BucketsCount)
	}

	// Preferred source: ask the broker what the topic actually has.
	if counter, ok := v.txmetaKafkaProducerClient.(kafka.TopicPartitionCounter); ok && counter != nil {
		metaCtx, cancel := context.WithTimeout(ctx, txmetaTopicMetadataTimeout)
		count, err := counter.TopicPartitionCount(metaCtx)
		cancel()

		if err != nil {
			v.logger.Warnf("[Validator] cannot verify txmeta topic partition count against validator_txmeta_numPartitions=%d: %v", numPartitions, err)
			return
		}
		if int(count) != numPartitions {
			v.logger.Errorf("[Validator] validator_txmeta_numPartitions=%d but the txmeta topic has %d partitions: v2 routing will name partitions the topic does not have and the async producer has no fallback - align validator_txmeta_numPartitions with the topic (kafka_txmetaConfig partitions)",
				numPartitions, count)
		}
		return
	}

	// Fallback source: the partitions parameter the topic is created from.
	if v.settings.Kafka.TxMetaConfig != nil {
		if p := v.settings.Kafka.TxMetaConfig.Query().Get("partitions"); p != "" {
			topicPartitions, err := strconv.Atoi(p)
			if err != nil {
				v.logger.Warnf("[Validator] kafka_txmetaConfig partitions=%q is not a number; cannot verify against validator_txmeta_numPartitions=%d", p, numPartitions)
				return
			}
			if topicPartitions != numPartitions {
				v.logger.Errorf("[Validator] validator_txmeta_numPartitions=%d but kafka_txmetaConfig creates the topic with partitions=%d: v2 routing will name partitions the topic does not have and the async producer has no fallback",
					numPartitions, topicPartitions)
			}
			return
		}
	}

	v.logger.Infof("[Validator] txmeta v2 partition agreement not verifiable here (no broker metadata, no partitions parameter in kafka_txmetaConfig); validator_txmeta_numPartitions=%d stands unverified", numPartitions)
}

// Close releases the resources the Validator owns: the tx-meta batcher and the
// three async Kafka producers (txmeta / rejectedTx / policyRejectedTx). It
// mirrors validator.Server.Stop()'s ordering — drain the tx-meta batcher FIRST
// so queued tx-meta flushes INTO the producer, THEN stop the producers so their
// final flush runs during shutdown.
//
// This is the teardown for the local-validator path (UseLocalValidator=true),
// where the daemon owns the *Validator directly and closes it during shutdown;
// the Server-wrapped path drives the same drain+stop from Server.Stop().
//
// Idempotent and nil-guarded: the batcher Close (go-batcher v2.0.4) and each
// producer Stop are safe to call more than once, so a repeated Close — or an
// overlap with Server.Stop() — does no harm. The drain is bounded by
// DefaultBatcherDrainTimeout so a wedged flush cannot stall shutdown. Close()
// takes no ctx, so each producer Stop() is raced against an internal timeout of
// the same bound: a wedged broker flush can't block shutdown, and the outstanding
// Stop() finishes the flush later if it can.
func (v *Validator) Close() error {
	v.heldGate.stop()

	if v.txmetaKafkaBatcher != nil {
		util.DrainBatcher(v.logger, "validator_txmeta_batcher", util.DefaultBatcherDrainTimeout, v.txmetaKafkaBatcher.Close)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), util.DefaultBatcherDrainTimeout)
	defer cancel()

	kafka.StopProducerCtx(stopCtx, v.logger, "validator txmeta", v.txmetaKafkaProducerClient)
	kafka.StopProducerCtx(stopCtx, v.logger, "validator rejectedTx", v.rejectedTxKafkaProducerClient)
	kafka.StopProducerCtx(stopCtx, v.logger, "validator policy-rejected tx", v.policyRejectedTxKafkaProducerClient)

	return nil
}

// Health performs health checks on the validator and its dependencies.
// When checkLiveness is true, only checks service liveness.
// When false, performs full readiness check including dependencies.
// Returns HTTP status code, status message, and error if any.
func (v *Validator) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	if checkLiveness {
		// Add liveness checks here. Don't include dependency checks.
		// If the service is stuck return http.StatusServiceUnavailable
		// to indicate a restart is needed
		return http.StatusOK, "OK", nil
	}

	// Add readiness checks here. Include dependency checks.
	// If any dependency is not ready, return http.StatusServiceUnavailable
	// If all dependencies are ready, return http.StatusOK
	// A failed dependency check does not imply the service needs restarting
	start, stat, _ := tracing.NewStatFromContext(ctx, "Health", v.stats)
	defer stat.AddTime(start)

	checkBlockHeight := func(ctx context.Context, checkLiveness bool) (int, string, error) {
		var (
			sb  strings.Builder
			err error
		)

		blockHeight := v.GetBlockHeight()

		switch {
		case blockHeight == 0:
			err := errors.NewProcessingError("error getting blockHeight from validator: 0")
			_, _ = sb.WriteString(fmt.Sprintf("BlockHeight: BAD: %v,", err))
		case blockHeight <= 0:
			err = errors.NewProcessingError("blockHeight <= 0")
			_, _ = sb.WriteString(fmt.Sprintf("BlockHeight: BAD: %d,", blockHeight))
		default:
			_, _ = sb.WriteString(fmt.Sprintf("BlockHeight: GOOD: %d,", blockHeight))
		}

		if err != nil {
			return http.StatusFailedDependency, sb.String(), err
		}

		return http.StatusOK, sb.String(), nil
	}

	var brokersURL []string
	if v.rejectedTxKafkaProducerClient != nil { // tests may not set this
		brokersURL = v.rejectedTxKafkaProducerClient.BrokersURL()
	}

	checks := make([]health.Check, 0, 3)
	checks = append(checks, health.Check{Name: "Kafka", Check: kafka.HealthChecker(ctx, brokersURL)})
	checks = append(checks, health.Check{Name: "BlockHeight", Check: checkBlockHeight})

	if v.utxoStore != nil {
		checks = append(checks, health.Check{Name: "UTXOStore", Check: v.utxoStore.Health})

		// With lane positions on, a create fails without a lane lease, so the validator is not ready
		// until it holds one. A grant used up for a moment does not count against it.
		if holder, ok := utxo.As[utxo.LanePositionHolder](v.utxoStore); ok {
			checks = append(checks, health.Check{Name: "LaneLease", Check: laneLeaseCheck(holder)})
		}
	}

	return health.CheckAll(ctx, checkLiveness, checks)
}

// laneLeaseCheck reports the lane lease as a readiness check.
func laneLeaseCheck(holder utxo.LanePositionHolder) func(context.Context, bool) (int, string, error) {
	return func(context.Context, bool) (int, string, error) {
		if err := holder.LanePositionsReady(); err != nil {
			return http.StatusServiceUnavailable, "LaneLease: BAD: " + err.Error(), err
		}

		return http.StatusOK, "LaneLease: GOOD", nil
	}
}

// GetBlockHeight returns the current block height from the UTXO store.
func (v *Validator) GetBlockHeight() uint32 {
	return v.utxoStore.GetBlockHeight()
}

// GetMedianBlockTime returns the median block time from the UTXO store.
func (v *Validator) GetMedianBlockTime() uint32 {
	return v.utxoStore.GetMedianBlockTime()
}

// GetBlockState returns the block height and median block time from the UTXO
// store as one snapshot: the store keeps the pair behind a single atomic
// pointer, so a reader can never pair a new height with a stale median time
// mid-read (issue 1443). Whether both values also describe the same chain tip
// depends on the writer — the blockchain notification listener publishes them
// together with SetBlockState, which is the production path; the single-field
// setters update one field at a time and carry the other forward.
func (v *Validator) GetBlockState() utxo.BlockState {
	return v.utxoStore.GetBlockState()
}

// selectFinalityComparisonTime returns the time value to compare nLockTime
// against, plus a flag indicating that finality should be skipped entirely
// for this combination of context.
//
//	Policy mode (!SkipPolicyChecks): tip MTP in all eras. Matches bitcoin-sv's
//	TxnValidation calling StandardNonFinalVerifyFlags (src/policy/policy.h),
//	which unconditionally sets LOCKTIME_MEDIAN_TIME_PAST — no Genesis / CSV
//	gating, no GetAdjustedTime() fallback.
//
//	Consensus mode (SkipPolicyChecks=true):
//	- blockHeight < CSVHeight  → candidate block header time, supplied by the
//	  caller via Options.CandidateBlockTime. Matches bitcoin-sv
//	  ContextualCheckBlock at src/validation.cpp:6020-6022, which uses
//	  block.GetBlockTime() for pre-CSV blocks. When the caller does not
//	  supply a value (zero), this returns skipFinality=true rather than
//	  fabricating one — block-context callers that haven't migrated yet
//	  keep their previous skip-finality behaviour, no regression.
//	- blockHeight >= CSVHeight → candidate-parent MTP (equivalent to
//	  bitcoin-sv's pindexPrev->GetMedianTimePast() at src/validation.cpp:6001
//	  once BIP113 activates), supplied by the caller via
//	  Options.CandidateParentMedianTime. All block-validation callers MUST
//	  populate this field — there is no tip-MTP fallback. Missing values
//	  return a ProcessingError so a forgotten populate-callsite cannot
//	  silently degrade to blockState.MedianTime (which is updated
//	  asynchronously from blockchain notifications and would race with tip
//	  advance / reorg during validation). The hard-error stance replaces an
//	  earlier doc-only contract that proved fragile under review.
func selectFinalityComparisonTime(opts *Options, blockHeight uint32, csvHeight uint32, blockState utxo.BlockState) (comparisonTime uint32, skipFinality bool, err error) {
	switch {
	case !opts.SkipPolicyChecks:
		if blockState.MedianTime == 0 {
			return 0, false, errors.NewProcessingError("utxo store not ready, block height: %d, median block time: %d", blockHeight, blockState.MedianTime)
		}

		return blockState.MedianTime, false, nil
	case blockHeight < csvHeight:
		if opts.CandidateBlockTime == 0 {
			return 0, true, nil
		}

		return opts.CandidateBlockTime, false, nil
	default:
		// blockHeight >= csvHeight: use the caller-supplied candidate-parent MTP.
		// No tip-MTP soft-fall — a missing value is a caller-side bug and we
		// surface it instead of silently picking blockState.MedianTime (which
		// races with asynchronous tip-advance / reorg updates).
		if opts.CandidateParentMedianTime == 0 {
			return 0, false, errors.NewProcessingError("post-CSV consensus path requires Options.CandidateParentMedianTime, got zero (block height: %d, csv height: %d)", blockHeight, csvHeight)
		}

		return opts.CandidateParentMedianTime, false, nil
	}
}

// Validate performs comprehensive validation of a transaction.
// It checks transaction finality, validates inputs and outputs, updates the UTXO set,
// and optionally adds the transaction to block assembly.
// Returns error if validation fails.
func (v *Validator) Validate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...Option) (txMeta *meta.Data, err error) {
	return v.ValidateWithOptions(ctx, tx, blockHeight, ProcessOptions(opts...))
}

// ValidateWithOptions performs comprehensive validation of a transaction with explicit options.
// This method is the core transaction validation entry point that implements the full Bitcoin
// validation ruleset. It delegates to validateInternal for the actual validation logic and
// handles rejected transaction reporting via Kafka when validation fails.
//
// The validation process includes:
// - Script signature verification
// - Double-spend detection
// - Transaction format validation
// - UTXO existence verification
// - Fee calculation and policy enforcement
// - Block assembly integration (if enabled)
//
// When validation fails with errors other than storage or service errors, the transaction
// is reported to the rejected transaction Kafka topic for monitoring and analysis.
//
// Parameters:
//   - ctx: Context for the validation operation, used for tracing and cancellation
//   - tx: Transaction to validate, must be properly initialized
//   - blockHeight: Current blockchain height to validate against
//   - validationOptions: Options controlling validation behavior and policy enforcement
//
// Returns:
//   - *meta.Data: Transaction metadata if validation succeeds, includes fee calculations
//   - error: Detailed validation error if validation fails, nil on success
func (v *Validator) ValidateWithOptions(ctx context.Context, tx *bt.Tx, blockHeight uint32, validationOptions *Options) (txMetaData *meta.Data, err error) {
	// Use context-aware logger for trace correlation
	ctxLogger := v.logger.WithTraceContext(ctx)
	ctxLogger.Debugf("[ValidateWithOptions] Validate tx %s", tx.TxID())

	// Configurable retry for TX_LOCKED and TX_CREATING errors with exponential backoff.
	// Both occur when a parent and child tx arrive nearly simultaneously and the
	// parent hasn't finished its own two-phase commit yet: TX_LOCKED is the normal
	// path, TX_CREATING is what a large, multi-record parent returns while it is
	// still being written. Either way the child is spending an output of a parent
	// that is still committing, and the condition clears on its own (or once the
	// parent is mined) rather than needing distinct handling. The retry budget is
	// shared and left as the existing validator_txlocked_maxRetries setting rather
	// than a new one, since both cases need the same short tolerance for the same
	// underlying race. Set maxRetries to 0 to disable the retries; the stuck-flag check
	// on the give-up branch below still runs before the error is returned.
	maxRetries := v.settings.Validator.TxLockedMaxRetries
	if maxRetries < 0 {
		ctxLogger.Errorf("[ValidateWithOptions] invalid TxLockedMaxRetries (%d); clamping to 0", maxRetries)
		maxRetries = 0
	}
	if maxRetries > txLockedMaxSafeRetries {
		ctxLogger.Warnf("[ValidateWithOptions] TxLockedMaxRetries (%d) exceeds safe limit; clamping to %d", maxRetries, txLockedMaxSafeRetries)
		maxRetries = txLockedMaxSafeRetries
	}

	// Loop runs maxRetries+1 times: 1 initial attempt + maxRetries retries.
	// e.g. maxRetries=3 → attempts 0,1,2,3 → 1 initial + 3 retries with 10/20/40ms backoff.
	// refusedSpends is what the last attempt's spend returned when the store refused it.
	var refusedSpends []*utxo.Spend

	for attempt := 0; attempt <= maxRetries; attempt++ {
		refusedSpends = nil
		txMetaData, err = v.validateInternalSpends(ctx, tx, blockHeight, validationOptions, &refusedSpends)

		// If no error, or the error is neither TX_LOCKED nor TX_CREATING, break immediately (don't retry)
		locked := errors.Is(err, errors.ErrTxLocked)
		creating := errors.Is(err, errors.ErrTxCreating)
		if err == nil || (!locked && !creating) {
			// The stores cap their error at ten failed inputs, so a refusal for a stuck flag can
			// sit behind other failures; its parent is found from the spends instead.
			if v.retryAfterStuckFlags(ctx, ctxLogger, validationOptions, refusedSpends) {
				txMetaData, err = v.validateInternal(ctx, tx, blockHeight, validationOptions)
			}

			break
		}

		condition := "TX_LOCKED"
		if creating {
			condition = "TX_CREATING"
		}

		// TX_LOCKED/TX_CREATING error on the last attempt — give up, unless the stuck-flag
		// check below clears the parent at lanes. This is the alertable signal that the budget
		// is too short for this node's load: BSV has no mempool, so on the client-facing paths
		// a transaction given up on is simply gone — the
		// propagation surfaces hand the submitter a 409 and keep nothing, and the Kafka
		// intake runs WithLogErrorAndMoveOn. The one path that survives it is legacy p2p
		// relay, which parks the tx in netsync's orphan pool and revalidates it once when
		// that entry is evicted.
		if attempt >= maxRetries {
			prometheusValidatorParentCommitExhausted.WithLabelValues(condition).Inc()
			ctxLogger.Warnf("[ValidateWithOptions] %s for tx %s after %d retries, giving up: %v", condition, tx.TxID(), attempt, err)

			// Only now, so the normal race with a parent still committing never pays for a check: a
			// flag left by a failed unlock or a killed create, on a parent mined on the main chain,
			// is checked here (lanes design, "Stuck locked and creating flags"). At lanes a clear
			// earns the spend one more try.
			if v.retryAfterStuckFlags(ctx, ctxLogger, validationOptions, refusedSpends) {
				txMetaData, err = v.validateInternal(ctx, tx, blockHeight, validationOptions)
			}

			break
		}

		// Exponential backoff: 10ms, 20ms, 40ms, ...
		// Counted rather than logged at Info: the give-up path above warns, but without the
		// succeeded-after-retrying side there is no denominator, and at Teranode's
		// transaction rates a log line per retry would be a flood.
		prometheusValidatorParentCommitRetries.WithLabelValues(condition).Inc()

		backoff := time.Duration(1<<uint(attempt)) * txLockedBaseBackoff
		ctxLogger.Debugf("[ValidateWithOptions] %s for tx %s, retrying in %v (retry %d/%d): %v", condition, tx.TxID(), backoff, attempt+1, maxRetries, err)

		select {
		case <-ctx.Done():
			return txMetaData, ctx.Err()
		case <-time.After(backoff):
		}
	}

	if err != nil {
		if v.rejectedTxKafkaProducerClient != nil { // tests may not set this
			// Deliberately does not cover ErrTxMissingParent. This message carries
			// an empty peer_id, and p2p's rejectedTxHandler re-broadcasts exactly
			// those to the whole network, so announcing a missing parent would
			// gossip "rejected" for a transaction that is valid and will succeed
			// once its parent lands - at a rate proportional to the out-of-order
			// delivery the 32-partition validatortxs topic produces by design.
			// The drop is counted instead, on the Kafka intake path in Server.go
			// (prometheusMissingParentTransactions). The real fix - an orphan pool
			// like services/legacy/netsync already has, so the child is retried
			// once its parent lands - remains deferred.
			if errors.Is(err, errors.ErrTxInvalid) {
				if v.blockchainClient != nil {
					var (
						state *blockchain.FSMStateType
						err1  error
					)

					if state, err1 = v.blockchainClient.GetFSMCurrentState(ctx); err1 != nil {
						ctxLogger.Errorf("[ValidateWithOptions] failed to publish rejected tx - error getting blockchain FSM state: %v", err1)

						return
					}

					if *state != blockchain_api.FSMStateType_RUNNING {
						// ignore notifications unless caught up (IDLE can follow a STOP mid-catchup)
						return
					}
				}

				startKafka := time.Now()

				txID := tx.TxIDChainHash().String()

				// The reason is re-broadcast network-wide by p2p, so it carries
				// the error codes (plus at most one fixed reject literal) rather
				// than the raw, input-shaped error text; see util/rejectedtx. The
				// full error is still returned to the caller.
				m := &kafkamessage.KafkaRejectedTxTopicMessage{
					TxHash: txID,
					Reason: rejectedtx.Reason(err),
					PeerId: "", // Empty peer_id indicates internal rejection
				}

				value, marshalErr := proto.Marshal(m)
				if marshalErr != nil {
					ctxLogger.Errorf("[ValidateWithOptions] failed to marshal rejected tx message: %v", marshalErr)
				} else {
					v.rejectedTxKafkaProducerClient.Publish(&kafka.Message{
						Key:   []byte(txID),
						Value: value,
					})
				}

				prometheusValidatorSendToP2PKafka.Observe(float64(time.Since(startKafka).Microseconds()) / 1_000_000)
			}
		}

		// Publish policy-rejected transactions so subtree validation
		// pods can cache the raw tx bytes and avoid HTTP roundtrips to other miners.
		if errors.Is(err, errors.ErrTxPolicy) {
			v.publishPolicyRejectedTx(ctx, ctxLogger, tx, err)
		}

		// Publish a transaction rejected as conflicting on the same topic, flagged, so
		// subtree validation can keep it aside when a peer subtree contains it, instead
		// of writing it to the UTXO store before a block with proof of work references
		// it. txMetaData is set when the block path stored it as conflicting; skip those.
		// A tx with another input that failed for a different reason is not conflicting. The
		// stores emit TX_CONFLICTING per input, so only the validator's own verdict counts.
		if txMetaData == nil && errors.Is(err, errors.ErrTxRejectedConflicting) {
			v.publishRejectedTx(ctx, ctxLogger, tx, err, true)
		}
	}

	return txMetaData, err
}

// spendConflicts reports whether a spend failed only because its output is already spent
// by a different tx, or is an output of a tx stored as conflicting. It reads the spend's
// own code: the stores join the failed spends' errors into the first one's chain, so
// errors.Is on one spend's error also matches the inputs after it.
func spendConflicts(err error) bool {
	var spendErr *errors.Error
	if !errors.As(err, &spendErr) {
		return false
	}

	return spendErr.Code() == errors.ERR_UTXO_SPENT || spendErr.Code() == errors.ERR_TX_CONFLICTING
}

// spendsImmatureCoinbase reports whether a spend failed because its output is a coinbase output not
// yet mature at the spending height. Like spendConflicts, it reads the spend's own top-level code.
func spendsImmatureCoinbase(err error) bool {
	var spendErr *errors.Error
	if !errors.As(err, &spendErr) {
		return false
	}

	return spendErr.Code() == errors.ERR_TX_COINBASE_IMMATURE
}

// publishPolicyRejectedTx publishes the raw bytes of a policy-rejected transaction to
// the KAFKA_TX_POLICY_REJECTED topic. Subtree validation pods consume from this topic
// to populate a local cache, avoiding expensive HTTP fetches when a subtree from another
// miner contains transactions our node rejected on policy grounds.
func (v *Validator) publishPolicyRejectedTx(ctx context.Context, ctxLogger ulogger.Logger, tx *bt.Tx, validationErr error) {
	v.publishRejectedTx(ctx, ctxLogger, tx, validationErr, false)
}

// publishRejectedTx publishes a rejected transaction's raw bytes on the policy-rejected
// topic. conflicting marks a transaction rejected because an input is already spent by
// a different transaction, rather than one rejected on policy.
func (v *Validator) publishRejectedTx(ctx context.Context, ctxLogger ulogger.Logger, tx *bt.Tx, validationErr error, conflicting bool) {
	if v.policyRejectedTxKafkaProducerClient == nil {
		return
	}

	// Stay quiet while catching up, mirroring the rejected-tx producer above.
	// During CATCHINGBLOCKS the node replays large volumes of historical
	// transactions; publishing a policy-rejected message for every one would flood the
	// topic with cache entries that subtree validation does not need yet.
	if v.blockchainClient != nil {
		state, err := v.blockchainClient.GetFSMCurrentState(ctx)
		if err != nil {
			ctxLogger.Errorf("[publishPolicyRejectedTx] failed to get blockchain FSM state: %v", err)
			return
		}

		// IDLE is included: an operator STOP can land while catchup is running.
		if *state != blockchain_api.FSMStateType_RUNNING {
			return
		}
	}

	// Skip oversized transactions before serializing (tx.Size() is computed, not
	// allocated): the broker rejects messages over message.max.bytes, and consumers
	// skip txs over maxCachedTxBytes anyway. Skipping is lossless — subtree validation
	// falls back to the HTTP fetch path on a cache miss. Same pattern as propagation's
	// large-tx HTTP fallback (see PropagationServer.ProcessTransaction).
	if maxBytes := v.settings.Validator.KafkaMaxMessageBytes; maxBytes > 0 && tx.Size() > maxBytes {
		ctxLogger.Debugf("[publishPolicyRejectedTx] skipping tx %s: size %d exceeds validator_kafka_maxMessageBytes %d", tx.TxIDChainHash().String(), tx.Size(), maxBytes)
		return
	}

	txHash := tx.TxIDChainHash()

	m := &kafkamessage.KafkaTxPolicyRejectedTopicMessage{
		TxHash:      txHash.CloneBytes(),
		RawTx:       tx.SerializeBytes(),
		Reason:      validationErr.Error(),
		Conflicting: conflicting,
	}

	value, marshalErr := proto.Marshal(m)
	if marshalErr != nil {
		ctxLogger.Errorf("[publishPolicyRejectedTx] proto marshal error for tx %s: %v", txHash.String(), marshalErr)
		return
	}

	// Non-blocking publish: this runs on the validation hot path, and the
	// policy-rejected cache is strictly best-effort (a drop just falls back to the HTTP
	// fetch path on the consumer side). Blocking here on Kafka back-pressure would stall
	// validateTransaction, so a full producer buffer drops the message instead.
	if !v.policyRejectedTxKafkaProducerClient.TryPublish(&kafka.Message{
		Key:   txHash.CloneBytes(),
		Value: value,
	}) {
		ctxLogger.Debugf("[publishPolicyRejectedTx] dropped tx %s: policy-rejected producer buffer full", txHash.String())
	}
}

// validateInternal performs the core validation logic for a transaction.
// This method contains the detailed step-by-step transaction validation workflow and manages
// the entire lifecycle of a transaction from initial validation through UTXO updates and
// optional block assembly integration. It is the heart of the validation engine and
// implements the full Bitcoin consensus and policy rules.
//
// The validation process follows these key steps:
// 1. Initialize tracing and performance monitoring
// 2. Extend transaction with previous output data for validation
// 3. Validate transaction format, structure, and basic policy rules
// 4. Spend referenced UTXOs, checking for double-spends
// 5. Generate and store transaction metadata
// 6. Validate transaction scripts (signature verification)
// 7. Perform two-phase commit to finalize UTXO state changes
// 8. Optionally send to block assembly for mining consideration
//
// The method includes extensive error handling and rollback capability in case
// any validation step fails, ensuring UTXO database consistency even during partial
// validation failures.
//
// Parameters:
//   - ctx: Context for the validation operation, used for tracing and cancellation
//   - tx: Transaction to validate, must be properly initialized
//   - blockHeight: Current blockchain height to validate against
//   - validationOptions: Options controlling validation behavior and policy enforcement
//
// Returns:
//   - *meta.Data: Transaction metadata if validation succeeds, includes fee calculations
//   - error: Detailed validation error with specific reason if validation fails
func (v *Validator) validateInternal(ctx context.Context, tx *bt.Tx, blockHeight uint32, validationOptions *Options) (*meta.Data, error) {
	return v.validateInternalSpends(ctx, tx, blockHeight, validationOptions, nil)
}

// validateInternalSpends is validateInternal, and when the store refuses the spend, refused (if not
// nil) receives the spends it returned, so ValidateWithOptions can name the refused parents.
//
//gocognit:ignore
func (v *Validator) validateInternalSpends(ctx context.Context, tx *bt.Tx, blockHeight uint32, validationOptions *Options, refused *[]*utxo.Spend) (txMetaData *meta.Data, err error) {
	// this caches the tx hash in the object for the duration of all operations. It's immutable, so not a problem
	tx.SetTxHash(tx.TxIDChainHash())
	txID := tx.TxIDChainHash().String()

	ctx, span, deferFn := tracing.Tracer("validator").Start(
		ctx,
		"validateInternal",
		tracing.WithParentStat(v.stats),
		tracing.WithHistogram(prometheusTransactionValidateTotal),
		tracing.WithTag("txid", txID),
	)

	defer func() {
		deferFn(err)
	}()

	if v.settings.Validator.VerboseDebug {
		v.logger.Debugf("[Validator:ValidateInternal] called for %s", txID)

		defer func() {
			v.logger.Debugf("[Validator:ValidateInternal] called for %s DONE", txID)
		}()
	}

	var spentUtxos []*utxo.Spend

	rolledForward := false

	// Get atomic block state to prevent race conditions between height and median time reads
	blockState := v.GetBlockState()

	if blockHeight == 0 {
		blockHeight = blockState.Height + 1
	}

	if err = v.precheckTransaction(tx, txID, blockHeight, blockState, validationOptions); err != nil {
		span.RecordError(err)

		return nil, err
	}

	var (
		utxoHeights []uint32
		// parentLanes is the lane position of each distinct parent, in TxInpoints parent order,
		// read with the parents at utxostore_laneMigration shadow; nil otherwise.
		parentLanes []uint64
		// unminedParentLanes is parentLanes for the parents still unmined on the longest chain, zero
		// for the others, under strict lane input and when there is one; nil otherwise. Where the
		// running cap acts (not at lanes) block assembly holds a child whose such parent is over it.
		unminedParentLanes []uint64
	)

	// OutpointOnlySpend: skip parent reads entirely. utxoHeights stays nil.
	// Safe because (a) SkipScriptValidation short-circuits BDK before it indexes
	// utxoHeights, and (b) the OutpointOnlySpend guard in validateTransaction's
	// phase-2 explicitly skips BIP68 (the only remaining utxoHeights consumer).
	if !validationOptions.OutpointOnlySpend {
		// Read the parent of every input: this resolves the block heights BIP68
		// needs and re-extends the transaction from the parents' own outputs,
		// whether or not the caller handed us previous-output metadata
		// (GHSA-v76m-6vc7-g7c7).
		//
		// This was two calls behind an `if !tx.IsExtended()` / `if
		// len(utxoHeights) == 0` pair. Extension is now unconditional, so both
		// gates selected the same single call and the first read as a gate while
		// gating nothing.
		var allParentsMissing bool

		if utxoHeights, parentLanes, unminedParentLanes, allParentsMissing, err = v.getTransactionInputBlockHeightsAndExtendTx(ctx, tx, txID, validationOptions); err != nil {
			if allParentsMissing && !validationOptions.InBlock && ctx.Err() == nil {
				// Ingest only: block drivers skip every tx whose record resolves before
				// the validator runs, so a block-sourced tx never has a record to bless.
				// Every parent must be absent: a present parent still holds outputs this
				// tx spends, and the grace records no spends.
				// No state is written yet, so the grace keeps the caller's deadline. A
				// done context denies the grace and the missing-parent error surfaces.
				txMeta, graceErr := v.dahEvictedParentGrace(ctx, tx, txID)
				if graceErr != nil {
					// Keep missing-parent outermost: the counters, the legacy orphan
					// pool and the HTTP 422 mapping treat it as deferrable. The wrapped
					// node fault still marks it as ours at the RPC boundary. The original
					// error stays in the chain, so the 422 body and the log name the parent.
					err = errors.NewTxMissingParentError("[Validate][%s] parent missing and DAH grace undecided", txID, errors.Join(err, graceErr))
					span.RecordError(err)

					return nil, err
				}

				if txMeta != nil {
					if err = v.existingLanePosition(ctx, tx.TxIDChainHash(), txMeta); err != nil {
						err = errors.NewProcessingError("[Validate][%s] failed to read the lane position of a transaction whose parents were evicted", txID, err)
						span.RecordError(err)

						return nil, err
					}

					return txMeta, nil
				}
			}

			err = errors.NewProcessingError("[Validate][%s] error getting transaction input block heights", txID, err)
			span.RecordError(err)

			return nil, err
		}
	}

	// Run Teranode-owned checks and BDK transaction validation.
	if err = v.validateTransaction(ctx, tx, blockHeight, utxoHeights, validationOptions); err != nil {
		err = errors.NewProcessingError("[Validate][%s] error validating transaction", txID, err)
		span.RecordError(err)

		return nil, err
	}

	// The post-decision store work must not be cancellable by the caller: the
	// hand-off, its unwind and the two-phase commit all have to run to a decision even
	// if the client has already given up, or a shed leaves the transaction spent,
	// created and Locked with nothing to recover it. context.WithoutCancel is what
	// guarantees that. DecoupleTracingSpan alone does not: its documented fast path
	// for tracing disabled returns the caller's context unchanged, and tracing is
	// disabled by default, so the guarantee was contingent on a config flag.
	// WithoutCancel also keeps context values, which the tracing-enabled path (built
	// on context.Background) drops.
	//
	// Detached does not mean unbounded — but the bounding is deliberately PARTIAL, so
	// read this as a list rather than a guarantee.
	//
	// Bounded, each with its own hard deadline:
	//
	//   - the block-assembly hand-off (see handoffFloor), in both the unary and the
	//     batched block-assembly client;
	//   - the shed unwind (see shedUnwindTimeout);
	//   - the two-phase-commit unlock (see validator_twoPhaseCommitTimeout).
	//
	// NOT bounded here, deliberately, and therefore reliant on the store's own
	// client-level timeouts: the primary SpendAndCreate below, and the store reads and
	// writes on the error and duplicate paths — the GetMeta after ErrTxExists, the
	// conflicting-path CreateInUtxoStore and its GetMeta, and MarkConflictingRecursively.
	//
	// The exposure is real rather than theoretical. Before this context was detached,
	// process shutdown could eventually interrupt those calls; now nothing outside the
	// store can. Aerospike mitigates with its own TotalTimeout/SocketTimeout, but the
	// SQL/Postgres store applies no per-operation deadline of its own, so a wedged
	// non-Aerospike store can retain an ingest goroutine indefinitely on those seams.
	//
	// SpendAndCreate is not bounded here because it is the acceptance operation, not
	// bookkeeping: a deadline on it changes acceptance semantics under load — a
	// slow-but-healthy store during a burst would start failing transactions — and it
	// would fire mid-operation into the store's own spend-rollback-on-create-failure
	// path. Sizing that deadline needs a load trace, so it is recorded here as a known
	// gap rather than guessed at.
	//
	// Read the list above as a REGRESSION relative to the pre-detach behaviour on the
	// default (tracing-disabled) configuration, not merely as a pre-existing gap:
	// before the detach, process shutdown could eventually interrupt those calls, and
	// now nothing outside the store can. Two remedies are candidates, and both are
	// DEFERRED rather than guessed at here, each blocked on something this change does
	// not have:
	//
	//   - A deadline on SpendAndCreate. Blocked on sizing, for the reason above: it is
	//     the acceptance operation, so a deadline changes acceptance semantics under
	//     load, and sizing it needs a load trace.
	//   - Narrowing the WithoutCancel scope to begin after SpendAndCreate returns.
	//     Blocked on semantics: the conflicting path lives inside SpendAndCreate's
	//     error handling, so that puts MarkConflictingRecursively back on a cancellable
	//     context, where a mid-walk cancellation leaves a partially-marked descendant
	//     set. Whether an interrupted walk is better than a slow one needs data this
	//     change does not have either.
	//
	// Neither is tracked by anything this comment can point at, so it does not claim
	// one is: the exposure is stated here so the next reader inherits the reasoning
	// rather than re-deriving it.
	//
	// The Kafka retry loop below still honours caller cancellation, deliberately and
	// explicitly, through its own select on ctx.
	decoupledCtx, _, decoupledDeferFn := tracing.DecoupleTracingSpan(context.WithoutCancel(ctx), "validator", "decoupledSpan")
	defer decoupledDeferFn()

	/*
		Scenario where store is done before adding to assembly:
		Parent -> spent -> tx meta -> stored                                                  -> block assembly
		Child                                 -> spent -> tx meta -> stored -> block assembly

		Scenario where store is done after adding to assembly:
		Parent -> spent -> tx meta -> block assembly -> stored
		Child                                                  -> spent -> tx meta -> stored -> block assembly
	*/

	var (
		tErr       *errors.Error
		utxoMapErr error
	)

	// the option blockAssemblyDisabled is false by default
	blockAssemblyEnabled := !v.settings.BlockAssembly.Disabled
	addToBlockAssembly := blockAssemblyEnabled && validationOptions.AddTXToBlockAssembly

	if v.shedAtHeldLimit(decoupledCtx, tx, txID, validationOptions) {
		err = blockassembly.NewHeldLimitShedError(v.heldGate.held())
		span.RecordError(err)

		return nil, err
	}

	// A shed unwinds the record this call creates, and a block's InBlock validation of the same
	// transaction must not read that record in between and take it for its own: it would return
	// idempotent success and the unwind would then delete it. Both sides hold the per-id lock from
	// the create to the end of the call, so the block validation waits for the unwind and then
	// creates the record itself.
	if addToBlockAssembly || validationOptions.InBlock {
		defer v.txLocks.lock(tx.TxIDChainHash())()
	}

	// spend the tx's inputs and create its outputs + metadata in one store
	// operation; the store reverses the spends if the create fails (except on
	// ErrTxExists, which leaves the spends in place and is handled below)
	if txMetaData, spentUtxos, err = v.spendAndCreateInUtxoStore(decoupledCtx, tx, blockHeight, addToBlockAssembly, validationOptions, parentLanes); err != nil {
		if refused != nil {
			*refused = spentUtxos
		}

		if errors.Is(err, errors.ErrTxExists) {
			// create phase: the tx already exists in the store
			prometheusValidatorExistingTx.Inc()

			v.logger.Debugf("[Validate][%s] tx already exists in store, not sending to block assembly: %v", txID, err)

			rolledForward = utxo.IsRolledForward(err)
			existsErr := err

			if txMetaData, err = v.existingTxMeta(decoupledCtx, tx.TxIDChainHash()); err != nil {
				if !rolledForward {
					return nil, errors.NewProcessingError("[Validate][%s] tx already exists in store and cannot be answered", txID, err)
				}

				// The store completed the record inside this call, so this call owes it the hand-off
				// and the unlock, and no later call does: a resubmission finds a final record and
				// returns early. The answer is therefore built from the transaction, under strict lane
				// input too: block assembly takes a transaction without a position, and the txmeta
				// send refuses and counts an entry without one, as for a record this call created.
				v.logger.Warnf("[Validate][%s] the record this call rolled forward could not be read, answering from the transaction: %v", txID, err)

				if txMetaData, err = rolledForwardTxMeta(tx, validationOptions); err != nil {
					return nil, errors.NewProcessingError("[Validate][%s] failed to get tx meta data of the rolled-forward record", txID, err)
				}
			}

			// Under create-first, ErrTxExists no longer proves the tx was fully validated: a
			// prior attempt (a TX_LOCKED retry, a crash, or a spend failure) can leave the
			// record in the tentative "creating" state with its inputs NOT yet spent. Returning
			// it as validated here would let a block be accepted whose parent outputs are still
			// unspent — the mirror image of #1214.
			//
			// The store rolls such a record forward inside SpendAndCreate, under this call's own
			// ignore flags (spendIgnoreOptions), and marks the ErrTxExists it returns as rolled
			// forward. A mempool caller that leaves IgnoreLocked false therefore still waits out a
			// parent's two-phase commit, and a block-context caller keeps its outpoint-only fast
			// path. A record still creating without that mark was not completed by the store, so
			// FAIL CLOSED rather than trust it.
			//
			// A rolled-forward record is NOT returned early: it falls through to the normal
			// post-create flow so the block-assembly hand-off and the unlock after it run
			// exactly as for a fresh create. The roll-forward leaves the record Locked. This
			// attempt did not create it, so a shed hand-off must not unwind it (see below).
			if txMetaData.Creating && !rolledForward {
				// The error must not carry existsErr as its cause: errors.Is walks the whole chain,
				// and a caller that finds ErrTxExists in it reads the transaction as already
				// validated, which is what this guard exists to refuse. The cause is logged.
				v.logger.Warnf("[Validate][%s] tx exists in creating state and the store did not roll it forward: %v", txID, existsErr)

				// A storage error: the record is completed or rolled back later, and a block that holds
				// the transaction is kept for a retry.
				return nil, errors.NewStorageError("[Validate][%s] tx exists in creating state and the store did not roll it forward; not treating as validated", txID)
			}

			if rolledForward {
				txMetaData.Creating = false

				// the ErrTxExists is consumed here, so the tail guard and the deferred unlock do not depend on GetMeta having reset err
				err = nil
			}

			if !rolledForward {
				// The transaction is already durably present; a resubmit is an
				// idempotent success and must not mutate lock state. It does not
				// re-drive the block-assembly handoff.
				//
				// A shed of a mempool or Kafka submission leaves no record behind (see
				// unwindShed), but a shed of a block-context transaction does: it stays
				// Locked and unmined outside the template. Reaching here therefore means
				// a genuine duplicate, or a resubmit of a record left that way, which
				// takes the locked-and-unmined branch below and is counted there.
				// True but incomplete: reaching here DURING another submission's shed
				// window means the success returned below can later be undone by that
				// shed's unwind, which deletes the very record this call just read. That
				// is the residual named in unwindShed's preconditions. The per-id lock held from the
				// create to the end of the call closes it between the callers that hold it, and the
				// counter incremented below measures what remains.
				// A record that IS locked and unmined here belongs to something a
				// resubmit must not touch: an in-flight conflict resolution, which
				// locks honest losing parents without marking them conflicting; or a
				// submission interrupted between the create and the hand-off (shutdown
				// mid-retry, or an unwind that itself failed). Those causes are
				// bit-for-bit indistinguishable in the store, and the unmined reload on
				// the next block-assembly start restores the LOCK STATE for all of them
				// (the record itself is intact on every cause listed above) — so the
				// state is counted and logged rather than answered differently.
				if v.lockedUnmined(decoupledCtx, tx.TxIDChainHash(), txMetaData) {
					prometheusValidatorExistingTxLockedUnmined.Inc()

					v.logger.Warnf("[Validate][%s] resubmit of an existing transaction that is locked and unmined; returning success, recovery is the unmined reload's unlock (cause is indistinguishable between conflict resolution and an interrupted submission)", txID)
				}

				return txMetaData, nil
			}
		}

		// Under strict lane input the store refused a spend of a parent without a lane position and
		// rolled the spends back. This is a fault of this node's data, not a verdict on the
		// transaction, the same refusal a parent read gives before any spend.
		if utxo.IsLaneParentMissing(err) {
			lane.CountStrictRefusal("validator", lane.StrictStoreRead, lane.StrictReasonParentMissing, 1)
			span.RecordError(err)

			return nil, err
		}

		if known, ok := v.knownTxResubmission(decoupledCtx, tx, spentUtxos); ok {
			if err = v.existingLanePosition(decoupledCtx, tx.TxIDChainHash(), known); err != nil {
				return nil, errors.NewProcessingError("[Validate][%s] failed to read the resubmitted transaction's lane position", txID, err)
			}

			return known, nil
		}

		if errors.Is(err, errors.ErrUtxoError) {
			// Collect failed spends and attach a capped aggregate to the
			// returned error. The failure count scales with the tx's input
			// count; an uncapped chain makes every subsequent errors.Is on it
			// walk the full chain (mainnet IBD stall, block 820116).
			failedSpends := make([]error, 0, 8)

			// the capped aggregate cannot tell a double spend from a tx that also spends a
			// frozen or mismatched output, so it is decided here over every failed spend
			everyFailedSpendConflicts := true

			// a spend of a coinbase output no block at this height may make
			var immatureSpend error

			for _, spend := range spentUtxos {
				if spend.Err != nil {
					if !spendConflicts(spend.Err) {
						everyFailedSpendConflicts = false
					}

					if immatureSpend == nil && spendsImmatureCoinbase(spend.Err) {
						immatureSpend = spend.Err
					}

					failedSpends = append(failedSpends, spend.Err)
				}
			}

			// a block's verdict, as below: not below a checkpoint, where the block is valid by definition
			blockVerdict := validationOptions.CreateConflicting && !validationOptions.SkipScriptValidation && !validationOptions.OutpointOnlySpend

			// A store may answer a spent output UTXO_SPENT without checking its maturity: the SQL
			// store checks maturity only on an unspent output. Another candidate may have spent it
			// at a height where it was mature, so a double spend is checked for maturity here,
			// whatever else failed.
			if blockVerdict && immatureSpend == nil {
				read := make(map[chainhash.Hash]struct{})

				for _, spend := range spentUtxos {
					if spend.Err == nil || spend.TxID == nil || !spendConflicts(spend.Err) {
						continue
					}

					if _, ok := read[*spend.TxID]; ok {
						continue
					}

					read[*spend.TxID] = struct{}{}

					parent, readErr := readInputParent(decoupledCtx, v.utxoStore, spend.TxID, LaneCoinbaseHeights(v.settings, v.blockchainClient))
					if readErr != nil {
						err = errors.NewProcessingError("[Validate][%s] failed to read parent %s of a spent output", txID, spend.TxID.String(), readErr)
						span.RecordError(err)

						return nil, err
					}

					if immatureErr := immatureCoinbase(parent, blockHeight, v.settings); immatureErr != nil {
						immatureSpend = errors.NewTxCoinbaseImmatureError("[Validate][%s] %s:%d", txID, spend.TxID.String(), spend.Vout, immatureErr)
						everyFailedSpendConflicts = false

						break
					}
				}
			}

			// A block's tx is created as conflicting only when it is a double spend and nothing
			// else: any other failed spend (an immature coinbase, a frozen or mismatched output)
			// makes it invalid, and creating it as conflicting would drop that failure.
			saveAsConflicting := validationOptions.CreateConflicting && len(failedSpends) > 0 && everyFailedSpendConflicts

			if len(failedSpends) > 0 {
				if errors.As(err, &tErr) {
					tErr.SetWrappedErr(errors.JoinCapped(maxAggregatedSpendErrs, failedSpends...))
				}
			}

			if saveAsConflicting {
				// On the outpoint-only fast path the tx is deliberately un-decorated, so a full
				// create would call GetFees on zero parent satoshis and error. Thread the same
				// minimal-create option the primary create below uses, so the conflicting
				// fallback (reached during legacy below-checkpoint catchup on a stale/double
				// spend — see handle_block.go PreValidateTransactions, which sets both
				// CreateConflicting and OutpointOnlySpend) does not hard-fail the block.
				//
				// The create is that of a transaction of a block, and it says so to the store the way a
				// spend of a block does, by ignoring locks, which a create with no spend does not
				// otherwise read. A store that keeps a hold for a rolled back create-first attempt clears
				// it at once for such a create and makes it wait for the hold to expire for any other.
				// This transaction's own spend was just refused, so with create-first on it has just
				// rolled its own attempt back and left that hold: without the mark the fallback is
				// refused by it on every retry of the block, because every retry leaves a new one.
				conflictingCreateOpts := []utxo.CreateOption{utxo.WithCaller(createCaller(validationOptions)), utxo.WithIgnoreLocked(true)}
				if validationOptions.OutpointOnlySpend {
					conflictingCreateOpts = append(conflictingCreateOpts, utxo.WithSkipExtendedInputs(true))
				}

				// settled and holdCleared let the create go round once more after each of the two steps
				// that take a tentative record out of the way, and no more often.
				settled, holdCleared := false, false

				for {
					txMetaData, utxoMapErr = v.CreateInUtxoStore(decoupledCtx, tx, blockHeight, true, false, conflictingCreateOpts...)
					if utxoMapErr == nil || !errors.Is(utxoMapErr, errors.ErrTxExists) {
						break
					}

					txMetaData = &meta.Data{}
					if err = v.utxoStore.GetMeta(decoupledCtx, tx.TxIDChainHash(), txMetaData); err != nil {
						err = errors.NewProcessingError("[Validate][%s] CreateInUtxoStore failed - tx exists but unable to get meta data", txID, err)
						span.RecordError(err)

						return nil, err
					}

					if !txMetaData.Hold && !txMetaData.Creating && !txMetaData.RollingBack {
						break
					}

					// The record at this txid is a create-first attempt's tentative record or the hold a rolled
					// back attempt left, not a transaction: it carries no data to mark conflicting and another
					// actor owns it.
					//
					// A tentative record that is not a hold is settled here by the rule of the pruner sweep:
					// it is rolled forward, or, when an input of it can never be spent and no spender holds a
					// live lease, rolled back, which leaves a hold. The spend of this transaction was just
					// refused as a double spend, so an attempt at the same txid that has not spent every
					// input cannot complete either. The sweep would do the same, but it runs when the chain
					// advances, and this block is what the chain waits for: without this step every retry of
					// the block would stop here.
					if !txMetaData.Hold && !settled {
						settled = true

						ended, settleErr := utxo.SettleTentativeInTheWay(decoupledCtx, v.logger, v.utxoStore, tx, txMetaData, blockHeight, spendIgnoreOptions(validationOptions)...)
						if settleErr != nil {
							err = errors.NewProcessingError("[Validate][%s] the tentative record in the way of the tx could not be settled", txID, settleErr)
							span.RecordError(err)

							return nil, err
						}

						if ended {
							continue
						}
					}

					// A hold in block context goes at once unless a holder is reversing spends.
					if txMetaData.Hold && !holdCleared {
						holdCleared = true

						cleared, clearErr := v.utxoStore.ClearCreateFirstHold(decoupledCtx, tx.TxIDChainHash(), true)
						if clearErr != nil {
							err = errors.NewProcessingError("[Validate][%s] tx is rolling back and its hold could not be cleared", txID, clearErr)
							span.RecordError(err)

							return nil, err
						}

						if cleared {
							continue
						}
					}

					// A storage error: the other attempt ends by itself, and the block is kept for a retry.
					err = errors.NewStorageError("[Validate][%s] tx is being created or rolled back by another attempt; retry after it completes", txID)
					span.RecordError(err)

					return nil, err
				}

				if utxoMapErr != nil {
					if errors.Is(utxoMapErr, errors.ErrTxExists) {
						// No lane position is read here: under strict lane input a failed or missing read
						// would return before the mark below and leave the record and its descendants
						// unmarked. The answer is a conflicting verdict; subtree validation, the one caller
						// that keeps its metadata, reads the position itself (fillLanePosition).

						// Tx already exists — ensure it and all its spending descendants are marked conflicting.
						// NOTE: cascaded descendants may still be in the subtree processor's in-memory template
						// until the next reset/reload — this path has no subtreeProcessor handle to evict them.
						if !txMetaData.Conflicting {
							_, marked, setErr := utxo.MarkConflictingRecursively(decoupledCtx, v.utxoStore, []chainhash.Hash{*tx.TxIDChainHash()})

							// subtree validation's txmeta cache holds these as non-conflicting.
							// Evict on failure too: the tx is conflicting in the store by then,
							// so a revalidation skips this branch and never evicts it.
							v.sendTxMetaDeletesToKafka(marked)

							if setErr != nil {
								err = errors.NewProcessingError("[Validate][%s] failed to mark existing tx as conflicting", txID, setErr)
								span.RecordError(err)

								return nil, err
							}
						}

						err = errors.NewTxConflictingError("[Validate][%s] tx is conflicting (already exists)", txID, err)
						span.RecordError(err)

						return txMetaData, err
					}

					err = errors.NewProcessingError("[Validate][%s] CreateInUtxoStore failed: %v", txID, utxoMapErr)
					span.RecordError(err)

					return txMetaData, err
				}

				// We successfully added the tx to the utxo store as a conflicting tx,
				// so we can return a conflicting error
				err = errors.NewTxConflictingError("[Validate][%s] tx is conflicting", txID, err)
				span.RecordError(err)

				return txMetaData, err
			}

			// A double spend and nothing else: marked conflicting, so subtree validation can
			// keep it aside without mistaking a tx with an invalid input for one.
			if len(failedSpends) > 0 && everyFailedSpendConflicts {
				err = errors.NewTxRejectedConflictingError("[Validate][%s] every failed spend conflicts with a spent output", txID, err)
			}

			// In a block, blockHeight is the block's own height, so an immature coinbase spend
			// makes the tx, and with it the block, invalid. Outside a block the coinbase may yet
			// mature. Below a checkpoint the block is valid by definition, and a failure is ours
			// to retry. A frozen output is not a verdict: freezes and reassignment holds are this
			// node's state, set at the height it applied the alert, and another node may differ.
			if immatureSpend != nil && blockVerdict {
				err = errors.NewTxInvalidError("[Validate][%s] spends a coinbase output not yet mature at height %d: %v", txID, blockHeight, immatureSpend, err)
				span.RecordError(err)

				return nil, err
			}
		}

		// A rolled-forward record is the only way to reach here with a nil err; it continues
		// to the hand-off below.
		if err != nil {
			err = errors.NewProcessingError("[Validate][%s] error spending utxos", txID, err)
			span.RecordError(err)

			return nil, err
		}
	}

	// From this point on the tx has been durably persisted with its inputs spent and,
	// when addToBlockAssembly is set, its own record marked Locked (the 2PC
	// in-progress marker). Routing every return path below through one deferred
	// cleanup keeps the release in a single place instead of only on the tail of the
	// happy path. It does NOT unlock on error: see unlockLockedTxOnExit for why an
	// undelivered tx must stay locked. This is deliberately separate from spend
	// rollback: spend rollback only ever applies before persistence, and spends must
	// stand once the tx is durably created (see spendAndCreateInUtxoStore). The
	// argument (persistedMeta) is captured now, by value of the pointer, so a later
	// reassignment of txMetaData (e.g. on the SkipUtxoCreation path below) does not
	// change what the deferred call sees.
	//
	// delivered tracks whether the tx has actually reached block assembly, which is
	// the fact the unlock decision must be gated on. It starts true when this tx
	// skips block assembly entirely (nothing to deliver), and is flipped to true
	// only after sendToBlockAssembler returns successfully below. Deliberately NOT
	// inferred from `err == nil`: a panic between entering the addToBlockAssembly
	// block and sendToBlockAssembler returning would leave err nil while the tx was
	// never delivered, and unlocking on that basis would be exactly the hazard this
	// function exists to prevent.
	persistedMeta := txMetaData

	// A rolled-forward record is never marked delivered here: its lock belongs to whoever created it, and setMined clears it when the block is mined.
	delivered := !addToBlockAssembly && !rolledForward
	shedInBlock := false

	defer func() {
		v.unlockLockedTxOnExit(decoupledCtx, tx, txID, persistedMeta, &err, &delivered, &shedInBlock)
	}()

	if validationOptions.SkipUtxoCreation {
		// create the tx meta needed for the block assembly
		if validationOptions.OutpointOnlySpend {
			txMetaData, err = util.TxMetaDataFromTxNoFee(tx)
		} else {
			txMetaData, err = util.TxMetaDataFromTx(tx)
		}
		if err != nil {
			return nil, errors.NewProcessingError("[Validate][%s] failed to get tx meta data", txID, err)
		}
	}

	if addToBlockAssembly {
		var txInpoints subtree.TxInpoints

		if txMetaData.TxInpoints.ParentTxHashes != nil {
			txInpoints = txMetaData.TxInpoints
		} else {
			txInpoints, err = subtree.NewTxInpointsFromTx(tx)
			if err != nil {
				return nil, errors.NewProcessingError("[Validate][%s] error getting tx inpoints: %v", txID, err)
			}
		}

		blockAssemblyData := &blockassembly.Data{
			TxIDChainHash:   *tx.TxIDChainHash(),
			Fee:             txMetaData.Fee,
			Size:            uint64(tx.Size()), // nolint:gosec
			TxInpoints:      txInpoints,
			ValidatedHeight: blockHeight,
		}

		// At utxostore_laneMigration shadow block assembly builds its subtrees' lane bitmaps from
		// the LanePosition on the meta the create returned, which each store sets to the position it
		// wrote. A record created without one hands over 0: below strict lane input block assembly
		// counts it and the tx is still mined; under strict it refuses the handoff.
		if v.laneShadow() {
			blockAssemblyData.LanePosition = txMetaData.LanePosition
		}

		blockAssemblyData.UnminedParentLanePositions = unminedParentLanes

		// On the Kafka ingest path a queue-full shed is worth waiting out rather
		// than dropping: ErrThresholdExceeded is a queue-depth condition
		// independent of this transaction, and block assembly drains a batch per
		// loop iteration, so a full queue normally clears in milliseconds (a
		// genuinely invalid transaction fails earlier with a different,
		// non-retried error). Retry the handoff in place, then fall through to the
		// txmeta publish and the 2PC unlock.
		//
		// The one shed that is not retried is the in-memory transaction limit. It
		// clears when a block connects, so a retry for a couple of seconds cannot
		// succeed and only parks the transaction while it holds spent inputs and a
		// created record. See isRetryableShed.
		//
		// The wait is BOUNDED by BlockAssemblyShedRetryTimeout. Parking here for
		// the whole duration of a stall relocated the growth the block-assembly
		// queue cap removed into the validator's Kafka consumer — the puller does
		// not wait for the per-partition goroutines, so every parked goroutine
		// keeps holding its fetched record batch — and it held this transaction's
		// parent Locked long enough for children on other partitions to exhaust
		// their TX_LOCKED retries and be committed past. Retention is now
		// proportional to a window this node controls, not to how long an operator
		// takes to notice.
		//
		// The budget STARTS HERE, before the first hand-off, not after it: the
		// fetched record batch this goroutine holds is pinned from the first attempt,
		// so a budget measured from after it under-reports retention by a whole
		// hand-off. Subtracting handoffFloor leaves room for one final in-flight send
		// inside the window, which is what keeps the total within
		// BlockAssemblyShedRetryTimeout rather than overshooting it by two
		// unaccounted attempts. A negative result means the configured window cannot
		// accommodate even one attempt, so the deadline is already past and the
		// hand-off makes exactly one bounded try — the condition New warns about at
		// startup.
		//
		// Synchronous callers leave WaitForBlockAssembly false and surface the
		// shed immediately.
		var retryDeadline time.Time
		if validationOptions.WaitForBlockAssembly {
			retryDeadline = time.Now().Add(v.shedRetryTimeout() - v.handoffFloor())
		}

		// A transaction that arrived inside a block is handed off as such, so the in-memory
		// transaction limit does not refuse it.
		handoffCtx := decoupledCtx
		if validationOptions.InBlock {
			handoffCtx = blockassembly.ContextWithInBlock(decoupledCtx)
		}

		// send the tx to the block assembler
		err = v.sendToBlockAssembler(handoffCtx, blockAssemblyData, spentUtxos)

		if err != nil && validationOptions.WaitForBlockAssembly && isRetryableShed(err) {
			// One timer for the whole retry, reset per iteration. At the 2s/5ms
			// defaults this loop runs a few hundred times per shed, on a path that by
			// definition runs under pressure, and time.After allocates a timer per
			// iteration.
			backoff := time.NewTimer(kafkaShedRetryBackoff)
			defer backoff.Stop()

			for err != nil && isRetryableShed(err) && time.Now().Before(retryDeadline) {
				select {
				case <-ctx.Done():
					// Deliberate asymmetry: the LOOP honours caller cancellation even
					// though the store operations inside it do not (see the detached
					// context above). This is the only cancellation path on the ingest
					// hand-off, and it must stay.
					//
					// Shutdown: do NOT unwind. The record must survive so the
					// redelivered Kafka message (the offset is left uncommitted by
					// WithLogErrorAndMoveOn's cancelled carve-out) or the unmined
					// reload can recover it.
					err = errors.NewProcessingError("[Validate][%s] context cancelled while waiting for block assembly", txID, ctx.Err())
					span.RecordError(err)

					return nil, err
				case <-backoff.C:
					// Resetting straight after the receive is safe: the channel is
					// drained by it.
					backoff.Reset(kafkaShedRetryBackoff)
				}

				// Re-check after the wait, not only before it. The budget can expire
				// DURING the backoff, and starting a hand-off then would overshoot the
				// advertised bound by the backoff plus a whole handoffFloor — the loop
				// condition alone cannot see that, because it ran before the wait.
				if !time.Now().Before(retryDeadline) {
					break
				}

				err = v.sendToBlockAssembler(handoffCtx, blockAssemblyData, spentUtxos)
			}
		}

		if err != nil {
			// Preserve a queue-full shed's resource-exhausted classification so a
			// first-submission shed surfaces to a synchronous caller as
			// ResourceExhausted (queue full, retryable) rather than being masked
			// as Internal by a ProcessingError wrapper. Every other send failure
			// keeps its processing wrapping.
			if errors.Is(err, errors.ErrThresholdExceeded) {
				if validationOptions.InBlock {
					// Block-context provenance: the block is the authority and the
					// template entry is an optimisation, so accept the transaction
					// rather than unwind it. Unwinding here would delete a record whose
					// outputs a same-block descendant may already have spent through an
					// ignore-locked spend, and returning the shed would fail an
					// otherwise valid block on local ingest pressure.
					//
					// The in-memory transaction limit never reaches this arm: the early shed
					// skips a block transaction, and block assembly does not refuse one for
					// it. Only the ingest queue bound does, and that is the pre-existing
					// behaviour.
					//
					// The record stays Locked while it is outside the template, so an
					// ordinary child cannot spend it and enter the template without its
					// parent, which peers reject as an invalid block. The lock holds
					// until the block's setMined runs. That runs for every validated
					// block, and on a side chain it clears the lock too, so for a block
					// that validates and never connects the guarantee ends there. A
					// descendant in the same block spends through IgnoreLocked and is
					// handed off on its own. The unmined reload recovers a record that
					// stays outside the template.
					// prometheusValidatorShedInBlockDroppedTotal counts this. trackInBlockShed schedules
					// a check that resets block assembly if no block has unlocked the record by
					// then, and the reset's unmined reload restores it.
					prometheusValidatorShedInBlockDroppedTotal.Inc()
					v.warnInBlockShed(txID)
					v.trackInBlockShed(tx.TxIDChainHash())

					shedInBlock = true
					err = nil
				} else {
					// A shed leaves no trace: the transaction is either fully accepted
					// (spent, created, handed off, unlocked) or not accepted at all. Undo
					// this call's store work so a resubmit is an ordinary first
					// submission rather than an already-exists success for a transaction
					// that is in no subtree and no template, and so descendants get a
					// clean missing-parent answer instead of TX_LOCKED when the cascade
					// completes.
					//
					// The outcome is logged and metered inside unwindShed; the error the
					// caller receives stays the shed either way, because no unwind failure
					// changes the answer. What it changes is what is left behind, and the
					// master-first cascade gives two shapes: a delete that failed with the
					// master still present leaves the pre-existing behaviour (record Locked,
					// recovered by the unmined reload), while one that failed after the
					// master was already gone leaves nothing to reload — the inputs are
					// then unspent unless that unspend itself fails, and only unreachable
					// residue can survive, counted by shed_unwind_residue_total.
					//
					// A record this attempt only rolled forward (the store found it creating
					// and completed it) is not this call's work: another attempt created it
					// and may be handing it off. It is left finalized and locked for the
					// unmined reload instead.
					if rolledForward {
						prometheusValidatorShedRolledForwardKept.Inc()
						v.logger.Warnf("[Validate][%s] block-assembly queue full on a rolled-forward record; left finalized and locked for the unmined reload because this attempt did not create it", txID)
					} else {
						_ = v.unwindShed(decoupledCtx, tx, txID, spentUtxos, !validationOptions.SkipUtxoCreation)
					}

					// On the ingest path the submitter was already told the transaction was
					// accepted (propagation returns success before the validator sees it),
					// so this drop is silent from the client's point of view. Count it
					// separately from a synchronous shed, which does surface a retryable
					// status to its caller.
					if validationOptions.WaitForBlockAssembly {
						prometheusValidatorShedDroppedTotal.Inc()

						if blockassembly.IsHeldLimitShed(err) {
							v.warnHeldShedDropped(txID)
						} else {
							v.logger.Warnf("[Validate][%s] dropping transaction after the bounded block-assembly handoff retry (%s); the submitter was already told it was accepted", txID, v.shedRetryTimeout())
						}
					}
				}
			} else {
				// A hand-off that failed on OUR OWN deadline is not a shed and must not
				// be unwound: the deadline can fire after block assembly enqueued the
				// transaction, so deleting the record could remove one that is already
				// in a subtree or a template. The transaction is left Locked for the
				// unmined reload, which is the pre-existing behaviour for every non-shed
				// send failure.
				//
				// Detection is exact because decoupledCtx is detached from the caller:
				// nothing outside this function can cancel it, so a DeadlineExceeded
				// here can only be the hand-off deadline. The likeliest cause is a
				// split-deployment settings skew — this process's copy of
				// blockassembly_queueFullWaitTimeout under-reporting what the
				// block-assembly process actually enforces — which makes the deadline
				// fire before the shed arrives, costing the shed classification and the
				// unwind. Counted and named so an operator can act on it rather than
				// seeing an unexplained hand-off failure.
				if errors.Is(err, context.DeadlineExceeded) {
					prometheusValidatorHandoffDeadlineTotal.Inc()
					v.logger.Warnf("[Validate][%s] block-assembly handoff hit its own deadline (%s) so the transaction is left locked for the unmined reload, not unwound; if this recurs, blockassembly_queueFullWaitTimeout as seen by this process may under-report the block-assembly process's value - align it across both settings contexts, or raise validator_handoffRoundTripSlack, which is the term that actually widens this deadline (raising validator_blockAssemblyShedRetryTimeout buys more attempts but each still deadlines at the same floor)", txID, v.handoffFloor())
				}

				err = errors.NewProcessingError("[Validate][%s] error sending tx to block assembler", txID, err)
			}

			// The block-context arm above clears err deliberately: the transaction
			// carries on through the txmeta publish and the two-phase commit, but it
			// is not delivered, so it stays Locked and has no template entry.
			//
			// InBlock is set by block subtree validation (CheckBlockSubtrees) and legacy
			// block sync. The peer-announced subtree path (subtreesHandler) passes no
			// options, so its transactions meet the limit as mempool ingest does. In the
			// steady state at the limit the early shed (shedAtHeldLimit) refuses them before
			// any store work, so no record exists for a block's InBlock validation to find
			// and then lose. This unwind covers only the crossing window, where the limit
			// was reached between two polls of the gate, and there the subtree fails and
			// the work is repeated with InBlock set when the block arrives.
			//
			// Residual: setMined runs for every validated block, including one on a side
			// chain, and clears the lock whatever the chain. A block that fails validation
			// before setMined runs never clears it, so its shed transactions stay Locked
			// until the next unmined reload, and an ordinary child of one is refused with
			// TX_LOCKED for that whole time.
			if err != nil {
				span.RecordError(err)

				return nil, err
			}
		} else {
			delivered = true
		}
	}

	// Serialize and enqueue txmeta for the subtree validation kafka topic.
	// If this fails (e.g. serialization error), log but continue to the two-phase commit
	// so the tx doesn't remain locked. A missing txmeta message is recoverable; a stuck
	// lock is not. We intentionally do NOT return this error to the caller: the tx has
	// been validated, spent, and created in the UTXO store — returning an error would
	// cause callers to treat an accepted tx as failed and trigger duplicate retries.
	if v.txmetaKafkaProducerClient != nil && !validationOptions.SkipTxMetaPublishing {
		// InBlock is set explicitly by block-context callers (block validation,
		// subtree validation, legacy sync) whose transactions arrived as part
		// of a block or announced subtree rather than via mempool submission.
		// Mark the published txmeta so relay consumers (legacy netsync) don't
		// announce it as a fresh mempool tx.
		txMetaData.InBlock = validationOptions.InBlock

		// An outpoint-only spend read no parent, so its parents' positions are the ones its spends
		// answered, which the store has checked under strict lane input. A store whose spends answer
		// none, as SQL's do, gives no list, and the txmeta is skipped as parents_not_read.
		if parentLanes == nil && validationOptions.OutpointOnlySpend && !validationOptions.SkipUtxoCreation && v.laneShadow() {
			parentLanes = utxo.SpendLanePositions(tx, spentUtxos)
		}

		if txMetaErr := v.sendTxMetaToKafka(txMetaData, tx.TxIDChainHash(), parentLanes, validationOptions.SkipUtxoCreation); txMetaErr != nil {
			v.logger.Errorf("[Validate][%s] failed to serialize/enqueue txmeta for kafka, continuing to 2PC: %v", txID, txMetaErr)
		}
	}

	// Unlocking (if the tx is still Locked) happens in the deferred
	// unlockLockedTxOnExit call registered above, on this and every other return
	// path from this point in the function.
	return txMetaData, nil
}

// isRetryableShed reports whether err is a block assembly shed worth retrying in place: the
// ingest queue was full, which clears within a few drain passes. The in-memory transaction
// limit also arrives as ErrThresholdExceeded, marked in its error data (see
// blockassembly.IsHeldLimitShed). It clears when a block connects, so a retry cannot succeed
// inside the retry budget and is skipped.
func isRetryableShed(err error) bool {
	return errors.Is(err, errors.ErrThresholdExceeded) && !blockassembly.IsHeldLimitShed(err)
}

// warnInBlockShed warns that a block transaction was accepted without a template entry. While the
// queue stays full this fires for every transaction, so only the first in each
// inBlockShedWarnInterval is logged, with the number held back since the last one.
func (v *Validator) warnInBlockShed(txID string) {
	if suppressed, ok := warnDue(&v.inBlockShedWarnedAt, &v.inBlockShedSuppressed); ok {
		v.logger.Warnf("[Validate][%s] block-assembly queue full on a block-context handoff; accepted locked without a template entry, not unwound (%d more since the last warning)",
			txID, suppressed)
	}
}

// observeQueueStats feeds the held-limit gate a reading taken by the Kafka backpressure controller.
func (v *Validator) observeQueueStats(stats blockassembly.QueueStats) {
	v.heldGate.observe(stats)
}

// shedAtHeldLimit reports whether a transaction is shed before any UTXO-store write because block
// assembly already holds as many transactions in memory as its limit allows. It covers the steady
// state at the limit, where every ingest transaction would otherwise be spent, created, refused
// and unwound. It runs after the parent reads and the script validation, so a transaction that
// fails those keeps its invalid verdict at the limit. A verdict decided in the spend or create, such
// as a double spend, a frozen or immature output or a conflicting create, is deferred at the limit:
// the caller gets the retryable held shed, and the rejected-transaction topic is not published. A
// transaction the store already holds is not shed, so a resubmit keeps its idempotent success. A
// block transaction is never shed here, because block assembly does not refuse it for that limit.
// The view is the heldLimitGate poll, so it can lag: a transaction that crosses the limit between
// two polls still takes the late shed and the unwind.
//
// The caller counts the shed once, in the Kafka handler. Here an ingest transaction is counted as
// dropped and warned at the bounded rate, as the late shed does.
func (v *Validator) shedAtHeldLimit(ctx context.Context, tx *bt.Tx, txID string, validationOptions *Options) bool {
	if validationOptions.InBlock || !validationOptions.AddTXToBlockAssembly || v.settings.BlockAssembly.Disabled || !v.heldGate.atLimit() {
		return false
	}

	// A transaction the store already holds is not shed. Its resubmit reaches the exists arm
	// and returns idempotent success without any hand-off to block assembly, as it did before
	// the limit existed, so a direct caller is not told to retry a transaction this node has
	// accepted. The read costs one store lookup per ingest transaction at the limit.
	if v.utxoStore.GetMeta(ctx, tx.TxIDChainHash(), &meta.Data{}) == nil {
		return false
	}

	if validationOptions.WaitForBlockAssembly {
		prometheusValidatorShedDroppedTotal.Inc()
		v.warnHeldShedDropped(txID)
	}

	return true
}

// warnHeldShedDropped warns that an ingest transaction was dropped, without a retry, because block
// assembly holds its in-memory limit, which clears only when a block connects. It is logged at
// most once per inBlockShedWarnInterval, with the number dropped since the last warning.
func (v *Validator) warnHeldShedDropped(txID string) {
	if suppressed, ok := warnDue(&v.heldShedWarnedAt, &v.heldShedSuppressed); ok {
		v.logger.Warnf("[Validate][%s] dropping transaction because block assembly holds its in-memory transaction limit, which clears when a block connects or the unmined load ends, so no retry ran; the submitter was already told it was accepted (%d more since the last warning)",
			txID, suppressed)
	}
}

// warnDue reports whether a warning guarded by warnedAt is due, and how many calls were held back
// since the last one. When it is not due the call is counted in suppressed.
func warnDue(warnedAt, suppressed *atomic.Int64) (int64, bool) {
	now := time.Now().UnixNano()

	last := warnedAt.Load()
	if now-last < int64(inBlockShedWarnInterval) || !warnedAt.CompareAndSwap(last, now) {
		suppressed.Add(1)

		return 0, false
	}

	return suppressed.Swap(0), true
}

// precheckTransaction runs the checks validateInternal makes before it reads any
// parent: it rejects a coinbase, guards the below-checkpoint outpoint-only mode,
// and checks finality. CheckExtendedTransaction runs the same checks, so the two
// entry points cannot drift.
func (v *Validator) precheckTransaction(tx *bt.Tx, txID string, blockHeight uint32, blockState utxo.BlockState, validationOptions *Options) error {
	// Reject coinbase first, matching bitcoin-sv CheckRegularTransaction
	// (src/validation.cpp:601-603) which short-circuits before any contextual
	// (finality / MTP) check.
	if tx.IsCoinbase() {
		return errors.NewProcessingError("[Validate][%s] coinbase transactions are not supported", txID)
	}

	if validationOptions.OutpointOnlySpend && !validationOptions.SkipScriptValidation {
		return errors.NewProcessingError("[Validate][%s] OutpointOnlySpend requires SkipScriptValidation", txID)
	}

	// Defence-in-depth: OutpointOnlySpend is only ever legitimate at or below the
	// highest hardcoded checkpoint (the callers gate on this). Reject it above the
	// checkpoint independently of the caller so a buggy or misconfigured caller
	// cannot spend-by-outpoint (hash check off, BIP68 skipped) on a steady-state
	// block. Mirrors the blockvalidation I4 guard; uses the same single-source
	// HighestCheckpointHeight so the bound cannot drift.
	if validationOptions.OutpointOnlySpend && blockHeight > blockchain.HighestCheckpointHeight(v.settings.ChainCfgParams.Checkpoints) {
		return errors.NewProcessingError("[Validate][%s] OutpointOnlySpend must not be used above the highest checkpoint (height %d)", txID, blockHeight)
	}

	// The guard above bounds the height the CALLER asserted; an attacker simply asserts a low
	// one. This bounds the height the NODE'S OWN CHAIN has reached. It is a TIP-derived bound,
	// not a proof that validation has replayed through that height: GetBlockState reads the UTXO
	// store snapshot, which production initialises from blockchainClient.GetBestHeightAndTime and
	// refreshes on each Block notification (stores/utxo/factory/utxo.go). It holds because legacy
	// netsync validates block H's transactions inside prepareSubtrees BEFORE the block is added,
	// and blockHandler consumes blockQueue on a single goroutine, so the tip cannot reach H while
	// H is validating. Same `>` boundary as above, so the block AT checkpoint height C (tip C-1)
	// still qualifies. A lagging snapshot is fail-open (more permissive, never a false rejection);
	// a tip genuinely past the checkpoint while below-checkpoint work is in flight is a genuine
	// rejection whose remedy is to turn the fast path off
	// (blockvalidation_outpoint_only_below_checkpoint=false), which is also the default. A store
	// that nets below the checkpoint (utxoset) has no such switch: it takes those blocks only
	// through the fast path, whatever the setting says (model.OutpointOnlyEligible), so there the
	// rejection points at a fault to investigate, not a setting to change.
	// The condition is `>`, mirroring the caller-asserted guard immediately above it, so it also
	// admits a tip exactly at the highest checkpoint — a case for which the paragraph above claims
	// no legitimate producer.
	// Issue 4840, finding B-022.
	if validationOptions.OutpointOnlySpend && blockState.Height > blockchain.HighestCheckpointHeight(v.settings.ChainCfgParams.Checkpoints) {
		return errors.NewProcessingError("[Validate][%s] OutpointOnlySpend must not be used once the node's chain tip is past the highest checkpoint (tip height %d)", txID, blockState.Height)
	}

	// Fail closed on a store that does not support the fast path: OutpointOnlySpend
	// relies on SkipUTXOHashCheck / SkipExtendedInputs, which such a store ignores —
	// it would then derive the UTXO hash from absent parent data and hard-error on the
	// un-decorated inputs, stalling IBD. Ask the store directly (the capability lives on
	// the store, not a settings scheme guess) so a misconfigured caller cannot reach an
	// unsupported store on the fast path.
	if validationOptions.OutpointOnlySpend && !utxo.OutpointOnlySpendReady(v.utxoStore) {
		return errors.NewProcessingError("[Validate][%s] OutpointOnlySpend requires a UTXO store that supports it", txID)
	}

	comparisonTime, skipFinality, finalityErr := selectFinalityComparisonTime(validationOptions, blockHeight, uint32(v.settings.ChainCfgParams.CSVHeight), blockState)
	if finalityErr != nil {
		return finalityErr
	}

	if !skipFinality {
		// this function should be moved into go-bt
		if err := util.IsTransactionFinal(tx, blockHeight, comparisonTime); err != nil {
			return errors.NewUtxoNonFinalError("[Validate][%s] transaction is not final", txID, err)
		}
	}

	return nil
}

// unlockLockedTxOnExit is the single point that releases a tx's two-phase-commit
// Locked flag on the way out of validateInternal. It is deferred immediately
// after the tx has been durably persisted with its inputs spent (see
// validateInternal), so the release lives in one place rather than only on the
// tail of the happy path.
//
// It releases the lock ONLY when validateInternal is returning success. The 2PC
// invariant is that a tx is unlocked after it has reached block assembly, never
// before (docs/topics/features/two_phase_commit.md). On the error paths between
// persistence and the end of the function - building tx inpoints, or
// sendToBlockAssembler failing - the tx is persisted and spent but is NOT in
// block assembly, so unlocking it here would let a child spending it validate
// and enter this node's mining template without its parent, producing a block
// other implementations reject.
//
// Staying locked is the documented safe failure mode ("money temporarily can't
// be spent") and it is normally self-healing, in the right order: the block
// assembler's unmined-transaction loader adds such a tx to the subtree processor
// and only then clears its Locked flag (see BlockAssembler.loadUnminedTransactions).
// One exception: under the default OnRestartValidateParentChain /
// OnRestartRemoveInvalidParentChainTxs settings, a transaction that gets filtered
// out of the parent-chain validation during a block-assembly restart is
// unconditionally unlocked as part of the same batch even though it was never
// re-added - this is pre-existing block-assembly behaviour, not introduced here.
//
// It does not reverse the spend: spend rollback only applies before persistence
// (see spendAndCreateInUtxoStore) - once the tx is durably created it is valid
// and its spends must stand.
//
// On the success path, if the unlock itself fails, err is set to the unlock error.
// That error is the typed errors.ErrTxUnlockFailed, and it means ACCEPTED, STILL
// LOCKED - the spend, the record and the delivery to block assembly all succeeded.
// Callers do act on it, by code rather than by trusting a nil error: propagation,
// the RPC submit path, this package's own Kafka intake, legacy sync and subtree
// validation all branch on it (see ErrTxUnlockFailed in errors/Error_types.go), and
// subtree validation retries the unlock (unlockAcceptedTransactions in
// services/subtreevalidation/SubtreeValidation.go). A caller must therefore not
// reduce a non-nil error here to "rejected" without checking the code first. If
// every retry fails, the recovery path is the self-healing loadUnminedTransactions
// route described above (see docs/topics/features/two_phase_commit.md); the signal
// to watch is the teranode_validator_unlock_failed counter.
//
// shedInBlock is true only on the in-block shed, which chose to keep the record Locked outside
// the template and already warned at a bounded rate. Any other exit without delivery is warned
// about here, whatever *err holds, so a panic that a caller recovers leaves a log line too.
//
// The unlock decision is gated on delivered, not on *err being nil. delivered only
// becomes true once sendToBlockAssembler has actually returned successfully, so it
// stays false across a panic unwinding from anywhere in that window - unlike *err,
// which is nil for the entire window regardless of whether delivery happened. Using
// *err as the proxy would unlock a tx that was never delivered to block assembly if
// something panicked in that narrow window, which is the exact state this function
// exists to prevent.
func (v *Validator) unlockLockedTxOnExit(ctx context.Context, tx *bt.Tx, txID string, txMetaData *meta.Data, err *error, delivered *bool, shedInBlock *bool) {
	if txMetaData == nil || !txMetaData.Locked {
		return
	}

	// Not delivered to block assembly - leave it locked for the unmined-transaction
	// loader to heal. This covers both ordinary error returns and a panic unwinding
	// through the window between entering the addToBlockAssembly block and
	// sendToBlockAssembler returning. The in-block shed already warned at a bounded
	// rate, so it is not warned about again here.
	if delivered == nil || !*delivered {
		if shedInBlock == nil || !*shedInBlock {
			v.logger.Warnf("[Validate][%s] tx stays locked, it was not delivered to block assembly", txID)
		}

		return
	}

	// Defensive: delivered is true but an error was still recorded. This should not
	// happen given the current control flow (every return path after delivery sets
	// no error), but keep it locked rather than trust an inconsistent state.
	if *err != nil {
		v.logger.Warnf("[Validate][%s] tx stays locked despite being delivered, due to a later error: %v", txID, *err)

		return
	}

	if unlockErr := v.twoPhaseCommitTransaction(ctx, tx, txID); unlockErr != nil {
		v.logger.Warnf("[Validate][%s] error during two phase commit, transaction will be marked as spendable on next block: %v", txID, unlockErr)

		*err = unlockErr

		return
	}

	txMetaData.Locked = false
}

// getTransactionInputBlockHeights returns the block heights for each input of the transaction and,
// with lane positions on (utxostore_laneMigration shadow), the lane position of each distinct
// parent in TxInpoints parent order, taken from the same parent reads. A parent the reads give no
// position for is zero there. Under strict lane input it also returns those positions for the
// parents still unmined on the longest chain, zero for the others, or nil when there is none.
func (v *Validator) getTransactionInputBlockHeightsAndExtendTx(ctx context.Context, tx *bt.Tx, txID string, validationOptions *Options) ([]uint32, []uint64, []uint64, bool, error) {
	ctx, span, endSpan := tracing.Tracer("validator").Start(ctx, "getTransactionInputBlockHeightsAndExtendTx",
		tracing.WithHistogram(getTransactionInputBlockHeights),
	)
	defer endSpan()

	var inputLanes, unminedLanes []uint64
	if v.laneShadow() {
		inputLanes = make([]uint64, len(tx.Inputs))

		if v.laneStrict() {
			unminedLanes = make([]uint64, len(tx.Inputs))
		}
	}

	// get the utxo heights for each input
	utxoHeights, allParentsMissing, err := v.resolveParentOutputs(ctx, tx, txID, validationOptions.PrefetchedOutputs, inputLanes, unminedLanes, validationOptions.CandidateParent)
	if err != nil {
		span.RecordError(err)
		return nil, nil, nil, allParentsMissing, err
	}

	var unminedParentLanes []uint64
	if slices.ContainsFunc(unminedLanes, func(position uint64) bool { return position != lane.None }) {
		unminedParentLanes = utxo.ParentLanePositions(tx, unminedLanes)
	}

	return utxoHeights, utxo.ParentLanePositions(tx, inputLanes), unminedParentLanes, false, nil
}

// laneShadow reports whether lane positions are on (utxostore_laneMigration shadow or later): the
// validator then reads its parents' lane positions and publishes them in the transaction's
// metadata. Nothing acts on them yet.
func (v *Validator) laneShadow() bool {
	return v.settings != nil && v.settings.UtxoStore.LaneMigration.Stamps()
}

// existingTxMeta reads the metadata of a transaction whose create found it already stored. With
// lane positions on it reads the stored record's own lane position in the same read, the position
// that won, so the txmeta entry names it and never the position this attempt proposed and burnt.
// Under strict lane input a record without a valid position is refused.
func (v *Validator) existingTxMeta(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error) {
	getMeta := func(ctx context.Context) (*meta.Data, error) {
		data := &meta.Data{}
		if err := v.utxoStore.GetMeta(ctx, hash, data); err != nil {
			return nil, errors.NewProcessingError("failed to get tx meta data from store", err)
		}

		return data, nil
	}

	if !v.laneShadow() {
		return getMeta(ctx)
	}

	// The caller may hold the transaction's lock on a context that is never cancelled, and this read
	// can wait in the store's batcher, so it is bounded like existingLanePosition's.
	readCtx, cancel := v.lockedReadContext(ctx)
	defer cancel()

	data, err := v.utxoStore.Get(readCtx, hash, existingTxMetaFields...)

	noRecord := err == nil && data == nil
	if noRecord {
		err = errors.NewProcessingError("the store returned no record for existing transaction %s", hash)
	}

	if err != nil {
		if !v.laneStrict() {
			// Before strict input the position is lane metadata only, so the answer stands without it,
			// read as it was before lane positions.
			v.logger.Warnf("[Validate][%s] answering with the stored record without its lane position, whose read failed: %v", hash, err)

			// Bounded afresh, for the same lock as the read before it.
			metaCtx, metaCancel := v.lockedReadContext(ctx)
			defer metaCancel()

			return getMeta(metaCtx)
		}

		if noRecord {
			// Counted as existingLanePosition counts it: no record confirms the position.
			lane.CountStrictRefusal("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing, 1)
		}

		return nil, errors.NewProcessingError("failed to get tx meta data from store", err)
	}

	if err = v.strictExistingPosition(hash, data.LanePosition); err != nil {
		return nil, err
	}

	return data, nil
}

// rolledForwardTxMeta is the metadata of a record the store rolled forward in this call, built
// from the transaction when the record cannot be read. Locked is true, as on the record: the
// roll-forward leaves it locked, and the hand-off unlocks it as for a record this call created.
// Tx and SizeInBytes are computed from the transaction and are exact. The rest can differ from
// the record:
//
//   - LanePosition is unset, and it leaves this process. At lane shadow block assembly is handed
//     0, and under strict lane input the txmeta send refuses and counts the entry, both as for a
//     record created without one. The position is in the record; this call could not read it.
//
//   - Fee goes to block assembly and into the txmeta entry. It is computed from the transaction,
//     or is 0 when the caller is outpoint-only, which has no extended inputs to compute it from.
//     The record holds the fee of the attempt that created it, so the two differ when only one of
//     that attempt and this caller was outpoint-only. A caller that is not outpoint-only and
//     hands a transaction without extended inputs gets an error.
//
//   - BlockIDs is empty and UnminedSince is 0, because the mined state was not read. Neither goes
//     to block assembly or into the txmeta entry.
func rolledForwardTxMeta(tx *bt.Tx, validationOptions *Options) (*meta.Data, error) {
	fromTx := util.TxMetaDataFromTx
	if validationOptions.OutpointOnlySpend {
		fromTx = util.TxMetaDataFromTxNoFee
	}

	data, err := fromTx(tx)
	if err != nil {
		return nil, err
	}

	data.Locked = true

	return data, nil
}

// lockedReadContext bounds a store read by the store's per-operation timeout, or 5 s when it is unset.
func (v *Validator) lockedReadContext(ctx context.Context) (context.Context, context.CancelFunc) {
	readTimeout := v.settings.UtxoStore.DBTimeout
	if readTimeout <= 0 {
		readTimeout = 5 * time.Second
	}

	return context.WithTimeout(ctx, readTimeout)
}

// existingTxMetaFields is what existingTxMeta reads with lane positions on: utxo.MetaFields and the
// record's own lane position. Unlike utxoset's GetMeta it leaves out ConflictingChildren, which no
// reader of the validator's answer uses.
var existingTxMetaFields = append(slices.Clone(utxo.MetaFields), fields.LanePosition)

// existingLanePosition sets data.LanePosition from the record the store holds for hash, at shadow
// and later, for the paths that answer a submission with a record already stored whose metadata
// came from elsewhere: the resubmission check and the DAH grace. Under strict lane input a record
// that cannot be read, is absent, or has no valid position is refused.
func (v *Validator) existingLanePosition(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	if !v.laneShadow() {
		return nil
	}

	// The resubmission caller holds the transaction's lock on a context that is never cancelled;
	// the DAH grace check runs before that lock, on the caller's context. Either way the read is
	// bounded by the store's per-operation timeout.
	readCtx, cancel := v.lockedReadContext(ctx)
	defer cancel()

	withLane, err := v.utxoStore.Get(readCtx, hash, fields.LanePosition)
	if err != nil {
		if !v.laneStrict() {
			// Before strict input the position is lane metadata only, so the answer stands without it.
			v.logger.Warnf("[Validate][%s] answering with the stored record without its lane position, whose read failed: %v", hash, err)

			return nil
		}

		return err
	}

	if withLane == nil {
		if !v.laneStrict() {
			v.logger.Warnf("[Validate][%s] answering with the stored record without its lane position, whose read returned no record", hash)

			return nil
		}

		// The caller's metadata may carry a position, but not one this read confirmed.
		lane.CountStrictRefusal("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing, 1)

		return errors.NewProcessingError("the store returned no record for existing transaction %s, whose lane position strict lane input requires", hash)
	}

	data.LanePosition = withLane.LanePosition

	return v.strictExistingPosition(hash, data.LanePosition)
}

// strictExistingPosition refuses, under strict lane input, a stored record's own lane position that
// is missing or invalid.
func (v *Validator) strictExistingPosition(hash *chainhash.Hash, position uint64) error {
	if !v.laneStrict() || lane.Valid(position) {
		return nil
	}

	lane.CountStrictRefusal("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing, 1)

	return errors.NewProcessingError("existing transaction %s has no valid lane position (%d), which strict lane input requires", hash, position)
}

// laneStrict reports whether this process refuses lane input without its required positions
// (settings.UtxoStoreSettings.LaneStrict).
func (v *Validator) laneStrict() bool {
	return v.settings != nil && v.settings.UtxoStore.LaneStrict()
}

// twoPhaseCommitTransaction marks the transaction as spendable.
//
// Bounded by validator_twoPhaseCommitTimeout: the context arriving here is detached
// from the caller (see Validate), so without a deadline of its own a wedged store
// would park this goroutine on what is post-acceptance bookkeeping. A timeout costs
// nothing the code does not already handle — the failure arm below is explicit that
// the unlock is recovered by the next block the transaction is mined into.
//
// The bound applies to every caller whose record was created Locked, not only the
// shed path, which is why it is a setting rather than a compiled-in constant.
func (v *Validator) twoPhaseCommitTransaction(ctx context.Context, tx *bt.Tx, txID string) error {
	ctx, span, endSpan := tracing.Tracer("validator").Start(ctx, "twoPhaseCommitTransaction",
		tracing.WithHistogram(prometheusTransaction2PhaseCommit),
	)
	defer endSpan()

	ctx, cancel := context.WithTimeout(ctx, v.twoPhaseCommitTimeout())
	defer cancel()

	// the tx was marked as locked on creation, we have added it successfully to block assembly
	// so we can now mark it as spendable again
	if err := v.utxoStore.SetLocked(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, false); err != nil {
		// this is not a fatal error, since the transaction will we marked as spendable on the next block it's mined into
		prometheusValidatorUnlockFailed.Inc()

		err = errors.NewTxUnlockFailedError("[Validate][%s] error marking tx as spendable", txID, err)
		span.RecordError(err)

		return err
	}

	return nil
}

// dahEvictedParentGrace reports whether an ingest missing-parent failure can be
// absorbed because the transaction itself is already mined on the CURRENT chain.
// The caller invokes it only when every parent is absent from the UTXO store,
// which is what DAH eviction or a lost partition leaves behind.
//
// The grace needs all of these:
//   - a blockchain client (without one it denies before any store read);
//   - a stored record for this txid with a BlockID other than 0 (see
//     nonGenesisBlockIDs);
//   - at least one of those blocks on the current chain (a block that lost a
//     reorg keeps its stale ID; only invalidated blocks get BlockIDs cleared);
//   - the record is not conflicting, not locked and not creating;
//   - either the record lists exactly this tx's outpoints (see
//     recordSpendsTxInputs), or it lists none and names a block at the height it
//     gives that block (see recordNamesBlockAtItsHeight). UTXO-set snapshot
//     records from cmd/seeder and cmd/seedimport list no outpoints. cmd/seeder's
//     block is id 0. A cmd/seedimport record passes only for a tx mined in the
//     seed block itself, where the record is true; below it, the seed block is
//     not at the height the record gives.
//
// A bless returns the stored record and writes nothing. The txid commits to the
// whole transaction, so the record is for these exact bytes. Scripts are not
// re-run and spends are not recorded: every parent is absent, so there is no
// record to spend against.
//
// BlockIDs do not prove that the spends were recorded, and the stores do not
// enforce that DAH eviction leaves only fully spent parents. A quick-validate
// wave-1 record is created before its spends and can carry BlockIDs with no
// spends behind it, and a conflicting record can be DAH-evicted with unspent
// outputs. The grace accepts this: with every parent absent, this node holds no
// output the tx could double-spend, and the record claims a block on the current
// chain.
//
// The stores' own not-found-parent check (resolveSpendCompletions and its SQL
// and Pebble mirrors) needs only that the record exists. It is looser than this
// grace, not a precedent for it; issue 2252 tracks it.
//
// Finality runs earlier in precheckTransaction. Coinbase maturity is not
// rechecked, because the tx is mined at or below the tip and maturity only grows
// with height.
//
// A nil record and nil error deny the grace, as does a clean not-found of the
// child. A store or blockchain fault returns an error with a node-fault class
// (STORAGE_ERROR, SERVICE_UNAVAILABLE). The caller wraps it in ErrTxMissingParent,
// so consumers that defer on missing parent still do, and the RPC layer does not
// report it as a verdict on the transaction. A done ctx is the caller giving up,
// not a fault: it denies the grace.
func (v *Validator) dahEvictedParentGrace(ctx context.Context, tx *bt.Tx, txID string) (*meta.Data, error) {
	if v.blockchainClient == nil {
		return nil, nil
	}

	txMetaData := &meta.Data{}
	if metaErr := v.utxoStore.GetMeta(ctx, tx.TxIDChainHash(), txMetaData); metaErr != nil {
		if ctx.Err() != nil || errors.Is(metaErr, errors.ErrTxNotFound) {
			return nil, nil
		}

		prometheusValidatorDAHGraceFault.WithLabelValues("meta_read").Inc()

		return nil, errors.NewStorageError("[Validate][%s] DAH-evicted-parent grace: meta read failed (degraded store?)", txID, metaErr)
	}

	minedBlockIDs := nonGenesisBlockIDs(txMetaData.BlockIDs)

	// A record with no inpoints is checked against the chain below instead. A record
	// with heights that do not pair up with its block ids cannot be.
	listsInputs := len(txMetaData.TxInpoints.ParentTxHashes) > 0

	// At utxostore_laneMigration lanes the mined write has stopped, so a record mined since the
	// switch lists no block: one that lists its inputs is judged by its own lane position on the main
	// chain's rows instead. A record with no inpoints, a snapshot import, is judged by its block list
	// as before.
	byLanes := listsInputs && v.stopsMinedWrites()

	if (len(minedBlockIDs) == 0 && !byLanes) || txMetaData.Conflicting || txMetaData.Locked || txMetaData.Creating {
		return nil, nil
	}

	if listsInputs && !recordSpendsTxInputs(txMetaData, tx) {
		return nil, nil
	}

	if !listsInputs && len(txMetaData.BlockHeights) != len(txMetaData.BlockIDs) {
		return nil, nil
	}

	onCurrentChain, chainErr := v.graceOnCurrentChain(ctx, tx.TxIDChainHash(), txMetaData, minedBlockIDs, byLanes)
	if chainErr != nil {
		if ctx.Err() != nil {
			return nil, nil
		}

		prometheusValidatorDAHGraceFault.WithLabelValues("chain_check").Inc()

		return nil, errors.NewServiceUnavailableError("[Validate][%s] DAH-evicted-parent grace: current-chain check failed", txID, chainErr)
	}

	if !onCurrentChain {
		return nil, nil
	}

	if !listsInputs {
		atItsHeight, heightErr := v.recordNamesBlockAtItsHeight(ctx, txMetaData)
		if heightErr != nil {
			if ctx.Err() != nil {
				return nil, nil
			}

			prometheusValidatorDAHGraceFault.WithLabelValues("height_check").Inc()

			return nil, errors.NewServiceUnavailableError("[Validate][%s] DAH-evicted-parent grace: block height check failed", txID, heightErr)
		}

		if !atItsHeight {
			return nil, nil
		}
	}

	prometheusValidatorDAHGraceBlessed.Inc()
	v.logger.Debugf("[Validate][%s] all parents absent, tx mined on current chain and not conflicting/locked/creating, assuming blessed (BlockIDs=%v)", txID, txMetaData.BlockIDs)

	return txMetaData, nil
}

// graceOnCurrentChain reports whether the grace's record is mined on the current chain: by its block
// list, or failing that, byLanes, by its own lane position on the main chain's rows. A position the
// lane index cannot judge is an error, so the grace is retried rather than denied. A main-chain block
// whose mined step has not inserted its rows yet reads not mined, as its block is not in the list
// before its mined write lands.
func (v *Validator) graceOnCurrentChain(ctx context.Context, hash *chainhash.Hash, record *meta.Data, minedBlockIDs []uint32, byLanes bool) (bool, error) {
	if len(minedBlockIDs) > 0 || !byLanes {
		onChain, err := v.blockchainClient.CheckBlockIsInCurrentChain(ctx, minedBlockIDs)
		if err != nil || onChain || !byLanes {
			return onChain, err
		}
	}

	pos, err := v.lanePosition(ctx, hash, record)
	if err != nil {
		return false, err
	}

	// The chain of the best block now, as the block list check asks, not the follower's main chain,
	// which trails a reorg until it publishes.
	best, _, err := v.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return false, err
	}

	p := lanereader.Current().PlaceOnChain(ctx, *best.Hash(), pos)
	if p.Unjudged != "" {
		return false, errors.NewServiceUnavailableError("the lane index cannot say whether %s is mined (%s)", hash, p.Unjudged)
	}

	return p.Mined, nil
}

// lanePosition is the stored record of hash's own lane position, read from the store when record
// does not carry it.
func (v *Validator) lanePosition(ctx context.Context, hash *chainhash.Hash, record *meta.Data) (uint64, error) {
	if record.LanePosition != 0 {
		return record.LanePosition, nil
	}

	stored, err := v.utxoStore.Get(ctx, hash, fields.LanePosition)
	if err != nil {
		return 0, err
	}

	return stored.LanePosition, nil
}

// lanePlacement is where the main chain mined the stored record of hash, by its own lane position
// (lanereader.Reader.PlaceOnMain).
func (v *Validator) lanePlacement(ctx context.Context, hash *chainhash.Hash, record *meta.Data) (lanereader.Placement, error) {
	pos, err := v.lanePosition(ctx, hash, record)
	if err != nil {
		return lanereader.Placement{}, err
	}

	return lanereader.Current().PlaceOnMain(pos), nil
}

// lockedUnmined reports whether the stored record of hash is locked, not conflicting, and not mined:
// by its block list, or at lanes by its own lane position on the main chain's rows, since the mined
// write has stopped there. A record the lane index cannot judge, or whose position read fails, counts
// as unmined and is logged, the answer that leads shed recovery to a reset. Its block list does not
// settle it: at lanes a list can be stale.
func (v *Validator) lockedUnmined(ctx context.Context, hash *chainhash.Hash, record *meta.Data) bool {
	if !record.Locked || record.Conflicting {
		return false
	}

	if !v.stopsMinedWrites() {
		return len(record.BlockIDs) == 0
	}

	p, err := v.lanePlacement(ctx, hash, record)
	if err != nil {
		v.logger.Warnf("[Validator][%s] reading the lane position of a locked record failed; counting it as unmined: %v", hash, err)

		return true
	}

	if p.Unjudged != "" {
		v.logger.Warnf("[Validator][%s] the lane index cannot judge a locked record (%s); counting it as unmined", hash, p.Unjudged)

		return true
	}

	return !p.Mined
}

// recordSpendsTxInputs reports whether the stored record lists exactly the
// outpoints this tx spends. A record built from a UTXO-set snapshot (cmd/seeder,
// cmd/seedimport) stores outputs only, so it has no inpoints: it carries a block
// id without ever having been created from these inputs.
func recordSpendsTxInputs(record *meta.Data, tx *bt.Tx) bool {
	stored := record.TxInpoints.GetTxInpoints()
	if len(stored) != len(tx.Inputs) {
		return false
	}

	remaining := make(map[subtree.Inpoint]int, len(stored))
	for _, inpoint := range stored {
		remaining[inpoint]++
	}

	for _, input := range tx.Inputs {
		inpoint := subtree.Inpoint{Hash: *input.PreviousTxIDChainHash(), Index: input.PreviousTxOutIndex}
		if remaining[inpoint] == 0 {
			return false
		}

		remaining[inpoint]--
	}

	return true
}

// recordNamesBlockAtItsHeight reports whether one of the record's blocks is the
// current chain's block at the height the record gives it. It is the check for a
// record that lists no inpoints, which is one of two things:
//   - a mined tx whose store no longer holds its inputs. utxoset answers a tx from
//     its live UTXOs once its containment row is gone, with the block id and
//     height the stamp wrote, and its block path never stores inputs at all;
//   - a UTXO-set snapshot record. cmd/seeder files it under block id 0, which the
//     caller has already dropped. cmd/seedimport files it under the seed block's
//     id with the height the tx was mined at, so the pair only matches for a tx
//     mined in the seed block itself, and that record is then true.
//
// The txid commits to the inputs, so a record found under this txid that names a
// block at its own height describes these inputs.
func (v *Validator) recordNamesBlockAtItsHeight(ctx context.Context, record *meta.Data) (bool, error) {
	for i, id := range record.BlockIDs {
		if id == 0 {
			continue
		}

		height := record.BlockHeights[i]

		_, metas, err := v.blockchainClient.GetBlockHeadersByHeight(ctx, height, height)
		if err != nil {
			return false, err
		}

		for _, m := range metas {
			if m != nil && m.ID == id && m.Height == height {
				return true, nil
			}
		}
	}

	return false, nil
}

// nonGenesisBlockIDs drops block id 0. Genesis holds id 0 and is on every chain,
// and its only transaction has no inputs, so id 0 on a record with inputs is the
// seeder's placeholder (cmd/seeder), not evidence of a block.
func nonGenesisBlockIDs(blockIDs []uint32) []uint32 {
	ids := make([]uint32, 0, len(blockIDs))

	for _, id := range blockIDs {
		if id != 0 {
			ids = append(ids, id)
		}
	}

	return ids
}

// getUtxoBlockHeightsAndExtendTx returns the block height of each input's parent
// and extends every input from the parent's stored output. prefetched, when
// non-nil, supplies answers already read in bulk; those outpoints are not read
// again (see Options.PrefetchedOutputs). Every other input is resolved with one
// ParentOutputsForValidation call for the whole transaction.
//
// Heights: a parent with recorded blocks gives the lowest recorded height; a
// parent with none gives the unconfirmedParentHeight sentinel, which is later
// resolved by Options.UnconfirmedParentsAtCandidateHeight (block-validation paths
// substitute the candidate height before BDK/BIP68 consume the heights) or
// translated at the BDK boundary: MEMPOOL_HEIGHT in consensus (BDK rejects with
// bad-txns-unconfirmed-input-in-block) or the candidate height in policy mode.
//
// Extension is unconditional. The UTXO commitment (util.UTXOHashInto) hashes
// `lockingScript || VarInt(satoshis)` with no script-length prefix, so a shorter
// script paired with a larger value reproduces the same commitment; trusting a
// submitter's extended fields let a forged (OP_TRUE, inflated-value) pair spend a
// genuinely unspendable output and mint coins (GHSA-v76m-6vc7-g7c7). Overwriting
// every input from the store's own outputs closes that.
func (v *Validator) getUtxoBlockHeightsAndExtendTx(ctx context.Context, tx *bt.Tx, txID string, prefetched map[utxo.Outpoint]utxo.ParentOutput) ([]uint32, error) {
	utxoHeights, _, err := v.resolveParentOutputs(ctx, tx, txID, prefetched, nil, nil, nil)

	return utxoHeights, err
}

// resolveParentOutputs is getUtxoBlockHeightsAndExtendTx that also reports
// whether the store found none of the parents. The flag is true only with an
// ErrTxMissingParent error, when every input's answer is ParentOutputTxNotFound.
// A prefetched answer is used exactly as the store's own answer would be, so the
// verdict does not depend on which inputs were prefetched.
//
// inputLanes, when not nil, has one entry per input and receives each input's
// parent's lane position from the same answers. No read is added for it.
// unminedLanes, set only with inputLanes, receives the position of each input's
// parent the store reports unmined on the longest chain (ParentOutput.Unmined).
func (v *Validator) resolveParentOutputs(ctx context.Context, tx *bt.Tx, txID string, prefetched map[utxo.Outpoint]utxo.ParentOutput, inputLanes, unminedLanes []uint64, candidate *chainhash.Hash) ([]uint32, bool, error) {
	utxoHeights := make([]uint32, len(tx.Inputs))
	answers := make([]utxo.ParentOutput, len(tx.Inputs))

	// At lanes one judge of the candidate's chain serves every input, so a failed load is tried once
	// per resolution; it is then dropped from the shared set, and the next validation tries again.
	var judge *lanereader.ParentJudge
	if candidate != nil && v.stopsMinedWrites() {
		judge = v.laneJudge(ctx, *candidate)

		defer func() {
			if judge.LoadFailed() {
				v.dropLaneJudge(*candidate, judge)
			}
		}()
	}

	var (
		storeIdxs []int
		outpoints []utxo.Outpoint
		// The lanes shadow of this check, at shadow only (inputLanes is set only then).
		shadow parentShadow
		// laneRefusal is the first parent read without a valid lane position under strict lane
		// input. It is returned only once every input has resolved without a verdict, so a
		// transaction with an input this resolution finds invalid gets that verdict whatever its
		// input order.
		laneRefusal error
		// laneUnjudged is the first parent whose height the lane index could not give, at lanes. Like
		// laneRefusal it is returned only once every input has resolved without a verdict.
		laneUnjudged error
	)

	for inputIdx, input := range tx.Inputs {
		outpoint := utxo.Outpoint{TxID: *input.PreviousTxIDChainHash(), Vout: input.PreviousTxOutIndex}

		if answer, ok := prefetched[outpoint]; ok {
			answers[inputIdx] = answer

			continue
		}

		storeIdxs = append(storeIdxs, inputIdx)
		outpoints = append(outpoints, outpoint)
	}

	if len(outpoints) > 0 {
		stored, err := v.utxoStore.ParentOutputsForValidation(ctx, outpoints)
		if err != nil {
			return nil, false, errors.NewProcessingError("[Validate][%s] error getting parent outputs", txID, err)
		}

		if len(stored) != len(outpoints) {
			return nil, false, errors.NewProcessingError("[Validate][%s] store returned %d parent outputs for %d outpoints", txID, len(stored), len(outpoints))
		}

		for i, answer := range stored {
			answers[storeIdxs[i]] = answer
		}
	}

	// A read fault outranks every verdict below. Found in input order instead, it
	// would surface as a missing parent whenever an earlier parent is absent.
	for inputIdx, answer := range answers {
		if answer.Err != nil {
			return nil, false, errors.NewProcessingError("[Validate][%s] error getting parent transaction %s", txID, tx.Inputs[inputIdx].PreviousTxIDChainHash(), answer.Err)
		}
	}

	if inputLanes != nil {
		shadow.reader = lanereader.Current()
	}

	for inputIdx, answer := range answers {
		input := tx.Inputs[inputIdx]
		parentTxHash := *input.PreviousTxIDChainHash()

		switch answer.Status {
		case utxo.ParentOutputTxNotFound:
			return nil, everyParentNotFound(answers), errors.NewTxMissingParentError("[Validate][%s] "+missingParentMarker+"%s", txID, parentTxHash)
		case utxo.ParentOutputNoSuchIndex:
			return nil, false, errors.NewTxInvalidError("[Validate][%s] parent transaction %s has no output %d", txID, parentTxHash, input.PreviousTxOutIndex)
		case utxo.ParentOutputMined:
			utxoHeights[inputIdx] = answer.Height
		case utxo.ParentOutputNotMined:
			utxoHeights[inputIdx] = unconfirmedParentHeight
		default:
			return nil, false, errors.NewProcessingError("[Validate][%s] store gave no answer for parent transaction %s", txID, parentTxHash)
		}

		if v.stopsMinedWrites() {
			height, err := v.laneParentHeight(txID, parentTxHash, answer, judge)
			if err != nil && laneUnjudged == nil {
				laneUnjudged = err
			}

			utxoHeights[inputIdx] = height
		}

		input.PreviousTxSatoshis = answer.Satoshis
		input.PreviousTxScript = answer.LockingScript

		if inputLanes != nil {
			if laneRefusal == nil {
				laneRefusal = v.checkParentLanePosition(txID, parentTxHash, answer.LanePosition)
			}

			reader := lanereader.ReaderValidator
			if _, ok := prefetched[utxo.Outpoint{TxID: parentTxHash, Vout: input.PreviousTxOutIndex}]; ok {
				reader = lanereader.ReaderSubtreePrefetch
			}

			inputLanes[inputIdx] = answer.LanePosition

			if unminedLanes != nil && answer.Unmined {
				unminedLanes[inputIdx] = answer.LanePosition
			}

			shadow.compare(reader, parentTxHash, answer.LanePosition, answer.IsCoinbase, answer.Status == utxo.ParentOutputMined, answer.Height)
		}
	}

	if laneUnjudged != nil && laneRefusal == nil {
		return nil, false, laneUnjudged
	}

	return finishParentLanes(utxoHeights, laneRefusal)
}

// stopsMinedWrites reports whether this node runs at utxostore_laneMigration lanes, where the mined
// write has stopped: a record mined since the switch lists no block, and the lane rows answer where it
// was mined.
func (v *Validator) stopsMinedWrites() bool {
	return v.settings != nil && v.settings.UtxoStore.LaneMigration.StopsMinedWrites()
}

// LaneParentHeight is a parent's height at lanes, from the lane rows of the candidate block's chain
// (judge, of its parent's chain) or, with none, as for a mempool transaction, of the main chain, by
// the parent's own lane position. It is the lowest of the record's height and the chain's answer, as
// the record's chain-blind lowest height is at off. A row gives its block's height. A floor answer,
// mined at least the settle depth deep, gives the record's height when it has one (mined before the
// switch), else the index's anchor height: past the last era start (Chronicle) every height from the
// switch to the anchor selects the same script-era flags, so the stand-in is exact for them, and
// BIP68 runs only below Genesis, where a floor answer with no recorded height is an error rather than
// a guess. That refusal tests the anchor height, while BIP68 depends on the candidate's height: a floor
// answer needs a chain that holds the anchor, so the candidate is above it, and a candidate below
// Genesis always has its anchor below Genesis. The test only refuses more than it must, when the anchor
// is below Genesis and the candidate is not. Not mined keeps the record's height; with none, it is
// the unconfirmed sentinel. Not mined while a block of the candidate's chain still holds no rows is an
// error, as block validation's parent check (JudgeParent) refuses it: that block may hold the parent.
// A position the index cannot judge, or a candidate chain it cannot load, is an error, never "not mined". A coinbase outside the
// coinbase lane, created before lanes with its block in its record, keeps the record's answer.
//
// It is the one rule for both block paths: the validator's parent read (resolveParentOutputs) and
// subtree validation's batch path, which reads the same answers itself and checks with
// CheckExtendedTransaction.
func LaneParentHeight(tSettings *settings.Settings, txID string, parent chainhash.Hash, answer utxo.ParentOutput, judge *lanereader.ParentJudge) (uint32, error) {
	recorded := unconfirmedParentHeight
	if answer.Status == utxo.ParentOutputMined {
		recorded = answer.Height
	}

	if lanereader.UnjudgedCoinbase(answer.IsCoinbase, answer.LanePosition) {
		return recorded, nil
	}

	var p lanereader.Placement
	if judge != nil {
		p = judge.Place(answer.LanePosition)
	} else {
		p = lanereader.Current().PlaceOnMain(answer.LanePosition)
	}

	switch {
	case p.Unjudged != "":
		return recorded, errors.NewProcessingError("[Validate][%s] the lane index cannot say whether parent transaction %s is mined (%s)", txID, parent, p.Unjudged)
	case !p.Mined && p.Rowless:
		return recorded, errors.NewProcessingError("[Validate][%s] the lane index cannot say whether parent transaction %s is mined: a block of the chain holds no lane rows yet", txID, parent)
	case !p.Mined:
		return recorded, nil
	case !p.Settled:
		return min(p.Height, recorded), nil
	case recorded != unconfirmedParentHeight:
		return recorded, nil
	case p.AnchorHeight < tSettings.ChainCfgParams.GenesisActivationHeight:
		return recorded, errors.NewProcessingError("[Validate][%s] parent transaction %s is mined below the lane floor at %d, before Genesis, where its exact height is needed and no record holds it", txID, parent, p.AnchorHeight)
	}

	return p.AnchorHeight, nil
}

// laneParentHeight is LaneParentHeight with this validator's settings.
func (v *Validator) laneParentHeight(txID string, parent chainhash.Hash, answer utxo.ParentOutput, judge *lanereader.ParentJudge) (uint32, error) {
	return LaneParentHeight(v.settings, txID, parent, answer, judge)
}

// dropLaneJudge forgets judge, whose load failed, so the next validation against candidate builds a
// new one and tries the load again rather than repeat the failure while the snapshot holds.
func (v *Validator) dropLaneJudge(candidate chainhash.Hash, judge *lanereader.ParentJudge) {
	v.laneJudgesMu.Lock()
	defer v.laneJudgesMu.Unlock()

	if v.laneJudges[candidate] == judge {
		delete(v.laneJudges, candidate)
	}
}

// maxLaneJudges bounds the candidate chains laneJudge keeps for one lane index snapshot.
const maxLaneJudges = 16

// laneJudge is the lane judge of the chain ending at candidate, shared by every validation against
// that candidate while the lane index snapshot stays the same: loading a chain's view walks every
// block the index holds, too costly once per transaction. A new snapshot starts the set again, and a
// judge whose load failed is dropped (dropLaneJudge).
func (v *Validator) laneJudge(ctx context.Context, candidate chainhash.Hash) *lanereader.ParentJudge {
	r := lanereader.Current()
	snap := r.Snapshot()

	v.laneJudgesMu.Lock()
	defer v.laneJudgesMu.Unlock()

	// The map is made here, not at construction, so before the first snapshot (nil, as the zero
	// laneJudgesSnap is) it must be made too.
	if v.laneJudgesSnap != snap || v.laneJudges == nil || len(v.laneJudges) >= maxLaneJudges {
		v.laneJudgesSnap, v.laneJudges = snap, make(map[chainhash.Hash]*lanereader.ParentJudge)
	}

	judge, ok := v.laneJudges[candidate]
	if !ok {
		// The judge outlives this request, so its load must not end with this request's context;
		// the load is bounded on its own (lanereader's prepareTimeout).
		judge = r.ParentJudge(context.WithoutCancel(ctx), candidate)
		v.laneJudges[candidate] = judge
	}

	return judge
}

// finishParentLanes ends a parent resolution in which no input gave a verdict: with the strict lane
// refusal held back for it, counted once, or with the heights.
func finishParentLanes(utxoHeights []uint32, laneRefusal error) ([]uint32, bool, error) {
	if laneRefusal != nil {
		lane.CountStrictRefusal("validator", lane.StrictStoreRead, lane.StrictReasonParentMissing, 1)

		return nil, false, laneRefusal
	}

	return utxoHeights, false, nil
}

// checkParentLanePosition is the refusal, under strict lane input, of a parent read that came back
// without a valid lane position: the child's copy of it would be missing, and no read repairs that.
// It is a processing error, never a verdict on the transaction, so the caller returns it only when
// no input gave a verdict, and it comes before any spend. With lane input not strict a missing
// position is counted where the txmeta goes out, as before.
func (v *Validator) checkParentLanePosition(txID string, parent chainhash.Hash, position uint64) error {
	if lane.Valid(position) || !v.laneStrict() {
		return nil
	}

	return errors.NewProcessingError("[Validate][%s] parent transaction %s has no valid lane position (%d), which strict lane input requires", txID, parent, position)
}

// missingParentMarker precedes the parent's txid in a missing-parent
// rejection's message. MissingParentTxID reads the txid back from there, so the
// two change together.
const missingParentMarker = "error getting parent transaction "

// MissingParentTxID returns the txid of the first parent a missing-parent
// rejection could not find, or "" when err names none. The DAH grace and the
// callers wrap the error, so the whole chain is walked. It reads the message
// rather than error data, because the message is what crosses the gRPC and
// HTTP boundaries to a caller of a remote validator; error data does not, and
// would also change how Error() renders the rejection.
func MissingParentTxID(err error) string {
	var txID string

	errors.Walk(err, func(e *errors.Error) bool {
		if e.Code() != errors.ERR_TX_MISSING_PARENT {
			return true
		}

		_, after, found := strings.Cut(e.Message(), missingParentMarker)
		if !found || len(after) < chainhash.MaxHashStringSize {
			return true
		}

		if _, hashErr := chainhash.NewHashFromStr(after[:chainhash.MaxHashStringSize]); hashErr != nil {
			return true
		}

		txID = after[:chainhash.MaxHashStringSize]

		return false
	})

	return txID
}

func everyParentNotFound(answers []utxo.ParentOutput) bool {
	for _, answer := range answers {
		if answer.Err != nil || answer.Status != utxo.ParentOutputTxNotFound {
			return false
		}
	}

	return true
}

func (v *Validator) TriggerBatcher() {
	// Noop
}

// createCaller names the service a validator create is made for, for the burned lane position
// counter. A caller the options name wins: subtree validation names itself on a peer's subtree,
// which it validates without InBlock. Otherwise a create for a transaction that arrived in a block
// (InBlock) is subtree validation's, since today only subtree validation sets InBlock, and every
// other create is the validator's own, a mempool submission.
func createCaller(validationOptions *Options) utxo.Caller {
	if validationOptions != nil && validationOptions.Caller != utxo.CallerUnknown {
		return validationOptions.Caller
	}

	if validationOptions != nil && validationOptions.InBlock {
		return utxo.CallerSubtreeValidation
	}

	return utxo.CallerValidator
}

// refusedSpendCheckWindow is how long the validator waits before checking the same refused parent
// again: anyone can submit children of a parent, and each check reads every record of it.
const refusedSpendCheckWindow = 30 * time.Second

// retryAfterStuckFlags checks the parents the spends were refused on for stuck flags, and reports
// whether the spend should be tried once more.
func (v *Validator) retryAfterStuckFlags(ctx context.Context, logger ulogger.Logger, validationOptions *Options, spends []*utxo.Spend) bool {
	parents := utxo.RefusedSpendParents(spends)
	if len(parents) == 0 {
		return false
	}

	return v.refusedSpendCheck(validationOptions).Check(ctx, logger, parents)
}

// refusedSpendCheck is the stuck-flag check for a spend the store refused TX_LOCKED or TX_CREATING,
// labelled with the create's caller (utxo.NewRefusedSpendCheck says what each lane migration step
// does).
func (v *Validator) refusedSpendCheck(validationOptions *Options) utxo.RefusedSpendCheck {
	if v.settings == nil {
		return utxo.RefusedSpendCheck{}
	}

	check := utxo.NewRefusedSpendCheck(v.utxoStore, v.settings.UtxoStore.LaneMigration, v.blockchainClient, lanereader.Current(), createCaller(validationOptions).String())
	// At lanes a block's transactions are checked every time, since a check skipped there would fail
	// the block although another transaction's check cleared the parent. At shadow and rows a check
	// clears nothing and the spend is not retried, so the window holds for them too. InBlock is set by
	// subtree validation over the gRPC API, which trusts its callers' flags (security_level_grpc).
	if !validationOptions.InBlock || !check.Clears() {
		check.Recent = v.stuckFlagChecks
	}
	if v.stuckFlagJudge != nil && check.Active() {
		check.Judge = v.stuckFlagJudge
	}

	return check
}

// CreateInUtxoStore stores transaction metadata in the UTXO store without
// spending any inputs (SpendAndCreate with WithCreateOnly).
// Returns transaction metadata and error if storage fails.
// Extra create options (e.g. utxo.WithSkipExtendedInputs) may be passed via extraOpts
// for specialised call sites; the zero-arg call is byte-identical to the original.
func (v *Validator) CreateInUtxoStore(ctx context.Context, tx *bt.Tx, blockHeight uint32, markAsConflicting bool,
	markAsLocked bool, extraOpts ...utxo.CreateOption) (*meta.Data, error) {
	ctx, _, deferFn := tracing.Tracer("validator").Start(ctx, "storeTxInUtxoMap",
		tracing.WithHistogram(prometheusValidatorSetTxMeta),
	)
	defer deferFn()

	createOptions := []utxo.CreateOption{
		utxo.WithCreateOnly(),
		utxo.WithConflicting(markAsConflicting),
	}

	if markAsLocked {
		createOptions = append(createOptions, utxo.WithLocked(true))
	}

	createOptions = append(createOptions, extraOpts...)

	txMetaData, _, err := v.utxoStore.SpendAndCreate(ctx, tx, blockHeight, createOptions...)
	if err != nil {
		return nil, err
	}

	return txMetaData, nil
}

// sendTxMetaToKafka publishes data on the txmeta topic. parentLanes is the lane position of each
// distinct parent in TxInpoints parent order, nil when the caller read none. noRecord is set when
// the caller created no record for the transaction (SkipUtxoCreation), so data has no own position.
func (v *Validator) sendTxMetaToKafka(data *meta.Data, txHash *chainhash.Hash, parentLanes []uint64, noRecord bool) error {
	startKafka := time.Now()

	metaBytes, action, err := v.txMetaPayload(data, parentLanes, noRecord)
	if err != nil {
		return errors.NewProcessingError("error serializing tx meta data for tx %s", txHash.String(), err)
	}

	// Strict lane input skipped an entry this caller cannot carry positions for; it is counted.
	if metaBytes == nil {
		return nil
	}

	if len(metaBytes) > 2048 {
		v.logger.Warnf("stored tx meta maybe too big for txmeta cache, size: %d, parent hash count: %d", len(metaBytes), len(data.TxInpoints.ParentTxHashes))
	}

	// Use batcher if available, otherwise send directly
	if v.txmetaKafkaBatcher != nil {
		v.txmetaKafkaBatcher.Put(&txmetaBatchItem{
			hash:      txHash,
			metaBytes: metaBytes,
			isDelete:  false,
			action:    action,
		})
	} else {
		// Fallback: send single item as batch format for consistency.
		item := &txmetaBatchItem{
			hash:      txHash,
			metaBytes: metaBytes,
			isDelete:  false,
			action:    action,
		}
		if v.settings.Validator.TxMetaWireFormat == "v2" {
			v.sendTxMetaBatchV2([]*txmetaBatchItem{item})
		} else {
			value := serializeTxMetaBatch([]*txmetaBatchItem{item})
			// Hash key spreads single-item fallback messages evenly across partitions
			// instead of bunching on franz-go's StickyKeyPartitioner default for nil keys.
			v.txmetaKafkaProducerClient.Publish(&kafka.Message{
				Key:   txHash[:],
				Value: value,
			})
		}
	}

	prometheusValidatorSendToBlockValidationKafka.Observe(float64(time.Since(startKafka).Microseconds()) / 1_000_000)

	return nil
}

// txMetaPayload is the content of data's txmeta entry and its wire action. With lane positions on
// it is the lane metadata encoding (WireActionADDLane), carrying the transaction's own lane
// position and its parents', when every one of them is a valid position. When only the own
// position is valid, as for a transaction spending an output created before lane positions were
// on, it is MetaBytes followed by the own position (WireActionADDOwn), which subtree validation
// caches as it is and reads when it builds the subtree's lane bitmaps. Otherwise, and always with
// lane positions off, it is MetaBytes (WireActionADD). At shadow before the historical conversion
// finishes, an entry that goes without the parents' positions is counted with the reason and sent.
// Under strict lane input it is not sent: skipped with no payload and no error when the caller read
// no parent positions (parentLanes nil) or created no record (noRecord), refused with an error
// otherwise.
func (v *Validator) txMetaPayload(data *meta.Data, parentLanes []uint64, noRecord bool) ([]byte, byte, error) {
	if !v.laneShadow() {
		b, err := data.MetaBytes()
		return b, txmetacache.WireActionADD, err
	}

	reason := laneTxMetaMiss(data, parentLanes)
	if reason == "" {
		b, err := data.LaneMetaBytesInto(nil, parentLanes)
		if err == nil {
			txmetacache.CountLaneTxMetaSent("", false)
			return b, txmetacache.WireActionADDLane, nil
		}

		reason = txmetacache.LaneMissEncode
	}

	// Under strict lane input only the lane encoding goes out. The entry is not sent, so a
	// consumer that needs this transaction reads it from the store, which must answer with its
	// position. A caller that read no parent positions (a below-checkpoint outpoint-only spend on
	// the SQL store, whose spends answer none) or
	// created no record (SkipUtxoCreation) cannot send
	// one by design: that entry is skipped and counted, with no payload and no error. Any other
	// refusal, such as a created record with no own position or parent positions that do not
	// match the parents, is a fault and returned.
	if v.laneStrict() {
		switch {
		case reason == txmetacache.LaneMissParentsNotRead && parentLanes == nil:
			lane.CountStrictRefusal("validator", lane.StrictTxMetaSent, lane.StrictReasonParentsNotRead, 1)

			return nil, 0, nil
		case reason == txmetacache.LaneMissOwn && noRecord:
			lane.CountStrictRefusal("validator", lane.StrictTxMetaSent, lane.StrictReasonOwnMissing, 1)

			return nil, 0, nil
		case reason == txmetacache.LaneMissOwn:
			lane.CountStrictRefusal("validator", lane.StrictTxMetaSent, lane.StrictReasonOwnMissing, 1)
		case reason == txmetacache.LaneMissEncode:
			lane.CountStrictRefusal("validator", lane.StrictTxMetaSent, lane.StrictReasonMalformed, 1)
		default:
			lane.CountStrictRefusal("validator", lane.StrictTxMetaSent, lane.StrictReasonParentMissing, 1)
		}

		return nil, 0, errors.NewProcessingError("txmeta without every lane position (%s) is not sent under strict lane input", reason)
	}

	if lane.Valid(data.LanePosition) {
		txmetacache.CountLaneTxMetaSent(reason, true)

		b, err := data.CacheBytesInto(nil)

		return b, txmetacache.WireActionADDOwn, err
	}

	txmetacache.CountLaneTxMetaSent(reason, false)

	b, err := data.MetaBytes()

	return b, txmetacache.WireActionADD, err
}

// laneTxMetaMiss is why data's txmeta cannot carry lane positions, or "" when it can.
func laneTxMetaMiss(data *meta.Data, parentLanes []uint64) string {
	if !lane.Valid(data.LanePosition) {
		return txmetacache.LaneMissOwn
	}

	// A record with no parents, such as a coinbase, needs none, and parentLanePositions gives none.
	if len(parentLanes) != len(data.TxInpoints.ParentTxHashes) {
		return txmetacache.LaneMissParentsNotRead
	}

	for _, position := range parentLanes {
		if !lane.Valid(position) {
			return txmetacache.LaneMissParent
		}
	}

	return ""
}

// sendTxMetaDeletesToKafka publishes txmeta DELETEs so subtree validation evicts
// cached entries for txs this validator has just marked conflicting. A no-op when
// the txmeta topic is not configured.
func (v *Validator) sendTxMetaDeletesToKafka(hashes []chainhash.Hash) {
	if v.txmetaKafkaProducerClient == nil || len(hashes) == 0 {
		return
	}

	items := make([]*txmetaBatchItem, len(hashes))
	for i := range hashes {
		items[i] = &txmetaBatchItem{hash: &hashes[i], isDelete: true}
	}

	if v.txmetaKafkaBatcher != nil {
		for _, item := range items {
			v.txmetaKafkaBatcher.Put(item)
		}

		return
	}

	v.sendTxMetaBatch(items)
}

// sendTxMetaBatch serializes and publishes a batch of TxMeta items to Kafka.
//
// The Kafka message key is set to the first item's tx hash. With franz-go's default
// StickyKeyPartitioner this hashes onto a single partition deterministically, which:
//  1. Distributes traffic evenly across the topic's partitions (tx hashes are uniform).
//  2. Keeps every record from one batch on the same partition (preserves any
//     intra-batch ordering the consumer might rely on).
//
// Previously Key was nil, which makes StickyKeyPartitioner equivalent to a
// StickyPartitioner — bunching consecutive batches onto the same partition until
// linger expires. That created bursty partition usage and the observed Kafka-read
// throughput oscillation on the consumer side.
func (v *Validator) sendTxMetaBatch(batch []*txmetaBatchItem) {
	if len(batch) == 0 {
		return
	}

	// A batch has no size limit of its own (validator_txmeta_kafka_batchSize, or
	// a whole demotion cascade), so it goes out as records of bounded size. In
	// v1 every record of the batch keeps the batch's key, and so its partition.
	key := *batch[0].hash // copied: the producer reads the key after this returns

	for _, chunk := range splitTxMetaBatch(batch) {
		if v.settings.Validator.TxMetaWireFormat == "v2" {
			v.sendTxMetaBatchV2(chunk)

			continue
		}

		v.txmetaKafkaProducerClient.Publish(&kafka.Message{
			Key:   key[:],
			Value: serializeTxMetaBatch(chunk),
		})
	}
}

// maxTxMetaRecordBytes bounds one txmeta record, leaving headroom under Kafka's
// default 1 MiB message limit.
const maxTxMetaRecordBytes = 768 * 1024

// splitTxMetaBatch cuts batch into consecutive chunks whose serialised size, in
// either wire format, stays under maxTxMetaRecordBytes (an item larger than that
// goes alone), and none of which is txmetacache.V2LookalikeCount items long:
// that v1 count encodes as the v2 header signature, and a receiver can read
// such a record as v2 and drop every entry in it.
func splitTxMetaBatch(batch []*txmetaBatchItem) [][]*txmetaBatchItem {
	var chunks [][]*txmetaBatchItem

	start, size := 0, txmetacache.WireV2HeaderLen

	for i := 0; i < len(batch); i++ {
		entry := txMetaEntrySize(batch[i])

		if i > start && size+entry > maxTxMetaRecordBytes {
			end := i
			if end-start == txmetacache.V2LookalikeCount {
				end-- // the item moved out starts the next chunk
			}

			chunks = append(chunks, batch[start:end])
			start, size = end, txmetacache.WireV2HeaderLen

			// Size the next chunk again from its first item, so an item carried
			// out by the 767 adjustment is checked against the cap like any other.
			i = end - 1

			continue
		}

		size += entry
	}

	switch rest := batch[start:]; {
	case len(rest) == txmetacache.V2LookalikeCount:
		chunks = append(chunks, rest[:len(rest)-1], rest[len(rest)-1:])
	case len(rest) > 0:
		chunks = append(chunks, rest)
	}

	return chunks
}

// txMetaEntrySize is item's size on the v2 wire, the larger of the two formats.
func txMetaEntrySize(item *txmetaBatchItem) int {
	if item.isDelete {
		return txmetacache.WireV2MinEntrySize
	}

	return txmetacache.WireV2MinEntrySize + len(item.metaBytes)
}

// serializeTxMetaBatch serializes a batch of TxMeta items to raw bytes.
// Format:
// [4 bytes]  - entry count (uint32, little-endian)
// For each entry:
//
//	[32 bytes] - tx hash (raw bytes)
//	[1 byte]   - action (0=ADD, 1=DELETE, 2=ADDLane, 3=ADDOwn)
//	[4 bytes]  - content length (uint32, little-endian) - 0 for DELETE
//	[N bytes]  - content - for every ADD form, none for DELETE: MetaBytes for ADD, the lane
//	             encoding for ADDLane, MetaBytes and the own position for ADDOwn
//	             (docs/references/kafkaMessageFormat.md)
func serializeTxMetaBatch(batch []*txmetaBatchItem) []byte {
	// Calculate total size
	size := 4 // entry count
	for _, item := range batch {
		size += 32 + 1 + 4 // hash + action + length
		if !item.isDelete {
			size += len(item.metaBytes)
		}
	}

	buf := make([]byte, size)
	offset := 0

	// Write entry count
	binary.LittleEndian.PutUint32(buf[offset:], uint32(len(batch)))
	offset += 4

	// Write each entry
	for _, item := range batch {
		// Write hash (32 bytes)
		copy(buf[offset:], item.hash[:])
		offset += 32

		// Write action (1 byte)
		buf[offset] = item.wireAction()
		offset++

		// Write content length (4 bytes)
		if item.isDelete {
			binary.LittleEndian.PutUint32(buf[offset:], 0)
			offset += 4
		} else {
			binary.LittleEndian.PutUint32(buf[offset:], uint32(len(item.metaBytes)))
			offset += 4
			// Write content
			copy(buf[offset:], item.metaBytes)
			offset += len(item.metaBytes)
		}
	}

	return buf
}

// txmetaItemWithHash bundles a batch item with its pre-computed xxhash so
// per-partition grouping and serialization don't re-hash.
type txmetaItemWithHash struct {
	item *txmetaBatchItem
	h    uint64
}

// The v2 header carries txmetacache.BucketsCount as a uint16 that receivers
// accept only when it is zero or a power of two. Both assertions fail the build,
// not a running node, if a cache build tag ever selects a count outside that.
var (
	_ = [1]struct{}{}[txmetacache.BucketsCount>>16]
	_ = [1]struct{}{}[txmetacache.BucketsCount&(txmetacache.BucketsCount-1)]
)

// serializeTxMetaBatchV2 writes a v2-format txmeta Kafka payload for a set of
// items that have already been grouped into a single Kafka partition.
//
// Layout (see services/subtreevalidation/txmetaHandler.go for the symmetric
// parser):
//
//	[1 byte]    magic = 0xFF
//	[1 byte]    version = 0x02
//	[2 bytes]   reserved (zero)
//	[4 bytes]   entry count (uint32 LE)
//	per entry:
//	  [8 bytes]  xxhash(tx hash) (uint64 LE)
//	  [32 bytes] tx hash
//	  [1 byte]   action (0=ADD, 1=DELETE, 2=ADDLane, 3=ADDOwn)
//	  [4 bytes]  content length (uint32 LE)
//	  [N bytes]  content, for every ADD form and none for DELETE, as in v1
//
// Putting the pre-computed xxhash on the wire lets the receiver skip its own
// xxhash on every entry — a small per-entry saving that compounds at the
// production rates this is designed for.
func serializeTxMetaBatchV2(items []txmetaItemWithHash, bucketsCount int) []byte {
	size := 8 // header: magic + version + uint16 BucketsCount + count
	for _, it := range items {
		size += 8 + 32 + 1 + 4
		if !it.item.isDelete {
			size += len(it.item.metaBytes)
		}
	}

	buf := make([]byte, size)
	buf[0] = txmetacache.WireV2Magic
	buf[1] = txmetacache.WireV2Version
	// Build-tag-selected cache geometry, on the wire: receivers compare it
	// against their own and can name the disagreement instead of silently
	// sharing buckets across partitions. The header holds a uint16 and receivers
	// accept only zero or a power of two, which the compile-time assertion on
	// txmetacache.BucketsCount below guarantees for every build tag.
	binary.LittleEndian.PutUint16(buf[txmetacache.WireV2BucketsOffset:], uint16(bucketsCount)) //nolint:gosec // bounded by the BucketsCount assertion
	binary.LittleEndian.PutUint32(buf[4:], uint32(len(items)))
	off := 8

	for _, it := range items {
		binary.LittleEndian.PutUint64(buf[off:], it.h)
		off += 8
		copy(buf[off:], it.item.hash[:])
		off += 32
		if it.item.isDelete {
			buf[off] = txmetacache.WireActionDELETE
			off++
			binary.LittleEndian.PutUint32(buf[off:], 0)
			off += 4
		} else {
			buf[off] = it.item.wireAction()
			off++
			binary.LittleEndian.PutUint32(buf[off:], uint32(len(it.item.metaBytes)))
			off += 4
			copy(buf[off:], it.item.metaBytes)
			off += len(it.item.metaBytes)
		}
	}

	return buf
}

// sendTxMetaBatchV2 splits the batch into per-partition sub-batches keyed by
// xxhash(tx hash) and emits one Kafka record per non-empty partition with the
// partition number set explicitly on the record (requires the txmeta producer
// to have been built with kafka.KafkaProducerConfig.ManualPartitioning=true).
//
// Routing rule:
//
//	bucketIdx           = xxhash(hash) % BucketsCount
//	bucketsPerPartition = BucketsCount / NumPartitions
//	partition           = bucketIdx / bucketsPerPartition
//
// Each partition therefore owns a contiguous, disjoint range of receiver
// cache buckets. The subtreevalidation handler can write its partition's
// records to the cache without taking locks contended by any other
// partition's records (modulo the cache's own bucket-lock granularity).
// txmetaPartitionsScratch is the per-call scratch held in
// txmetaPartitionsScratchPool. partitions[p] is the per-partition group of
// items being assembled before serialization. The outer slice header and the
// per-partition inner slices' backing arrays are both reused across calls;
// only newly-required capacity (e.g. when a hot partition gets a bigger
// group than any prior call) triggers a fresh allocation. The byte buffer
// produced by serializeTxMetaBatchV2 is NOT pooled — it is handed to
// franz-go via Publish and we have no callback hook for safe return.
type txmetaPartitionsScratch struct {
	partitions [][]txmetaItemWithHash
}

var txmetaPartitionsScratchPool = sync.Pool{
	New: func() any { return &txmetaPartitionsScratch{} },
}

func (v *Validator) sendTxMetaBatchV2(batch []*txmetaBatchItem) {
	if len(batch) == 0 {
		return
	}

	numPartitions := v.settings.Validator.TxMetaNumPartitions
	if numPartitions <= 0 {
		numPartitions = 1
	}
	bucketsPerPartition := txmetacache.BucketsCount / numPartitions
	if bucketsPerPartition < 1 {
		bucketsPerPartition = 1
	}

	scratch := txmetaPartitionsScratchPool.Get().(*txmetaPartitionsScratch)
	// Ensure outer slice has the right shape, growing only if needed.
	if cap(scratch.partitions) < numPartitions {
		scratch.partitions = make([][]txmetaItemWithHash, numPartitions)
	} else {
		scratch.partitions = scratch.partitions[:numPartitions]
	}
	// Reset every per-partition slice's length to 0 but retain capacity for
	// reuse on the next pool hit. We do NOT nil the elements: they're past
	// len, GC can still collect the txmetaBatchItem pointers when no live
	// slice header references them, and they get overwritten the next time
	// this partition is hit.
	for i := range scratch.partitions {
		scratch.partitions[i] = scratch.partitions[i][:0]
	}
	defer txmetaPartitionsScratchPool.Put(scratch)

	for _, item := range batch {
		h := xxhash.Sum64(item.hash[:])
		bucket := int(h % uint64(txmetacache.BucketsCount))
		p := bucket / bucketsPerPartition
		if p >= numPartitions {
			// Defensive cap; only fires if BucketsCount is not an exact
			// multiple of NumPartitions, which is documented as a constraint.
			p = numPartitions - 1
		}
		scratch.partitions[p] = append(scratch.partitions[p], txmetaItemWithHash{item: item, h: h})
	}

	for p, items := range scratch.partitions {
		if len(items) == 0 {
			continue
		}
		v.txmetaKafkaProducerClient.Publish(&kafka.Message{
			Partition: int32(p), //nolint:gosec // p < numPartitions, bounded by setting
			Value:     serializeTxMetaBatchV2(items, txmetacache.BucketsCount),
		})
	}
}

// spendIgnoreOptions builds the spend-phase flags from the caller's options. The
// original spend and the ErrTxExists roll-forward both use it so they cannot drift.
func spendIgnoreOptions(validationOptions *Options) []utxo.CreateOption {
	opts := []utxo.CreateOption{
		utxo.WithIgnoreLocked(validationOptions.IgnoreLocked),
	}

	if validationOptions.OutpointOnlySpend {
		opts = append(opts, utxo.WithSkipUTXOHashCheck(true), utxo.WithSkipExtendedInputs(true))
	}

	return opts
}

// spendAndCreateInUtxoStore spends the UTXOs referenced by the transaction's
// inputs and stores the transaction's outputs + metadata in one store operation.
// The store rolls the spends back when the create phase fails with anything
// other than ErrTxExists. With Options.SkipUtxoCreation only the spend phase
// runs and the returned metadata is nil.
//
// CONTRACT (below-checkpoint outpoint-only fast path): when OutpointOnlySpend is
// set the tx is deliberately un-decorated (no parent satoshis/scripts), so EVERY
// UTXO-store create reachable on this path MUST thread WithSkipExtendedInputs(true)
// — otherwise the store runs GetFees over zero parent satoshis and hard-fails the
// block. This coupling is NOT enforced by a runtime guard (unlike the
// OutpointOnlySpend => SkipScriptValidation precondition checked earlier), so any
// new create seam added on this path must repeat it. The conflicting-fallback
// create in validateInternal threads the same option for this reason.
// SkipUTXOHashCheck must likewise be set on that path so the store resolves
// spends via outpoint lookup without a UTXO-hash comparison.
func (v *Validator) spendAndCreateInUtxoStore(ctx context.Context, tx *bt.Tx, blockHeight uint32,
	addToBlockAssembly bool, validationOptions *Options, parentLanes []uint64) (*meta.Data, []*utxo.Spend, error) {
	// NOTE: prometheusTransactionSpendUtxos keeps its name for dashboard
	// continuity but now measures the combined spend+create (and any rollback),
	// not just the spend. The primary path no longer records
	// prometheusValidatorSetTxMeta (storeTxInUtxoMap) — that histogram only sees
	// the conflicting-fallback create via CreateInUtxoStore.
	ctx, span, deferFn := tracing.Tracer("validator").Start(ctx, "spendAndCreateUtxos",
		tracing.WithHistogram(prometheusTransactionSpendUtxos),
	)
	defer deferFn()

	opts := append(spendIgnoreOptions(validationOptions), utxo.WithCaller(createCaller(validationOptions)))

	if validationOptions.SkipUtxoCreation {
		opts = append(opts, utxo.WithSpendOnly())
	} else if addToBlockAssembly {
		// mark the tx as locked, since we are going to add it to the block assembly
		opts = append(opts, utxo.WithLocked(true))
	}

	// The parents' lane positions from the reads above, which a store with the column writes beside
	// the inpoints. Only at utxostore_laneMigration shadow is the list not nil.
	if parentLanes != nil {
		opts = append(opts, utxo.WithParentLanePositions(parentLanes))
	}

	txMetaData, spends, err := v.utxoStore.SpendAndCreate(ctx, tx, blockHeight, opts...)
	if err != nil {
		span.RecordError(err)

		return txMetaData, spends, errors.NewProcessingError("validator: UTXO Store spend and create failed for %s", tx.TxIDChainHash().String(), err)
	}

	return txMetaData, spends, nil
}

// sendToBlockAssembler sends validated transaction data to the block assembler.
// Returns error if block assembly integration fails.
//
// The call is bounded by handoffFloor, in BOTH the unary and the batched mode of the
// block-assembly client. The context arriving here is deliberately detached from the
// caller (see Validate), so without a deadline of its own nothing would stop a wedged
// block-assembly server from parking this goroutine — and, on the Kafka ingest path,
// the record batch it holds — indefinitely. Applying it here rather than at each call
// site covers the first hand-off and every retry from one place.
//
// The deadline is UNCONDITIONAL by design, including when
// blockassembly_maxQueueItems = 0 (the shipped default) where no shed can occur and
// it therefore buys no shed classification. Gating it on a positive cap looks like
// the proportionate thing to do and is not: because the context arriving here is
// detached, this deadline is the ONLY bound in existence on the hand-off. Gating it
// would leave a default deployment with a hand-off that is both unbounded AND
// uncancellable, so a wedged block-assembly server would park the ingest goroutine
// and its pinned Kafka record batch forever — strictly worse than the pre-detach
// state and than the current one.
//
// What it costs on a default deployment is real and is not closed here: a
// healthy-but-slow batcher can exceed the floor, the transaction is left Locked, its
// descendants burn validator_txlocked_maxRetries and are lost, and a synchronous
// submitter gets a 500. The operator lever is validator_handoffRoundTripSlack, which
// widens the floor without limit; its longdesc names this case.
//
// The two modes are bounded, but they are not semantically identical:
//
//   - Unary mode: the deadline cancels the in-flight gRPC call, so the transaction was
//     not accepted by block assembly.
//   - Batch mode (blockassembly_sendBatchSize > 0, the shipped default): the deadline
//     abandons the WAIT but not the item. The batcher may still dispatch it, so the
//     transaction MAY STILL REACH block assembly.
//
// That difference is why a deadline failure is deliberately never treated as a shed
// and never unwound — deleting the record of a transaction that is still in flight
// could remove one already in a subtree or a template. See the context.DeadlineExceeded
// arm in Validate, which leaves it Locked for the unmined reload and counts it.
func (v *Validator) sendToBlockAssembler(ctx context.Context, bData *blockassembly.Data, reservedUtxos []*utxo.Spend) error {
	ctx, span, deferFn := tracing.Tracer("validator").Start(ctx, "sendToBlockAssembler",
		tracing.WithHistogram(prometheusValidatorSendToBlockAssembly),
	)
	defer deferFn()

	ctx, cancel := context.WithTimeout(ctx, v.handoffFloor())
	defer cancel()

	_ = reservedUtxos

	// if v.settings.Validator.VerboseDebug {
	v.logger.Debugf("[Validator] sending tx %s to block assembler", bData.TxIDChainHash.String())
	// }

	if _, err := v.blockAssembler.Store(ctx, &bData.TxIDChainHash, bData.Fee, bData.Size, bData.TxInpoints, bData.ValidatedHeight, bData.LanePosition, bData.UnminedParentLanePositions); err != nil {
		// A queue-full shed must keep its resource-exhausted classification so it
		// surfaces as ResourceExhausted (retry gate skips it) rather than being
		// masked as a generic service fault (Internal). Every other failure is a
		// genuine service fault.
		if errors.Is(err, errors.ErrThresholdExceeded) {
			span.RecordError(err)

			return err
		}

		e := errors.NewServiceError("error calling blockAssembler Store()", err)
		span.RecordError(e)

		return e
	}

	return nil
}

// shedRetryTimeout returns the bound on the in-place block-assembly handoff
// retry, falling back to the documented default when the setting is unset or
// nonsensical (tests build Settings structs directly, and a zero value would turn
// the bounded retry into no retry at all).
func (v *Validator) shedRetryTimeout() time.Duration {
	if t := v.settings.Validator.BlockAssemblyShedRetryTimeout; t > 0 {
		return t
	}

	return defaultBlockAssemblyShedRetryTimeout
}

// shedUnwindTimeout returns the bound on the whole shed unwind, falling back to the
// documented default when the setting is unset or nonsensical. Same reason as
// shedRetryTimeout: tests build Settings structs directly, and a zero value here
// would make the unwind's context already expired rather than unbounded.
func (v *Validator) shedUnwindTimeout() time.Duration {
	if t := v.settings.Validator.ShedUnwindTimeout; t > 0 {
		return t
	}

	return defaultShedUnwindTimeout
}

// twoPhaseCommitTimeout returns the bound on the 2PC unlock, falling back to the
// documented default when the setting is unset or nonsensical. Same reason as
// shedUnwindTimeout: tests build Settings structs directly, and a zero value here
// would hand the unlock an already-expired context rather than an unbounded one.
func (v *Validator) twoPhaseCommitTimeout() time.Duration {
	if t := v.settings.Validator.TwoPhaseCommitTimeout; t > 0 {
		return t
	}

	return defaultTwoPhaseCommitTimeout
}

// handoffRoundTripSlack returns the allowance added to block assembly's own queue
// wait when sizing a single hand-off attempt, falling back to the documented default
// when the setting is unset or nonsensical. A zero value would drop the margin the
// shed classification depends on (see handoffFloor), so the fallback is not optional.
func (v *Validator) handoffRoundTripSlack() time.Duration {
	if t := v.settings.Validator.HandoffRoundTripSlack; t > 0 {
		return t
	}

	return defaultHandoffRoundTripSlack
}

// effectiveBatcherFlushWait returns the block-assembly client batcher's effective
// first-item flush wait for the active batch mode, the settings key that governs
// it, and whether that wait can bound a hand-off at all.
//
// It mirrors how blockassembly.NewClient builds the batcher: batching only applies
// when blockassembly_sendBatchSize > 0; in drain mode (BatcherDrainMode) the
// batcher flushes immediately so nothing is bounded; and a positive
// blockassembly_sendBatchTickerIntervalMillis supersedes the lazy
// blockassembly_sendBatchTimeout first-item wait (SetTickInterval). Both timeout
// keys are applied in milliseconds. Keeping this in one place is what lets the
// startup guard warn on the actually-effective wait rather than a key that may be
// superseded (spurious warning) or absent (missed trap).
func (v *Validator) effectiveBatcherFlushWait() (wait time.Duration, key string, bounded bool) {
	if v.settings.BlockAssembly.SendBatchSize <= 0 || v.settings.BatcherDrainMode {
		return 0, "", false
	}

	if ms := v.settings.BlockAssembly.SendBatchTickerIntervalMillis; ms > 0 {
		return time.Duration(ms) * time.Millisecond, "blockassembly_sendBatchTickerIntervalMillis", true
	}

	return time.Duration(v.settings.BlockAssembly.SendBatchTimeout) * time.Millisecond, "blockassembly_sendBatchTimeout", true
}

// handoffFloor is the ceiling on a SINGLE block-assembly hand-off attempt.
//
// Two constraints, in priority order:
//
//  1. It must never fire before block assembly's own bounded queue wait can answer.
//     That handler waits up to blockassembly_queueFullWaitTimeout and only then sheds,
//     and it classifies caller cancellation as explicitly NOT a shed. So a deadline
//     shorter than that wait turns every queue-full shed into a context error: the
//     resource-exhausted classification is lost, the shed unwind never runs, and the
//     transaction is stranded locked. Hence the floor is the remote's wait plus
//     handoffRoundTripSlack (validator_handoffRoundTripSlack).
//  2. Subject to (1), the ingest hand-off should not outlast the retry window that
//     BlockAssemblyShedRetryTimeout advertises. Validate subtracts this floor from
//     that window, so the window and one final in-flight attempt together stay within
//     it.
//
// (1) wins when they conflict, because losing the shed classification is a correctness
// failure while overshooting the window is a bounded resource overshoot on a path
// already documented as a time bound rather than a memory bound. New logs a warning
// when the configured window cannot accommodate one attempt, so the effective bound is
// never a surprise.
//
// Cross-process caveat: BlockAssembly.QueueFullWaitTimeout read here is THIS process's
// copy of a block-assembly setting, and the two settings contexts are independent. It
// sizes a safety margin only and never feeds a control decision, which is why the
// queue-stats RPC's self-reporting treatment (used for DoubleSpendWindow, where a
// wrong value could invert the decision) is not replicated for it. If the local copy
// under-reports, the margin is short and a late shed degrades to an ambiguous hand-off
// failure — stranded locked, recovered by the unmined reload, counted by
// prometheusValidatorHandoffDeadlineTotal — never to a wrong unwind.
func (v *Validator) handoffFloor() time.Duration {
	// Clamped defensively: the settings loader already rejects negatives, but tests
	// build Settings structs directly and bypass it.
	wait := v.settings.BlockAssembly.QueueFullWaitTimeout
	if wait < 0 {
		wait = 0
	}

	return wait + v.handoffRoundTripSlack()
}

// unwindShed reverses this call's UTXO-store work after a queue-full shed, so a
// successful shed leaves no trace: the transaction is either fully accepted
// (spent, created, handed off, unlocked) or not accepted at all, and a resubmit
// is then an ordinary first submission rather than an already-exists success for
// a transaction that reached no subtree and no template.
//
// # Ordering is load-bearing: Delete the record FIRST, then Unspend the inputs
//
//	Unspend -> Delete   inputs are free while the record T still exists and is
//	                    Locked. If the Delete then fails, a competing double-spend
//	                    T' can take those inputs while T survives as a record the
//	                    unmined reload can still lift into a mining template. That
//	                    is an invalid template: consensus-visible.
//	Delete -> Unspend   record T is gone while its inputs still read spent-by-T.
//	                    If the Unspend then fails those UTXOs are temporarily
//	                    unspendable, but no record can re-enter a template. An
//	                    operator can recover from the logged outpoints. Never
//	                    consensus-visible.
//
// # Verify-after-delete
//
// The ordering argument only holds if the delete actually deleted. This method
// holds a utxo.Store INTERFACE and calls DeleteComplete (the cascading delete that
// removes the master record first, then the pagination children and the external
// blob, so a paginated transaction leaves nothing behind); its nil return is only as
// trustworthy as the concrete implementation behind the interface. A decorator
// could report success without the record having actually left the store — a cache
// layer whose delete only touches its own cache is the illustrative case.
// Trusting a nil return there would convert the safe intermediate state into the
// dangerous one while believing it succeeded. So the record is read back, and
// anything other than "genuinely gone" aborts before unspending — a generic guard
// that holds for every decorator in the stack, including ones not yet written.
//
// On the created-record shape the read-back runs TWICE, and the second one answers a
// different question. The first establishes that the delete reached the record. The
// second, immediately before the unspend, establishes that the record has not come
// BACK: the delete writes no tombstone, so a concurrent submission of the same txid
// recreates it and its spends are indistinguishable from this call's own. Everything
// between the two reads — the cascade's child passes, the blob deletes, the bounded
// verify retries — is time during which that can happen, so a single read taken
// before all of it is not a basis for freeing the inputs. A residual window remains
// between the second read and the unspend completing; closing that needs per-txid
// serialisation of create, hand-off and unwind, which this does not have.
//
// On the spend-only shape (SkipUtxoCreation) there is no delete to confirm, so only
// the second read runs, and it answers the question that shape poses instead: this
// call created nothing, so any record present for this txid belongs to a submission
// this call does not own, and its inputs must not be freed.
//
// # The same rule applies inside the cascade
//
// DeleteComplete removes the MASTER record first and its pagination children and
// external blob(s) after, for the reason above one level down: the master is the
// only record that can be lifted into a mining template, so it must be the first
// thing to go. The reverse order (children first) leaves, on any failure, a master
// whose outputs live on records that no longer exist — a transaction this node will
// mine and then refuse to serve most of the outputs of, and whose missing children
// nothing in the node recreates.
//
// What a failed cascade can leave instead is orphan pagination children: locked,
// therefore unspendable, no longer enumerable (the child count lived on the master),
// and adopted by a later create of the same txid, which restores a coherent record.
// The trade is deliberate: unreachable residue over wrongly reachable residue.
//
// # Why an inconclusive read fails CLOSED
//
// A read that errors does not establish that the record survived — but it equally
// does not establish that it is gone, and the two candidate outcomes are not
// symmetric:
//
//	fail open (unspend anyway)   worst case: the record survived AND its inputs are
//	                             free, so a competing double-spend takes them while
//	                             the survivor can still be lifted into a template.
//	                             Consensus-visible, network-visible.
//	fail closed (abort)          worst case: the record is gone and its inputs read
//	                             spent by a transaction that no longer exists. Those
//	                             outpoints are unspendable until an operator acts on
//	                             the log line below, which names every one of them.
//	                             Node-local, never consensus-visible.
//
// Under uncertainty the branch whose worst case is node-local and recoverable wins,
// and that does not change because the probability shifts. What does change is the
// size of the window: the read is retried (shedUnwindVerifyAttempts) before being
// treated as inconclusive, which converts most transient store errors into a
// definitive answer.
//
// Aborting leaves the transaction as the shed found it (present, Locked, inputs
// spent) whenever the record is still readable — under the master-first cascade
// that means the master delete itself failed and nothing else was touched, so the
// unmined reload is still the backstop it always was. The read-back is what
// establishes which case this is, which is why it runs even when the delete
// reported an error. That makes the unwind correct through every decorator in the
// stack, including ones not yet written, at the cost of one GetMeta on a path that
// only runs when the node is already shedding.
//
// # Preconditions, each naming the code that enforces it
//
//   - Only this call's own work is ever undone: on the created-record shape the
//     already-exists branch returns before the hand-off, except for a record the
//     store rolled forward (utxo.IsRolledForward), which another attempt created and
//     which the shed branch in Validate leaves finalized and locked instead of calling
//     this function; on the spend-only shape the record gate immediately before the
//     unspend is what enforces it.
//
//     Under create-first two more things hold it up. The store returns nil from its
//     finalize only to the caller whose write cleared the creating state, and it
//     records that caller with the write, so a creator that reaches here did finalize
//     the record itself and no roll-forward of the attempt delivered it. And the
//     store's DeleteComplete refuses, with the record left in place, while a
//     roll-forward still holds a spend lease on the record: its spend of the inputs
//     could otherwise land after the unspend below. A refused delete takes the
//     "master still present" arm, which leaves the transaction locked for the
//     unmined reload.
//
//     Read that in one direction only. It means this call never undoes another
//     submitter's STORE WORK. The converse is NOT claimed: a concurrent duplicate
//     of the same txid that took the already-exists early return in Validate was
//     told the transaction was accepted without performing a hand-off of its own,
//     and this unwind then removes the record it was told about. See the residual
//     bullet below, which is the same root cause.
//
//   - No descendant can have spent T's outputs, because no block-context
//     validation reaches here: a shed whose options carry InBlock returns at the
//     block-context arm in Validate instead of unwinding. Locked is NOT what
//     gives that: spends carrying utxo.WithIgnoreLocked(true) do exist, on exactly
//     the block-context paths (subtree validation's per-subtree and levelled
//     pipelines, and both CheckSubtree branches), so a descendant arriving in a
//     peer subtree can and does spend a Locked parent's outputs.
//
//   - Only the addToBlockAssembly branch reaches this, which is the only path
//     that can produce a shed. Setting AddTXToBlockAssembly=false is one way a
//     caller avoids the hand-off altogether, not the guarantee — several
//     block-context callers leave it at its true default.
//
//   - The unspend runs only once the store has been proved to hold no record for
//     this txid, on BOTH shapes. On the created-record shape that proves the
//     record has not come back after the delete; on the spend-only shape
//     (SkipUtxoCreation) it proves no record this call did not create owns these
//     spends — SpendingData is {txid, vin}, so the store's ownership check cannot
//     tell two submissions of the same txid apart. The spend set is never empty on
//     the spend-only shape (SpendOnly returns the spends and nil metadata), so "an
//     empty spend set is a no-op" is not the argument and never was.
//
//   - The unwind is NOT serialised against a concurrent submission of the same
//     txid: there is no per-txid lock and the delete leaves no tombstone, so a
//     resubmission can recreate the record and take ownership of spends that are
//     byte-identical to ours. The gate immediately before the unspend narrows that
//     window to one store round trip; it does not eliminate it, and
//     shed_unwind_reappeared_total is what makes the remainder observable. This is
//     stated as a residual, not claimed as safe.
//
//     The inverse of the same missing serialisation, and the more consequential
//     half: a duplicate submitted while this call sits between SpendAndCreate and
//     its hand-off takes the already-exists early return, is answered SUCCESS with
//     no hand-off of its own, and then has its transaction deleted by this unwind.
//     Nothing resubmits it. It is bounded — a shed requires
//     blockassembly_maxQueueItems > 0 — and it is not silent: this call's record is
//     Locked and unmined when the duplicate reads it, so the duplicate takes the
//     locked-unmined arm in Validate, which increments
//     teranode_validator_existing_tx_locked_unmined_total and logs the txid. That
//     counter is the field measure of how often this shape occurs. The remedy is
//     the same per-txid serialisation of create, hand-off and unwind named above;
//     refusing the duplicate instead is the wrong trade, because a locked-unmined
//     record has causes an honest resubmit must not be failed on (see the
//     ErrTxExists comment in Validate).
//
// Failure is best-effort and never fatal: every arm logs the txid AND the outpoints
// and meters. What it falls back to depends on where the delete failed: while the
// master record is still present the transaction is left Locked for the unmined reload,
// but once the master is gone there is nothing left to leave Locked — the inputs are
// then unspent unless that unspend itself fails, and only unreachable residue (orphan
// pagination children, an external blob) can survive, counted by
// shed_unwind_residue_total. The error returned to the validation caller stays the
// shed in every case, so the 503 mapping is unchanged. The returned error is for
// callers that want to observe the unwind outcome; the shed path deliberately
// ignores it.
//
// The context is bounded by shedUnwindTimeout (validator_shedUnwindTimeout), because
// the one it inherits is detached from the caller and a wedged store would otherwise
// park an ingest goroutine on a best-effort cleanup path. That bound is ONE budget for
// the whole sequence — the cascade, BOTH verify passes and the unspend together — so a
// slow store spends it on the earlier phases and each pass can get fewer attempts than
// shedUnwindVerifyAttempts before failing closed. The second pass is the one that goes
// first: the cascade and the first pass can consume the budget between them, cutting it
// short entirely. The cascade's opening master read is bounded by aerospike_readPolicy
// rather than by this deadline, because the client ignores the context on that call.
func (v *Validator) unwindShed(ctx context.Context, tx *bt.Tx, txID string, spentUtxos []*utxo.Spend, createdRecord bool) error {
	prometheusValidatorShedUnwindTotal.Inc()

	ctx, cancel := context.WithTimeout(ctx, v.shedUnwindTimeout())
	defer cancel()

	txHash := tx.TxIDChainHash()

	// pendingErr carries a delete failure whose residue was proved harmless past the
	// unspend, so a caller observing the outcome still sees the failure.
	var pendingErr error

	// failureCounted keeps shed_unwind_failures_total per-unwind. The residue arm
	// below counts a delete failure and then falls through to the unspend, so without
	// this a single unwind that failed twice would move the counter twice.
	failureCounted := false

	if createdRecord {
		deleteErr := v.utxoStore.DeleteComplete(ctx, txHash)
		if deleteErr != nil {
			prometheusValidatorShedUnwindFailures.Inc()

			failureCounted = true
		}

		// Verify-after-delete: only unspend once the record is provably gone. The
		// read-back runs even after a failed delete: under the master-first cascade a
		// failure can mean either "nothing was touched" or "the master is gone and the
		// residue is unreachable", and only the master read tells the two apart.
		gone, verifyErr := v.verifyRecordDeleted(ctx, txHash)

		switch {
		case gone && deleteErr != nil:
			prometheusValidatorShedUnwindResidue.Inc()
			v.logger.Errorf("[unwindShed][%s] complete delete failed after the master record was already gone, so nothing mineable survives and the inputs are being unspent; orphan pagination children may remain until a create of the same transaction adopts them, and an external blob may remain and simply be kept by that create, outpoints %s: %v", txID, unwindOutpoints(spentUtxos), deleteErr)

			pendingErr = deleteErr
		case gone:
			// Provably deleted; fall through to the unspend.
		case verifyErr == nil && deleteErr != nil:
			v.logger.Errorf("[unwindShed][%s] complete delete failed with the master record still present, so the transaction is intact and stays locked for the unmined reload to restore, outpoints %s deliberately stay spent so no competing spend can take the inputs of a surviving record: %v", txID, unwindOutpoints(spentUtxos), deleteErr)

			return deleteErr
		case verifyErr == nil:
			prometheusValidatorShedUnwindAborted.Inc()
			v.logger.Errorf("[unwindShed][%s] store reported a successful delete but the record is still readable; aborting before unspend, outpoints %s deliberately stay spent to avoid freeing the inputs of a surviving record", txID, unwindOutpoints(spentUtxos))

			return errors.NewProcessingError("[unwindShed][%s] record survived a successful delete", txID)
		default:
			prometheusValidatorShedUnwindUnverified.Inc()
			v.logger.Errorf("[unwindShed][%s] could not confirm the shed transaction record was deleted after %d attempts; aborting before unspend (fail closed), outpoints %s may be unspendable and need operator recovery: %v", txID, shedUnwindVerifyAttempts, unwindOutpoints(spentUtxos), verifyErr)

			return verifyErr
		}
	}

	if len(spentUtxos) == 0 {
		return pendingErr
	}

	// BOTH shapes must prove no record owns these spends before freeing them, so this
	// gate is deliberately NOT conditioned on createdRecord:
	//
	//   - created-record shape: the record can REAPPEAR between the delete and here.
	//     There is no tombstone, so a concurrent submission of the same txid recreates
	//     it and its spends are indistinguishable from ours (SpendingData is
	//     {txid, vin}).
	//   - spend-only shape (SkipUtxoCreation): this call created nothing, so it never
	//     took the already-exists early return and a record for this txid can have
	//     pre-existed the whole call. The store's spend is idempotent for the same
	//     spender, so the spend succeeded against it and the ownership check cannot
	//     tell the two submissions apart. Any record present is therefore one this
	//     call does not own.
	//
	// Unspending in either case would free inputs a live transaction owns, which is
	// consensus-visible; leaving them spent is node-local and recoverable, so every
	// abort arm fails closed.
	//
	// The abort arms are kept apart because they are different operator problems: a
	// readable record after a delete this call performed means a competing submission
	// recreated it, a readable record on the spend-only shape means one was there all
	// along, and a read that kept failing establishes nothing at all. Folding them
	// would make shed_unwind_reappeared_total unusable as the signal that per-txid
	// serialisation is actually needed.
	//
	// Residual, not closed here: a record DAH-evicted while still mined reads as
	// absent, so the gate allows the unspend. That is a pre-existing property of the
	// whole unwind — the created-record shape has the same hole via a resubmission
	// whose record has been evicted — and closing it needs a mined-outpoint proof the
	// unwind has no cheap way to obtain.
	gone, verifyErr := v.verifyRecordDeleted(ctx, txHash)

	switch {
	case gone:
		// Provably nothing to protect; fall through to the unspend.
	case verifyErr == nil && createdRecord:
		prometheusValidatorShedUnwindReappeared.Inc()
		v.logger.Errorf("[unwindShed][%s] record present again before unspend; aborting, outpoints %s stay spent so the submission that owns them keeps its inputs", txID, unwindOutpoints(spentUtxos))

		return errors.NewProcessingError("[unwindShed][%s] record reappeared before unspend", txID)
	case verifyErr == nil:
		prometheusValidatorShedUnwindUnownedRecord.Inc()
		v.logger.Errorf("[unwindShed][%s] spend-only shed found a record this call did not create; aborting before unspend, outpoints %s stay spent so the submission that owns them keeps its inputs", txID, unwindOutpoints(spentUtxos))

		return errors.NewProcessingError("[unwindShed][%s] record present on the spend-only shed shape", txID)
	default:
		prometheusValidatorShedUnwindUnverified.Inc()
		v.logger.Errorf("[unwindShed][%s] could not confirm the store holds no record for this transaction after %d attempts; aborting before unspend (fail closed), outpoints %s may be unspendable and need operator recovery: %v", txID, shedUnwindVerifyAttempts, unwindOutpoints(spentUtxos), verifyErr)

		return verifyErr
	}

	if err := v.utxoStore.Unspend(ctx, spentUtxos); err != nil {
		// One unwind, one failure. The residue arm above falls through to here with a
		// delete failure already counted, and the metrics reference asks operators to
		// pair this counter with the residue and aborted counters — arithmetic that
		// only works if it counts unwinds rather than failing operations.
		if !failureCounted {
			prometheusValidatorShedUnwindFailures.Inc()
		}

		v.logger.Errorf("[unwindShed][%s] failed to unspend %d input(s) of a shed transaction; outpoints %s are temporarily unspendable and need operator recovery: %v", txID, len(spentUtxos), unwindOutpoints(spentUtxos), err)

		return err
	}

	return pendingErr
}

// verifyRecordDeleted reports whether the record is provably gone, retrying a failed
// read a bounded number of times before giving up.
//
// Return shapes:
//
//	(true, nil)    ErrTxNotFound: provably deleted, safe to unspend.
//	(false, nil)   the record is readable, so the delete did not reach the record
//	               (a decorator whose delete only touches its cache is the
//	               illustrative case). Conclusive, so it is not retried.
//	(false, err)   inconclusive after every attempt. The caller fails closed.
//
// The wait between attempts selects on ctx.Done() so shedUnwindTimeout actually cuts
// the retry short rather than being carried and ignored.
func (v *Validator) verifyRecordDeleted(ctx context.Context, txHash *chainhash.Hash) (bool, error) {
	var lastErr error

	for attempt := 0; attempt < shedUnwindVerifyAttempts; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(shedUnwindVerifyBackoff)

			select {
			case <-ctx.Done():
				timer.Stop()

				return false, ctx.Err()
			case <-timer.C:
			}
		}

		err := v.utxoStore.GetMeta(ctx, txHash, &meta.Data{})

		switch {
		case err == nil:
			return false, nil
		case errors.Is(err, errors.ErrTxNotFound):
			return true, nil
		default:
			lastErr = err
		}
	}

	return false, lastErr
}

// unwindOutpoints renders a spend set as a single-line, comma-separated
// txid:vout list for the recovery log line an operator acts on.
func unwindOutpoints(spends []*utxo.Spend) string {
	parts := make([]string, 0, len(spends))

	for _, s := range spends {
		if s == nil || s.TxID == nil {
			continue
		}

		parts = append(parts, fmt.Sprintf("%s:%d", s.TxID.String(), s.Vout))
	}

	return strings.Join(parts, ",")
}

// extendTransaction adds previous output information to transaction inputs.
// Returns error if required parent transaction data cannot be found.
func (v *Validator) extendTransaction(ctx context.Context, tx *bt.Tx) error {
	ctx, span, deferFn := tracing.Tracer("validator").Start(ctx, "extendTransaction",
		tracing.WithHistogram(prometheusTransactionExtend),
	)
	defer deferFn()

	if tx.IsCoinbase() {
		return nil
	}

	// Every input is overwritten from the store, never trusted as supplied.
	if _, err := v.getUtxoBlockHeightsAndExtendTx(ctx, tx, tx.TxIDChainHash().String(), nil); err != nil {
		span.RecordError(err)

		return err
	}

	tx.SetExtended(true)
	return nil
}

// mtpReorgOverlap is how many already-stored MTP values a load re-fetches first. If the
// fetched chain and the stored one name different blocks even at the lowest of them, a reorg
// went deeper, and the load reaches further back until they agree (loadMTPsLocked).
const mtpReorgOverlap = 12

// EnsureMTPLoaded pre-warms the in-memory MTP store through blockHeight, one entry more than
// BIP68 reads.
// This must be called once per block, before concurrent per-transaction goroutines start,
// so that BIP68 MTP lookups inside each goroutine are array reads with no gRPC calls, except
// for the reload validateTransaction makes when the store does not hold the candidate's base.
//
// If BIP68 is not enforced at blockHeight (below CSVHeight, or at or above
// GenesisActivationHeight, where BIP68 is a no-op) or no blockchain client is
// configured, this is a no-op.
//
// When the store already covers the needed range this is a fast O(1) no-op.
// When new heights extend beyond the loaded range, the fetch starts mtpReorgOverlap
// heights back and keeps reaching further back until the fetched chain and the stored
// one agree (see loadMTPsLocked), so the store always holds one chain.
func (v *Validator) EnsureMTPLoaded(ctx context.Context, blockHeight uint32) error {
	return v.ensureMTPLoaded(ctx, blockHeight, nil)
}

// mtpBase names the block a candidate needs the MTP store to hold: the store entry at
// height entry must carry block id. See Options.CandidateBaseID.
type mtpBase struct {
	entry uint32
	id    uint32
}

// candidateMTPBase returns the base the candidate's options name, or nil when they name none.
// The base block is the candidate's fork point when it carries branch coin times, or else its
// parent; the store entry one above it is the first whose median the base's block closes.
func candidateMTPBase(blockHeight uint32, opts *Options) *mtpBase {
	if !opts.CandidateBaseSet {
		return nil
	}

	entry := blockHeight
	if len(opts.CandidateForkMTPs) > 0 {
		entry = opts.CandidateForkStartHeight
	}

	return &mtpBase{entry: entry, id: opts.CandidateBaseID}
}

// holdsBaseLocked reports whether the store holds base; the caller holds mtpMu.
func (v *Validator) holdsBaseLocked(base *mtpBase) bool {
	return base == nil || (uint32(len(v.mtpIDs)) > base.entry && v.mtpIDs[base.entry] == base.id)
}

// ensureMTPLoaded is EnsureMTPLoaded that, given a base, also reloads the store from the
// current chain when the store does not hold the base, as after a reorg.
func (v *Validator) ensureMTPLoaded(ctx context.Context, blockHeight uint32, base *mtpBase) error {
	if v.blockchainClient == nil || blockHeight == 0 || !v.bip68Active(blockHeight) {
		return nil
	}

	// The store is loaded through blockHeight so readMTPsLocked's guard (len > blockHeight)
	// holds. Coins below blockHeight read mtpStore[h], except a fork candidate's coins above
	// the fork point, which read Options.CandidateForkMTPs. The block MTP, and the MTP of any
	// coin at or above blockHeight (a same-block parent or the unconfirmedParentHeight
	// sentinel), come from Options.CandidateParentMedianTime, not from this array.

	needed := blockHeight

	// Fast path: the store already covers `needed`, holds the base, and no in-flight loader
	// is about to rewrite that entry. A loader publishes the [From, To) window it is about to
	// patch (see mtpLoadWindows) before it releases mtpMu to perform the fetch, so a
	// covered-but-in-flight height falls through to the mtpLoadMu wait below instead of
	// racing the patch.
	v.mtpMu.RLock()
	covered := uint32(len(v.mtpStore)) > needed && v.holdsBaseLocked(base)
	inFlight := false
	if covered {
		for _, w := range v.mtpLoadWindows {
			if needed >= w.From && needed < w.To {
				inFlight = true
				break
			}
		}
	}
	v.mtpMu.RUnlock()
	if covered && !inFlight {
		return nil
	}

	// Serialize loaders without blocking readers of already loaded heights.
	// Recheck after admission so concurrent callers do not duplicate RPCs.
	v.mtpLoadMu.Lock()
	defer v.mtpLoadMu.Unlock()
	v.mtpMu.RLock()
	currentLen := uint32(len(v.mtpStore))
	holdsBase := v.holdsBaseLocked(base)
	v.mtpMu.RUnlock()
	if currentLen > needed && holdsBase {
		return nil
	}

	// A reload for this base just ran and the current chain did not hold it: answer at once.
	if base != nil && currentLen > needed && v.mtpUnheld == *base && time.Since(v.mtpUnheldAt) < mtpUnheldMemory {
		return nil
	}

	if err := v.loadMTPsLocked(ctx, needed, currentLen); err != nil {
		return err
	}

	if base != nil {
		v.mtpMu.RLock()
		held := v.holdsBaseLocked(base)
		v.mtpMu.RUnlock()

		if !held {
			v.mtpUnheld, v.mtpUnheldAt = *base, time.Now()
		}
	}

	return nil
}

// mtpUnheldMemory is how long a failed reload for a base answers for the same base, long
// enough to cover one block's transactions and short enough that a retried block reloads.
const mtpUnheldMemory = time.Second

// loadMTPsLocked loads the store from the current chain through needed; the caller holds
// mtpLoadMu. It starts mtpReorgOverlap heights below what the store already covers (or below
// needed, when reloading a covered range) and reaches further back until the fetched chain and
// the stored one name the same block at the lowest fetched entry, so everything below it is
// shared and the store stays one chain. Entries the fetch changes are patched in place. When
// any changed and the store reached past needed, it is cut back to needed, since its higher
// entries belonged to the replaced chain.
func (v *Validator) loadMTPsLocked(ctx context.Context, needed, currentLen uint32) error {
	baseLen := min(currentLen, needed+1)

	// A store filled without IDs (only in tests) has unknown blocks: 0.
	v.mtpMu.Lock()
	if missing := len(v.mtpStore) - len(v.mtpIDs); missing > 0 {
		v.mtpIDs = append(v.mtpIDs, make([]uint32, missing)...)
	}
	v.mtpMu.Unlock()

	var fromHeight uint32
	if baseLen > mtpReorgOverlap {
		fromHeight = baseLen - mtpReorgOverlap
	}

	// Publish the window this load may patch so concurrent callers whose needed height
	// falls inside it wait instead of taking the fast path. Always removed on return,
	// including on error, so a failed fetch cannot leave a stale window behind.
	// When the load reaches further back, the window widens with it.
	window := mtpLoadWindow{From: fromHeight, To: currentLen}
	v.mtpMu.Lock()
	v.mtpLoadWindows = append(v.mtpLoadWindows, window)
	v.mtpMu.Unlock()

	setWindow := func(next mtpLoadWindow) {
		v.mtpMu.Lock()
		defer v.mtpMu.Unlock()

		for i, w := range v.mtpLoadWindows {
			if w == window {
				if next == (mtpLoadWindow{}) {
					v.mtpLoadWindows = append(v.mtpLoadWindows[:i], v.mtpLoadWindows[i+1:]...)
				} else {
					v.mtpLoadWindows[i] = next
				}

				break
			}
		}

		window = next
	}
	defer setWindow(mtpLoadWindow{})

	isInitialLoad := currentLen == 0
	start := time.Now()

	var fetched, fetchedIDs []uint32

	for {
		var err error

		if fetched, fetchedIDs, err = v.fetchMTPRange(ctx, fromHeight, needed); err != nil {
			return err
		}

		v.mtpMu.RLock()
		// A 0 ID can be a placeholder for an entry above the tip, so two of them prove nothing;
		// genesis is ID 0 too, but entry 1 then reaches back to 0, which joins.
		joined := fromHeight == 0 || baseLen == 0 || (fetchedIDs[0] != 0 && v.mtpIDs[fromHeight] == fetchedIDs[0])
		v.mtpMu.RUnlock()

		if joined {
			break
		}

		// The chains differ even at the lowest fetched entry: reach back twice as far.
		fromHeight -= min(fromHeight, max(baseLen-fromHeight, mtpReorgOverlap))
		setWindow(mtpLoadWindow{From: fromHeight, To: currentLen})
	}

	v.mtpMu.Lock()
	defer v.mtpMu.Unlock()

	changed := false

	for i := fromHeight; i < baseLen; i++ {
		if v.mtpIDs[i] != fetchedIDs[i-fromHeight] || v.mtpStore[i] != fetched[i-fromHeight] {
			changed = true
			v.mtpStore[i] = fetched[i-fromHeight]
			v.mtpIDs[i] = fetchedIDs[i-fromHeight]
		}
	}

	if changed && currentLen > needed+1 {
		v.mtpStore = v.mtpStore[:needed+1]
		v.mtpIDs = v.mtpIDs[:needed+1]
	}

	if needed+1 > currentLen {
		v.mtpStore = append(v.mtpStore, fetched[currentLen-fromHeight:]...)
		v.mtpIDs = append(v.mtpIDs, fetchedIDs[currentLen-fromHeight:]...)
	}

	if isInitialLoad {
		v.logger.Infof("[Validator][EnsureMTPLoaded] initial MTP store loaded: %d entries (heights 0..%d) in %s", len(v.mtpStore), needed, time.Since(start))
	} else {
		v.logger.Debugf("[Validator][EnsureMTPLoaded] loaded MTP store heights %d to %d (changed: %t) in %s", fromHeight, needed, changed, time.Since(start))
	}

	return nil
}

// mtpRangeAttempts bounds how often mtpTop looks again when the current chain grows past
// the height it looked for while it reads.
const mtpRangeAttempts = 3

// mtpPageSize is how many headers walkMTPChain asks for in one page, unless
// blockchain_maxBlockHeadersPerRequest is lower.
const mtpPageSize = 10_000

// medianTimeSpan is the number of blocks a median time past covers, read from
// blockchain.MedianTimeBlocks as subtree validation's median builder does.
const medianTimeSpan = uint32(blockchain.MedianTimeBlocks)

// fetchMTPRange returns the MTPs for heights fromHeight to needed along the current chain's
// block at needed-1 (or its tip, when that block does not exist yet), and for each the ID of
// the block one below it, whose median the entry is (0 for height 0, for an entry whose block
// is above the tip, and for genesis, whose ID in the SQL store is 0). Values and IDs come from
// one walk by parent links from that block,
// which reads no main-chain flag and no cache, so both describe one chain however the chain
// moves meanwhile. Each entry is the median of the 11 walked timestamps below it, or of all of
// them for an entry nearer genesis.
// The walk holds one page of headers at a time (mtpPageSize) besides those 11 timestamps, so a
// first load after a restart holds the two result arrays and one page, not the whole chain.
func (v *Validator) fetchMTPRange(ctx context.Context, fromHeight, needed uint32) ([]uint32, []uint32, error) {
	topHash, top, err := v.mtpTop(ctx, needed)
	if err != nil {
		return nil, nil, err
	}

	values := make([]uint32, needed-fromHeight+1)
	ids := make([]uint32, len(values))

	if topHash == nil || fromHeight > top+1 {
		return values, ids, nil // every entry is above the tip
	}

	// The walk covers the 11 blocks below each entry, from fromHeight up to the entry just above
	// top. Each median is computed from the walked chain's own timestamps, never read from the
	// stored median_time_past column: the store saves 0 there below CSVHeight, and computes the
	// column from a timestamp cache keyed by height, which a side block at the same height can
	// leave holding another branch's time.
	lowest := uint32(0)
	if low := min(fromHeight, top+1); low > medianTimeSpan {
		lowest = low - medianTimeSpan
	}

	// recent holds the timestamps of the last medianTimeSpan blocks walked, newest first.
	recent := make([]uint32, 0, medianTimeSpan)
	setMedian := func(entry uint32) {
		if entry >= fromHeight && entry <= needed {
			values[entry-fromHeight] = medianOf(recent)
		}
	}

	err = v.walkMTPChain(ctx, topHash, top, lowest, func(height uint32, header *model.BlockHeader, meta *model.BlockHeaderMeta) {
		if height+1 >= fromHeight && height+1 <= needed {
			ids[height+1-fromHeight] = meta.ID
		}

		if uint32(len(recent)) == medianTimeSpan {
			recent = recent[1:]
		}

		recent = append(recent, header.Timestamp)

		// The entry medianTimeSpan above this block reads exactly the blocks in recent.
		if uint32(len(recent)) == medianTimeSpan {
			setMedian(height + medianTimeSpan)
		}
	})
	if err != nil {
		return nil, nil, err
	}

	// Near genesis an entry has fewer than medianTimeSpan blocks below it and takes the median
	// of all of them, as SV Node's GetMedianTimePast does.
	if lowest == 0 {
		for entry := min(uint32(len(recent)), medianTimeSpan-1); entry >= 1; entry-- {
			recent = recent[len(recent)-int(entry):]
			setMedian(entry)
		}
	}

	return values, ids, nil
}

// medianOf returns the median of timestamps, the middle one after sorting (the upper middle
// for an even count), as model.CalculateMedianTimestamp picks it. timestamps is not changed.
func medianOf(timestamps []uint32) uint32 {
	var scratch [medianTimeSpan]uint32

	sorted := append(scratch[:0], timestamps...)
	slices.Sort(sorted)

	return sorted[len(sorted)/2]
}

// mtpTop returns the current chain's block at needed-1, or its tip when that block does not
// exist yet, and the block's height.
func (v *Validator) mtpTop(ctx context.Context, needed uint32) (*chainhash.Hash, uint32, error) {
	for attempt := 0; attempt < mtpRangeAttempts; attempt++ {
		top := needed - 1

		// main chain only
		headers, metas, err := v.blockchainClient.GetBlockHeadersByHeight(ctx, top, top)
		if err != nil {
			return nil, 0, errors.NewProcessingError("[Validator][EnsureMTPLoaded] failed to read the block at height %d", top, err)
		}

		if len(headers) > 0 && len(metas) > 0 && metas[0].Height == top {
			return headers[0].Hash(), top, nil
		}

		tipHeader, tipMeta, err := v.blockchainClient.GetBestBlockHeader(ctx)
		if err != nil {
			return nil, 0, errors.NewProcessingError("[Validator][EnsureMTPLoaded] failed to read the best block", err)
		}

		if tipMeta.Height < top {
			return tipHeader.Hash(), tipMeta.Height, nil
		}
		// the chain reached height top meanwhile: look again
	}

	return nil, 0, errors.NewProcessingError("[Validator][EnsureMTPLoaded] the current chain kept moving while the block at height %d was read", needed-1)
}

// walkMTPChain reads the headers from the block topHash at height top down to height lowest,
// newest first, by parent links in pages no larger than the blockchain service accepts, checks
// that each links to the next at the expected height, and hands each to visit. It keeps only
// the last header, for the link check.
func (v *Validator) walkMTPChain(ctx context.Context, topHash *chainhash.Hash, top, lowest uint32,
	visit func(height uint32, header *model.BlockHeader, meta *model.BlockHeaderMeta)) error {
	pageSize := uint64(mtpPageSize)
	if limit := v.settings.BlockChain.MaxBlockHeadersPerRequest; limit > 0 && uint64(limit) < pageSize {
		pageSize = uint64(limit)
	}

	want := uint64(top-lowest) + 1
	seen := uint64(0)
	cursor := topHash

	var last *model.BlockHeader

	for seen < want {
		below := top - uint32(seen) //nolint:gosec // seen < want, a uint32 span

		page, pageMetas, err := v.blockchainClient.GetBlockHeadersByParentLinks(ctx, cursor, min(pageSize, want-seen))
		if err != nil {
			return errors.NewProcessingError("[Validator][EnsureMTPLoaded] failed to read the chain below height %d", below, err)
		}

		if len(page) == 0 || len(page) != len(pageMetas) {
			return errors.NewProcessingError("[Validator][EnsureMTPLoaded] got %d headers and %d metas below height %d", len(page), len(pageMetas), below)
		}

		for i, header := range page {
			height := top - uint32(seen) //nolint:gosec // seen < want, a uint32 span

			linked := header != nil && pageMetas[i] != nil && pageMetas[i].Height == height
			if linked && i == 0 {
				linked = header.Hash().IsEqual(cursor)
			}

			if linked && last != nil {
				linked = last.HashPrevBlock != nil && last.HashPrevBlock.IsEqual(header.Hash())
			}

			if !linked {
				return errors.NewProcessingError("[Validator][EnsureMTPLoaded] the chain read below height %d does not link at height %d", top, height)
			}

			visit(height, header, pageMetas[i])

			last = header
			seen++

			if seen == want {
				break
			}
		}

		cursor = last.HashPrevBlock
	}

	return nil
}

// validateTransaction performs Teranode-owned transaction checks, BDK
// transaction validation, and BIP68 sequence-lock validation.
//
// Phase 1 keeps checks that need local node context, including fee policy and
// cache-size limits, and runs BDK transaction validation.
//
// Phase 2 is BIP68 sequence-lock validation (block context only) via
// txValidator.ValidateBIP68.
//
// Phase 2 is only executed when phase 1 succeeds and SkipPolicyChecks is true (block context).
// This avoids the cost of MTP lookups when a transaction fails normal validation.
// Coin MTPs below the candidate's height are read from v.mtpStore, pre-loaded by EnsureMTPLoaded
// before concurrent goroutines start, or from Options.CandidateForkMTPs; the block MTP is
// Options.CandidateParentMedianTime. Lookups take a read lock and read nothing over gRPC,
// unless the store does not hold the candidate's base (Options.CandidateBaseID); then the
// first transaction to see that reloads the store from the blockchain service under mtpLoadMu.
func (v *Validator) validateTransaction(ctx context.Context, tx *bt.Tx, blockHeight uint32, utxoHeights []uint32, validationOptions *Options) error {
	ctx, span, deferFn := tracing.Tracer("validator").Start(ctx, "validateTransaction",
		tracing.WithHistogram(prometheusTransactionValidate),
	)
	defer deferFn()

	// 0) Check whether we have a complete transaction in extended format, with all input information
	//    we cannot check the satoshi input, OP_RETURN is allowed 0 satoshis
	//
	// OutpointOnlySpend (below-checkpoint fast path): the tx is intentionally left
	// un-extended — validateInternal deliberately skipped the parent read (see ~735).
	// Do NOT re-extend here: OutpointOnlySpend requires SkipScriptValidation, so BDK
	// never consumes the extension, BIP68 reads parent heights (not scripts), and the
	// spend is outpoint-only. Without this guard validateTransaction re-issues the exact
	// per-parent PreviousOutputsDecorate reads the fast path exists to eliminate.
	if !validationOptions.OutpointOnlySpend && !tx.IsExtended() {
		if err := v.extendTransaction(ctx, tx); err != nil {
			// error is already wrapped in our errors package
			span.RecordError(err)

			return err
		}
	}

	// Legacy block-sync resolution: substitute the unconfirmedParentHeight
	// sentinel with the candidate block height BEFORE any consumer sees it —
	// both the BDK call in phase 1 (per-input era-flag selection, where the
	// sentinel would otherwise translate to MEMPOOL_HEIGHT and reject with
	// bad-txns-unconfirmed-input-in-block) and the BIP68/MTP lookups in
	// phase 2. On the legacy path an unconfirmed parent IS a same-block
	// parent, so the candidate height is its true height. See
	// Options.UnconfirmedParentsAtCandidateHeight for the consensus-safety
	// contract; the floater backstop is block validation's
	// checkParentsExistOnChain.
	// No AddTXToBlockAssembly guard here, deliberately (an earlier revision
	// hard-errored on flag+assembly): the legacy branch must set this flag in
	// EVERY FSM state — a restarted node with FSM restored to RUNNING catches
	// up over the legacy bridge and wedges without it — while assembly stays
	// enabled in RUNNING for reorg resilience. The combination is safe: a
	// floater child blessed at the candidate height and added to assembly is
	// the same tx policy-mode admission would have accepted into assembly
	// (policy substitutes tip+1 for unconfirmed parents; block assembly drops
	// a tx validated at a height under other transaction rules than tip+1),
	// and accepted-block txs are mined-removed from assembly as always.
	if validationOptions.UnconfirmedParentsAtCandidateHeight {
		utxoHeights = resolveUnconfirmedParentsAtCandidateHeight(utxoHeights, blockHeight)
	}

	// Phase 1: run Teranode-owned checks and BDK transaction validation.
	if err := v.txValidator.ValidateTransaction(tx, blockHeight, utxoHeights, validationOptions); err != nil {
		span.RecordError(err)
		return err
	}

	// Phase 2: BIP68 sequence-lock validation — only for block context
	// (SkipPolicyChecks == true) and only when BIP68 is enforced
	// (CSVHeight <= blockHeight < GenesisActivationHeight, see bip68Active).
	// Performed after phase 1 so that MTP lookups are skipped for invalid
	// transactions.
	//
	// Policy mode (peer-received txs) deliberately does NOT run BIP68 — this
	// is a stable design decision, not a missing check. Two reasons:
	//
	//  1. Post-Genesis, BIP68 short-circuits to no-op anyway. BSV Genesis
	//     restored the original Bitcoin nSequence semantics (RBF signalling
	//     only, no relative lock-time enforcement); see the post-Genesis
	//     early-return in TxValidator.sequenceLocks. Running BIP68 in
	//     current-mainnet policy mode would do zero observable work.
	//
	//  2. Pre-Genesis policy mode is only reachable in regtest / synthetic
	//     test scenarios. Mainnet IBD validates historical pre-Genesis
	//     blocks via consensus mode (SkipPolicyChecks=true), which already
	//     runs BIP68 below — peer-received txs never arrive in a
	//     pre-Genesis state on a real mainnet node.
	//
	// Benefits of confining BIP68 to consensus mode:
	//  - Keeps the peer-tx admission hot path simple — no MTP plumbing.
	//  - Keeps the MTP store and EnsureMTPLoaded pre-warming entirely out
	//    of the policy path; MTP infrastructure exists solely for
	//    block-validation batching.
	//  - Per-tx policy-mode MTP lookups (synchronous gRPC / DB I/O per
	//    peer tx) are avoided. Consensus mode amortises a single
	//    EnsureMTPLoaded call across an entire block of txs validated
	//    concurrently; policy mode would have to either pay that cost
	//    per-tx or keep the MTP cache always warm regardless of need.
	// OutpointOnlySpend (below-checkpoint fast path): BIP68 is a consensus validity
	// check already certified by the pinned hardcoded checkpoint, and validateInternal
	// intentionally left utxoHeights empty — so skip BIP68 here (its only consumer of
	// utxoHeights). Same basis as skipping script validation below checkpoint.
	//
	// Post-Genesis BIP68 is a no-op (TxValidator.sequenceLocks returns early), so the MTP
	// reads below are skipped there too, together with EnsureMTPLoaded's pre-warm.
	if validationOptions.OutpointOnlySpend || !validationOptions.SkipPolicyChecks || v.blockchainClient == nil || !v.bip68Active(blockHeight) {
		return nil
	}

	// Teranode stores MTP(H) = median of block timestamps [H-11, H-1].
	// BSV's GetMedianTimePast() at block H = median of [H-11, H-1] (per BIP113, block H
	// itself is never included), so BSV MTP(H) == Teranode stored_mtp(H).
	//
	// For block time: BSV uses block.GetPrev()->GetMedianTimePast(), the median along the
	// candidate's OWN parent chain. Options.CandidateParentMedianTime is exactly that value:
	// block-validation callers compute it by hash from the candidate's parent, so a fork
	// candidate gets its own branch's median. mtpStore[blockHeight] would not do: it is
	// filled by height from the main chain, so for a fork candidate it holds the median
	// behind the main-chain block at that height instead.
	//
	// For UTXO coin time: BSV uses GetAncestor(nCoinHeight-1)->GetMedianTimePast()
	//   = median of [nCoinHeight-11, nCoinHeight-1]
	//   = Teranode stored_mtp(nCoinHeight) → use utxoHeight directly.
	// A coin at the candidate's own height (a same-block parent) has the candidate's parent
	// as its ancestor, so its coin time is the block time above.
	//
	// A coin below the candidate's height reads mtpStore, which holds one chain, the one it was
	// last loaded along. Above the point where the candidate's branch leaves the current chain,
	// a fork candidate's caller passes its own branch's coin times in Options.CandidateForkMTPs,
	// and those heights read from there. Below it, Options.CandidateBaseID names the block the
	// store must hold; readMTPsLocked checks it and the store is reloaded when it does not. A coin is looked up by its
	// lowest recorded height across every block that mined it, which for a parent also mined
	// lower on another chain is that other height, not its height on the candidate's branch.
	blockMTP := validationOptions.CandidateParentMedianTime
	if blockMTP == 0 {
		err := errors.NewProcessingError("[Validator][validateTransaction] BIP68 requires Options.CandidateParentMedianTime, got zero (block height: %d)", blockHeight)
		span.RecordError(err)

		return err
	}

	// Hold the read lock only for the MTP lookups themselves, not for the subsequent
	// ValidateBIP68 call which works on the copied utxoMTPs / blockMTP values. This
	// serialises against EnsureMTPLoaded writers (append + in-place overlap patch) for
	// the cross-block case (block N+1 extending mtpStore while block N's per-tx
	// goroutines read it) without holding the lock through ECDSA / sequence-lock
	// arithmetic. RLock is uncontended in the steady-state path where EnsureMTPLoaded
	// has already populated the range.
	base := candidateMTPBase(blockHeight, validationOptions)

	utxoMTPs, held, err := v.readMTPsLocked(blockHeight, blockMTP, validationOptions.CandidateForkStartHeight, validationOptions.CandidateForkMTPs, base, utxoHeights)
	if err == nil && !held {
		// The store does not hold the candidate's chain, as after a reorg: reload it from the
		// current chain once, and fail rather than judge if it still does not.
		if err = v.ensureMTPLoaded(ctx, blockHeight, base); err == nil {
			utxoMTPs, held, err = v.readMTPsLocked(blockHeight, blockMTP, validationOptions.CandidateForkStartHeight, validationOptions.CandidateForkMTPs, base, utxoHeights)
		}

		if err == nil && !held {
			err = errors.NewProcessingError("[Validator][validateTransaction] the MTP store does not hold block ID %d at height %d, or does not reach height %d, after a reload; the candidate's chain is not the current chain", base.id, base.entry-1, blockHeight)
		}
	}

	if err != nil {
		span.RecordError(err)
		return err
	}

	return v.txValidator.ValidateBIP68(tx, blockHeight, utxoHeights, utxoMTPs, blockMTP)
}

// readMTPsLocked returns the per-input MTP values for use by validateTransaction.
// A coin at or above blockHeight (a same-block parent, or the unconfirmed-parent
// sentinel) takes blockMTP, the candidate's parent MTP. A coin at a height covered
// by forkMTPs (forkStart up to blockHeight-1) takes its entry there, the candidate
// branch's own value. Any other coin reads mtpStore. It takes the mtpStore read lock
// for the duration of the reads only and releases it before returning. The caller is
// free to use the returned slice without further synchronisation.
//
// Given a base, it first checks under the same lock that the store holds the base's block,
// so every value it reads is a median on the candidate's chain; if not, it returns held
// false and no values.
func (v *Validator) readMTPsLocked(blockHeight uint32, blockMTP uint32, forkStart uint32, forkMTPs []uint32, base *mtpBase, utxoHeights []uint32) ([]uint32, bool, error) {
	if len(forkMTPs) > 0 && uint64(forkStart)+uint64(len(forkMTPs)) != uint64(blockHeight) {
		return nil, false, errors.NewProcessingError("[Validator][validateTransaction] candidate fork MTPs cover heights %d to %d, but must end at the candidate's parent (block height %d)", forkStart, uint64(forkStart)+uint64(len(forkMTPs))-1, blockHeight)
	}

	v.mtpMu.RLock()
	defer v.mtpMu.RUnlock()

	// A store short of blockHeight means EnsureMTPLoaded was not called, or a reload for
	// another candidate cut the store back after it was. With a base the caller reloads, as
	// for a store that does not hold the base; without one it is an error.
	if uint32(len(v.mtpStore)) <= blockHeight {
		if base != nil {
			return nil, false, nil
		}

		return nil, false, errors.NewProcessingError("[Validator][validateTransaction] MTP store not loaded up to height %d (store length %d); EnsureMTPLoaded must be called before block validation", blockHeight, len(v.mtpStore))
	}

	if !v.holdsBaseLocked(base) {
		return nil, false, nil
	}

	utxoMTPs := make([]uint32, len(utxoHeights))

	for i, h := range utxoHeights {
		switch {
		case h >= blockHeight:
			utxoMTPs[i] = blockMTP
		case len(forkMTPs) > 0 && h >= forkStart:
			utxoMTPs[i] = forkMTPs[h-forkStart]
		default:
			utxoMTPs[i] = v.mtpStore[h]
		}
	}

	return utxoMTPs, true, nil
}

// bip68Active reports whether relative lock times (BIP68) are enforced for a block at
// blockHeight: from CSVHeight up to, but not including, GenesisActivationHeight. It is
// the same range TxValidator.sequenceLocks enforces, and the only range that reads MTPs.
func (v *Validator) bip68Active(blockHeight uint32) bool {
	params := v.settings.ChainCfgParams

	return blockHeight >= params.CSVHeight && blockHeight < params.GenesisActivationHeight
}

// knownTxResubmission recognises a transaction the store already holds when its spend fails
// because every coin it asks for is gone and no other spender is known.
//
// That is what a resubmission looks like to a store that deletes a coin when it is spent: the
// coins are gone because this same transaction took them. A double spend is a different
// transaction, with a different txid, so looking this one up by its own txid tells the two
// apart. The utxoset store keeps an unmined transaction's identity row while it waits and a
// mined one's block on its unspent coins, so the lookup answers after the undo journal has
// dropped the spends. It is reached only while the validator can still read every spent parent
// output, which on utxoset is from the journal or the parent's body, about 288 blocks. After that
// the parent-output read refuses the resubmission first, as a missing output or a missing
// parent, and this lookup never runs.
//
// It answers the way the ErrTxExists path above does, because that is the answer the same
// resubmission gets while the journal still has the spends (the store reads them as a replay
// and the create then finds the record): a success that does not re-drive block assembly and
// leaves lock state alone. It is narrower in one respect. A record marked conflicting is not
// taken as a resubmission, so a transaction that lost its coins to another is still rejected.
//
// Any other kind of spend failure, or a spend the store attributes to a named other
// transaction, is left to the handling below.
func (v *Validator) knownTxResubmission(ctx context.Context, tx *bt.Tx, spends []*utxo.Spend) (*meta.Data, bool) {
	failed := 0

	for _, spend := range spends {
		if spend == nil || spend.Err == nil {
			continue
		}

		if !errors.Is(spend.Err, errors.ErrSpent) || spend.ConflictingTxID != nil {
			return nil, false
		}

		failed++
	}

	if failed == 0 {
		return nil, false
	}

	existing := &meta.Data{}
	if err := v.utxoStore.GetMeta(ctx, tx.TxIDChainHash(), existing); err != nil || existing.Conflicting {
		return nil, false
	}

	v.logger.Debugf("[Validate][%s] inputs already spent by this same transaction, which the store holds; treating it as a resubmission", tx.TxIDChainHash())

	if v.lockedUnmined(ctx, tx.TxIDChainHash(), existing) {
		prometheusValidatorExistingTxLockedUnmined.Inc()

		v.logger.Warnf("[Validate][%s] resubmit of an existing transaction that is locked and unmined; returning success, recovery is the unmined reload's unlock", tx.TxIDChainHash())
	}

	return existing, true
}
