// Package blockassembly provides functionality for assembling Bitcoin blocks in Teranode.
package blockassembly

import (
	"cmp"
	"context"
	cryptorand "crypto/rand"
	"database/sql"
	"encoding/binary"
	"fmt"
	mathbits "math/bits"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockassembly/unminedsort"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/health"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/retry"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/ordishs/gocore"
	"golang.org/x/sync/singleflight"
)

// State represents the current operational state of the BlockAssembler.
// It tracks the assembler's lifecycle and processing phases.
type State uint32

const (
	// pendingBlocksPollInterval is the interval at which the block assembler
	// polls for pending blocks during startup
	pendingBlocksPollInterval = 1 * time.Second

	// miningCandidateVersion is the block version advertised in mining candidates: 0x20000000 is
	// the BIP9/versionbits base (top three bits 001, no deployment bits) and clears the BIP34/66/65
	// mandatory floor (>= 4). Used for both the normal and empty-block candidates rather than
	// inheriting the tip's version: at an activation boundary the tip can validly carry the old
	// floor while the next block requires the new one, so an inherited version could be rejected.
	miningCandidateVersion uint32 = 0x20000000

	logTxInvalidParent          = "[BlockAssembler][validateParentChain] Transaction %s has invalid parent: %s"
	errGettingBestBlockHeaders  = "error getting best block headers"
	errMarkingTxsMined          = "error marking transactions as mined on longest chain"
	errGettingUnminedTxIterator = "error getting unmined tx iterator"
)

// create state strings for the processor
var (
	// StateStarting indicates the processor is starting up
	StateStarting State = 0

	// StateRunning indicates the processor is actively processing
	StateRunning State = 1

	// StateResetting indicates the processor is resetting
	StateResetting State = 2

	// StateBlockchainSubscription indicates the processor is receiving blockchain notifications
	StateBlockchainSubscription State = 4

	// StateReorging indicates the processor is reorging the blockchain
	StateReorging State = 5

	// StateMovingUp indicates the processor is moving up the blockchain
	StateMovingUp State = 6

	// StateReconciling indicates the processor is reconciling its tip with
	// the blockchain after startup or a missed-notification window.
	StateReconciling State = 7
)

var StateStrings = map[State]string{
	StateStarting:               "starting",
	StateRunning:                "running",
	StateResetting:              "resetting",
	StateBlockchainSubscription: "blockchainSubscription",
	StateReorging:               "reorging",
	StateMovingUp:               "movingUp",
	StateReconciling:            "reconciling",
}

// BlockAssembler manages the assembly of new blocks and coordinates mining operations.
// It is the central component responsible for transaction selection, block candidate
// generation, and interaction with the mining system.
//
// BlockAssembler maintains the current blockchain state, manages transaction queues,
// and coordinates with the subtree processor to organize transactions efficiently.
// It handles blockchain reorganizations and ensures that block templates remain valid
// as the chain state changes.
type BlockAssembler struct {
	// logger provides logging functionality for the assembler
	logger ulogger.Logger

	// laneRestart runs the lanes restart dry run after each reload, at utxostore_laneMigration
	// shadow (lane_restart.go).
	laneRestart laneRestartRunner

	// templateTxEra is the transaction rules the template was last loaded from the UTXO
	// store under; nil before the first load. A block that moves the subtree processor to
	// other rules makes the template stale until a reload succeeds. See
	// templateTxEraIsStale.
	templateTxEra atomic.Pointer[txEraRange]

	// settleRetryScheduled is set while a retry of a failed settleTemplate is scheduled.
	settleRetryScheduled atomic.Bool

	// undecidedMu guards undecidedSince: each unmined transaction whose input check the store
	// has not answered, with the time it was first left undecided. One undecided for longer than
	// undecidedExcludeAfter is left out of a load instead of failing it (see undecidedLoad).
	undecidedMu    sync.Mutex
	undecidedSince map[chainhash.Hash]time.Time

	// undecidedExcludeAfter overrides defaultUndecidedExcludeAfter; zero means the default.
	// Tests shorten it.
	undecidedExcludeAfter time.Duration

	// unminedReloadPending is set when the unmined reload inside a reset failed after the reset
	// had already cleared the subtrees, which leaves the mempool out of every template. The
	// heartbeat tick queues a fresh reset for it, no sooner than unminedReloadRetryInterval after
	// the failure or the last retry, until a reload succeeds (see retryFailedUnminedReload). It
	// stays set after a reload that succeeded without validating inputs while a validating retry is
	// owed. Atomics, because the reload runs on the subtree processor's goroutine and the tick on
	// the assembler's.
	unminedReloadPending atomic.Bool
	// pendingReloadHeld is set while the unmined transactions are not loaded: from a failed reload,
	// or a start that left the load to a reset, until a reload succeeds. Mining candidates are
	// coinbase-only meanwhile (unminedPoolOut), and the held count reads full.
	pendingReloadHeld atomic.Bool
	// poolResets counts the starts and ends of the subtree processor's resets, so it is odd while
	// one runs. A mining candidate compares it across its read of the template data, because a
	// reset can empty the pool, fail and be retried within that read. Resets run one at a time.
	poolResets            atomic.Uint64
	unminedReloadValidate atomic.Bool
	unminedReloadFailedAt atomic.Int64

	// unminedReloadRetryInterval overrides defaultUnminedReloadRetryInterval; zero means the
	// default. Tests shorten it.
	unminedReloadRetryInterval time.Duration

	// staleTip remembers since when block assembly has differed from the same chain tip, so a
	// candidate is only reported as stale once the gap outlasts the normal new-block notification delay.
	staleTip staleTipTracker

	// stats tracks operational statistics for monitoring and debugging
	stats *gocore.Stat

	// settings contains configuration parameters for block assembly
	settings *settings.Settings

	// utxoStore manages the UTXO set storage and retrieval
	utxoStore utxo.Store

	// subtreeStore manages persistent storage of transaction subtrees
	subtreeStore blob.Store

	// blockchainClient interfaces with the blockchain for network operations
	blockchainClient blockchain.ClientI

	// subtreeProcessor handles the processing and organization of transaction subtrees
	subtreeProcessor subtreeprocessor.Interface

	// txMetaEvictor publishes txmeta DELETEs for txs the conflict-intent replay
	// marks conflicting, so subtree validation's txmeta cache drops them.
	// Nil when the txmeta topic is not configured.
	txMetaEvictor *subtreeprocessor.TxMetaEvictor

	// bestBlock atomically stores the current best block header and height together
	bestBlock atomic.Pointer[BestBlockInfo]

	// processedBlock is the block block assembly last finished moving to, or after a start
	// the saved tip it resumed from, with its generation. Block validation reads it without
	// queueing on the subtree processor. Only a successful move, catch-up, reorg or reset
	// raises it, and Start publishes it after the startup coinbase check. A reorg or reset
	// that takes blocks off the chain changes the generation and, if the block is above their
	// common ancestor, lowers it to that ancestor, in the same store, before it removes their
	// coinbases. It is nil until Start publishes it.
	processedBlock atomic.Pointer[processedTip]

	// mtpFloorMemo caches the median-time-past floor per parent block so a miner
	// poll costs no blockchain round-trip once the tip's floor is known. Two
	// slots because the busy and main candidate paths key on different parents
	// (see mtpFloor); mtpFloorMemoNext round-robins writes between them
	mtpFloorMemo     [2]atomic.Pointer[mtpFloorEntry]
	mtpFloorMemoNext atomic.Uint64

	// mtpFloorFailureLoggedTip latches the floor-lookup failure log to one parent,
	// so a condition that persists across polls is reported once (see
	// logFloorLookupFailure). Separate from mtpFloorMemo because those paths
	// produce no entry to hang a flag on
	mtpFloorFailureLoggedTip atomic.Pointer[chainhash.Hash]

	// mtpFloorFlight collapses concurrent memo misses on the same parent into one
	// lookup, so a cold tip polled by several miners at once fetches, warns and
	// occupies a slot exactly once (see mtpFloor)
	mtpFloorFlight singleflight.Group

	// heldParents remembers the last parents whose emergency-difficulty hold was logged, so the hold
	// is logged once per parent whether or not the median-time-past floor was readable
	heldParents heldParentLatch

	// stateChangeCh notifies listeners of state changes
	// Protected by stateChangeMu to prevent race conditions
	stateChangeMu sync.RWMutex
	stateChangeCh chan BestBlockInfo

	// heartbeat records that the main select loop is still being serviced, so
	// the liveness probe can distinguish a wedged assembler from an idle one
	// (issue 1447)
	heartbeat health.Heartbeat

	// heartbeatInterval is how often the main loop's idle tick fires. It only
	// needs to be comfortably shorter than any liveness timeout an operator
	// would configure. Held per-assembler rather than as a package variable so
	// a test that shrinks it cannot race another test's running loop.
	// Set by NewBlockAssembler; read once when the loop starts.
	heartbeatInterval time.Duration

	// blockchainSubscriptionCh receives blockchain notifications
	blockchainSubscriptionCh chan *blockchain.Notification

	// defaultMiningNBits stores the default mining difficulty
	defaultMiningNBits *model.NBit

	// resetCh handles reset requests for the assembler
	resetCh chan resetRequest

	// diskTxMapDegraded is set when a storage-triggered reset (see
	// resetRequest.StorageTriggered) still hit a disk tx map storage error
	// itself: the disk fault is one a fresh rotation can't cure, so further
	// storage-triggered resets are suspended rather than reloading in a loop.
	// Any reset that completes clean clears it (onResetDone). Touched only by
	// the main loop goroutine.
	diskTxMapDegraded bool

	// diskTxMapResetPending is set when a storage-triggered reset is owed but
	// did not run: it failed before the tx map rotation, so the phantom it was
	// for is still there (onResetDone), or its request arrived within
	// storageResetMinInterval of the previous one. The heartbeat runs it once
	// allowed; any reset that rotates cancels it. Touched only by the main
	// loop goroutine.
	diskTxMapResetPending bool

	// resetOwed holds the options of a reset that is not storage-triggered (after a failed
	// queue drain, a ResetBlockAssembly call, or an invalid block block assembly built itself)
	// that handleResetRequests refused because the mark of skipped fork transactions it would
	// owe could not be recorded. The heartbeat queues it again once resetOwedRetryAt is past
	// (requeueRefusedReset); resetOwedWait is the back-off, doubled on each refusal in a row.
	// Touched only by the main loop goroutine.
	resetOwed        *resetRequest
	resetOwedWait    time.Duration
	resetOwedRetryAt time.Time

	// storageResetMinInterval is the least time between the end of one
	// storage-triggered reset and the start of the next (zero means
	// defaultStorageResetMinInterval), so a fault that each reset cures but
	// that comes back straight after can't run a full unmined reload every
	// heartbeat. lastStorageResetDone is when the last one was queued, then
	// again when it finished. Touched
	// only by the main loop goroutine.
	storageResetMinInterval time.Duration
	lastStorageResetDone    time.Time

	// reconcileCh signals the channel listener to reconcile BA's tip with the
	// blockchain service's tip via processNewBlockAnnouncement. Buffered cap 1
	// so multiple triggers coalesce into a single reconciliation pass.
	reconcileCh chan struct{}

	// bestTipPos is the replay position: the place in the blockchain store's best-tip order of
	// the last block block assembly handled (see replayBestTipChanges). bestTipPosKnown is
	// false until the position has been read, and stays false against a blockchain service
	// that does not serve that order, which leaves block assembly following the best header.
	bestTipPos                atomic.Pointer[model.BestTipKey]
	bestTipPosKnown           atomic.Bool
	bestTipResetReplayPending atomic.Bool // candidates stay empty until reset's pending history succeeds or is given up

	// deepReorgHalt is set while block assembly is halted on a reorg that moves back at least the
	// UTXO retention (haltForDeepReorg), and nil otherwise. Only an operator reset lifts it.
	deepReorgHalt atomic.Pointer[deepReorgHalt]
	// operatorResetRunning is set while handleResetRequests runs a reset an operator asked for,
	// the one reset that may run while halted.
	operatorResetRunning   atomic.Bool
	bestTipResetIncomplete atomic.Bool // reset moved its target but has not finished reloading/persisting

	// bestTipPosSaved is the position last persisted under BestTipPositionStateKey, and
	// lastBestTipPosSave when a save was last tried, in Unix nanoseconds.
	bestTipPosSaved    atomic.Pointer[model.BestTipKey]
	lastBestTipPosSave atomic.Int64

	// bestTipLowWaterQuiet is set when the last read of the low-water mark found none and no
	// BlockMinedUnset notification arrived since, and lastBestTipLowWaterRead is when the mark
	// was last read, in Unix nanoseconds (see readBestTipLowWaterIfDue).
	bestTipLowWaterQuiet    atomic.Bool
	lastBestTipLowWaterRead atomic.Int64

	// lastBestTipReplay is when processNewBlockAnnouncement last ran, in Unix nanoseconds.
	// The idle tick wakes a replay once it is older than blockassembly_reconcileInterval.
	lastBestTipReplay atomic.Int64

	// tipSeenAt is when the running processNewBlockAnnouncement pass started. followBestTipChanges
	// can move several times in one pass, and every handleReorg in it gets this same time, so a fork
	// reorg after an earlier catch-up or reset in the pass also counts that earlier work. handleReorg
	// hands it to the processor for tip_to_start_ms. Zero outside a pass. Only the main loop touches it.
	tipSeenAt time.Time

	// bestTipReplayFailures counts consecutive failed replay passes.
	bestTipReplayFailures atomic.Int32

	// lastBestTipProbe is when loadBestTipPosition last found the blockchain service without
	// the best-tip order, in Unix nanoseconds. The next probe waits bestTipProbeInterval.
	lastBestTipProbe atomic.Int64

	// bestTipUnsupportedLogged is set once that finding has been logged as a warning.
	bestTipUnsupportedLogged atomic.Bool

	// skippedForkBlocksMarked holds the fork blocks, by hash with their height, whose
	// transactions markSkippedForkTxs has already marked or given up. skippedForkMarkPending is
	// set while a run of it is unfinished, and skippedForkReloadPending while the pool reload a
	// run needs has not run (skippedForkWorkOwed reads both). skippedForkMarkWait is the back-off
	// after the last run that did not finish, and the next one is not due before
	// skippedForkMarkRetryAt. skippedForkMarkRan is set once a run started in the current pass
	// (runOwedSkippedForkWork). skippedForkRecheck holds transactions a mark wrote off the
	// longest chain without finishing its check against the best chain (markOffLongestChain).
	// skippedForkHeldRepair holds the transactions block assembly held that a fork block whose
	// subtree is gone mined, while their mark off the longest chain is unfinished; the record
	// under SkippedForkMarkStateKey carries them, so a start repairs them although its pool is
	// empty. skippedForkAtStart is set while Start runs the mark, before the pool is loaded. All
	// are owned by the block-processing loop, and by Start before it. skippedForkUnjudged holds, of
	// a fork block kept for the lane index after its other transactions were marked, the ones the
	// index could not judge and the block's height, so a later run looks up only those; a block that falls
	// below the mark's floor owes them to the next pool reload. It is in memory only.
	// skippedForkPoolable holds, at lanes, the transactions a run marked off the longest chain, and
	// before a load those it could not judge, whether the pool holds them or not, until a successful
	// pool reload has read them (skippedForkPoolableLoaded): a reload rebuilds the pool from the lane
	// window, which does not return every record, so it reads these by hash as well. It is in
	// memory only; while it holds any, the mark's record stays pending, so a start marks the fork
	// blocks again and rebuilds it.
	skippedForkBlocksMarked map[chainhash.Hash]uint32
	skippedForkUnjudged     map[chainhash.Hash]skippedForkWait
	skippedForkPoolable     map[chainhash.Hash]struct{}
	// skippedForkPoolableLoaded is the set of skippedForkPoolable the last lane window load took when
	// it opened, set when that load has read to its end and nil while one is open. The load runs
	// while the block-processing loop waits for it, and clearSkippedForkReload drops it.
	skippedForkPoolableLoaded atomic.Pointer[map[chainhash.Hash]struct{}]
	skippedForkHeldRepair     []chainhash.Hash
	skippedForkAtStart        bool
	skippedForkMarkPending    bool
	skippedForkReloadPending  bool
	skippedForkMarkWait       time.Duration
	skippedForkMarkRetryAt    time.Time
	skippedForkMarkRan        bool
	skippedForkRecheck        map[chainhash.Hash]struct{}
	// skippedForkRechecking holds the hashes a recheck is checking, which saveLaneRecheck keeps in
	// the record until the check has finished.
	skippedForkRechecking []chainhash.Hash
	// skippedForkRecorded is the list SkippedForkRecheckStateKey last recorded, so saveLaneRecheck
	// writes only a list that changed; nil before the first write or read.
	skippedForkRecorded map[chainhash.Hash]struct{}

	// currentRunningState tracks the current operational state
	currentRunningState atomic.Value

	// stateStartTime tracks when the current state began
	stateStartTime atomic.Value

	// unminedCleanupTicker manages periodic cleanup of old unmined transactions
	unminedCleanupTicker *time.Ticker

	// skipWaitForPendingBlocks allows tests to skip waiting for pending blocks during startup
	skipWaitForPendingBlocks bool

	// unminedTransactionsLoading indicates if unmined transactions are currently being loaded
	unminedTransactionsLoading atomic.Bool

	// startupLoadHeld is set from construction until Start's load phase ends. It holds the
	// subtree processor in its loading state, so the held count reads full while gRPC ingest is
	// already up and the unmined load has not yet run or finished.
	startupLoadHeld atomic.Bool

	// unminedDropHashes accumulates hashes that should be dropped from the
	// input queue at the end of loadUnminedTransactions. Populated during the
	// load by markAsConflicting and applyDeferredConflictMarks (cascades of
	// conflicting txs), by the hashes of records the scan skipped because their
	// external file is missing, and by validateParentChain with the descendants
	// of those skipped records it rejects. On the startup path,
	// prepareRecoveredConflictUpdates then adds recovered conflict losers, so the
	// set is final only when Start drains it. Read once by Start / postProcessFn
	// and handed to subtreeProcessor.DrainQueue. Serialized by
	// unminedTransactionsLoading; must not be touched concurrently.
	unminedDropHashes map[chainhash.Hash]struct{}

	// conflictWALRead paces the retries of a failed startup read of the conflict WAL. The zero
	// value uses the defaults; tests shorten it.
	conflictWALRead conflictWALReadBackoff

	// wg tracks background goroutines for clean shutdown
	wg sync.WaitGroup
}

// BestBlockInfo holds both the block header and height atomically
type BestBlockInfo struct {
	Header *model.BlockHeader
	Height uint32
}

type blockHeaderWithMeta struct {
	header *model.BlockHeader
	meta   *model.BlockHeaderMeta
}

// processedTip is the processed block (see processedBlock). generation changes whenever
// blocks leave the chain, and starts at a random value on each start.
type processedTip struct {
	hash       chainhash.Hash
	height     uint32
	generation uint64
}

type blockWithMeta struct {
	block *model.Block
	meta  *model.BlockHeaderMeta
}

// BlockAssemblerOption configures optional NewBlockAssembler dependencies.
type BlockAssemblerOption func(*blockAssemblerOptions)

type blockAssemblerOptions struct {
	txMetaEvictor    *subtreeprocessor.TxMetaEvictor
	laneBitmapsKeep  subtreeprocessor.LaneBitmapsKeeper
	storedSet        *subtreeprocessor.StoredSet
	storeQueue       *subtreeprocessor.StoreQueue
	retainedSubtrees func() []*subtree.Subtree
}

// WithStoreQueue gives the assembler's subtree processor the queue that takes its store requests
// without waiting for space (blockassembly_storedPrefixTemplate). The processor still waits
// for the snapshot stores it sends itself (the periodic announcement and an on-demand mining
// candidate), so storage workers all stuck in writes can hold it. Nil, the default, keeps the
// blocking send on newSubtreeChan.
func WithStoreQueue(q *subtreeprocessor.StoreQueue) BlockAssemblerOption {
	return func(o *blockAssemblerOptions) { o.storeQueue = q }
}

// WithStoredSet gives the assembler's subtree processor the set of stored subtree roots it cuts
// mining templates at (blockassembly_storedPrefixTemplate). Nil, the default, builds templates from
// every completed subtree.
func WithStoredSet(set *subtreeprocessor.StoredSet) BlockAssemblerOption {
	return func(o *blockAssemblerOptions) { o.storedSet = set }
}

// WithRetainedSubtrees keeps the subtrees fn returns mapped when the subtree processor
// retires subtrees, because something outside it, such as a cached mining job, still
// reads them.
func WithRetainedSubtrees(fn func() []*subtree.Subtree) BlockAssemblerOption {
	return func(o *blockAssemblerOptions) { o.retainedSubtrees = fn }
}

// WithTxMetaEvictor makes the assembler (and its subtree processor) publish txmeta
// DELETEs for every tx a conflict demotion marks conflicting. A nil evictor
// disables publishing.
func WithTxMetaEvictor(e *subtreeprocessor.TxMetaEvictor) BlockAssemblerOption {
	return func(o *blockAssemblerOptions) { o.txMetaEvictor = e }
}

// WithLaneBitmapsKeeper makes the subtree processor keep the lane bitmaps of each subtree it
// chains with k, at utxostore_laneMigration shadow (subtreeprocessor.WithLaneBitmapsKeeper).
func WithLaneBitmapsKeeper(k subtreeprocessor.LaneBitmapsKeeper) BlockAssemblerOption {
	return func(o *blockAssemblerOptions) { o.laneBitmapsKeep = k }
}

// NewBlockAssembler creates and initializes a new BlockAssembler instance.
//
// Parameters:
//   - ctx: Context for cancellation
//   - logger: Logger for recording operations
//   - tSettings: Teranode settings configuration
//   - stats: Statistics tracking instance
//   - utxoStore: UTXO set storage
//   - subtreeStore: Subtree storage
//   - blockchainClient: Interface to blockchain operations
//   - newSubtreeChan: Channel for new subtree notifications
//
// Returns:
//   - *BlockAssembler: New block assembler instance
func NewBlockAssembler(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, stats *gocore.Stat, utxoStore utxo.Store,
	subtreeStore blob.Store, blockchainClient blockchain.ClientI, newSubtreeChan chan subtreeprocessor.NewSubtreeRequest,
	opts ...BlockAssemblerOption) (*BlockAssembler, error) {
	var options blockAssemblerOptions
	for _, opt := range opts {
		opt(&options)
	}

	// The main loop updates metrics (e.g. the disk tx map degraded gauge)
	// whether or not a Server was built around this assembler.
	initPrometheusMetrics()

	bytesLittleEndian := make([]byte, 4)

	if tSettings.ChainCfgParams == nil {
		return nil, errors.NewError("chain cfg params are nil")
	}

	binary.LittleEndian.PutUint32(bytesLittleEndian, tSettings.ChainCfgParams.PowLimitBits)

	defaultMiningBits, err := model.NewNBitFromSlice(bytesLittleEndian)
	if err != nil {
		return nil, err
	}

	var stpOpts []subtreeprocessor.Options
	if tSettings.BlockAssembly.SubtreeMmapDir != "" {
		stpOpts = append(stpOpts, subtreeprocessor.WithMmapDir(tSettings.BlockAssembly.SubtreeMmapDir))
	}
	if len(tSettings.BlockAssembly.TxMapDirs) > 0 {
		stpOpts = append(stpOpts, subtreeprocessor.WithTxMapDirs(tSettings.BlockAssembly.TxMapDirs))
	}

	if options.txMetaEvictor != nil {
		stpOpts = append(stpOpts, subtreeprocessor.WithTxMetaEvictor(options.txMetaEvictor))
	}

	if options.storedSet != nil {
		stpOpts = append(stpOpts, subtreeprocessor.WithStoredSet(options.storedSet))
	}

	if options.retainedSubtrees != nil {
		stpOpts = append(stpOpts, subtreeprocessor.WithRetainedSubtrees(options.retainedSubtrees))
	}
	if options.laneBitmapsKeep != nil {
		stpOpts = append(stpOpts, subtreeprocessor.WithLaneBitmapsKeeper(options.laneBitmapsKeep))
	}

	if options.storeQueue != nil {
		stpOpts = append(stpOpts, subtreeprocessor.WithStoreQueue(options.storeQueue))
	}

	subtreeProcessor, err := subtreeprocessor.NewSubtreeProcessor(ctx, logger, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan, stpOpts...)
	if err != nil {
		return nil, err
	}

	b := &BlockAssembler{
		logger:              logger,
		stats:               stats.NewStat("BlockAssembler"),
		settings:            tSettings,
		utxoStore:           utxoStore,
		subtreeStore:        subtreeStore,
		blockchainClient:    blockchainClient,
		subtreeProcessor:    subtreeProcessor,
		txMetaEvictor:       options.txMetaEvictor,
		defaultMiningNBits:  defaultMiningBits,
		resetCh:             make(chan resetRequest, 2),
		reconcileCh:         make(chan struct{}, 1),
		currentRunningState: atomic.Value{},
		heartbeatInterval:   defaultHeartbeatInterval,
	}

	b.setCurrentRunningState(StateStarting)

	b.startupLoadHeld.Store(true)
	subtreeProcessor.SetUnminedLoading(true)

	// MoveForwardBlock and Reorg block the main loop for the whole call, so the
	// processor beats on the loop's behalf at each step that proves the work is
	// advancing. BeatIfStarted, not Beat: WaitForPendingBlocks also runs from
	// Start, before the loop owns the heartbeat (issue 1447).
	subtreeProcessor.SetProgressHook(b.heartbeat.BeatIfStarted)

	return b, nil
}

// endStartupLoad ends the loading state NewBlockAssembler set, once. Start calls it when its load
// phase ends and again on return, so the state clears on success and on every error path.
func (b *BlockAssembler) endStartupLoad() {
	if b.startupLoadHeld.CompareAndSwap(true, false) {
		b.subtreeProcessor.SetUnminedLoading(false)
	}
}

// HeldByUnminedLoad reports whether the held count reads full because the assembler is loading its
// unmined transactions, at startup, inside a reset, or while a failed reload waits for its retry.
func (b *BlockAssembler) HeldByUnminedLoad() bool {
	return b.subtreeProcessor.UnminedLoading()
}

// TxCount returns the total number of transactions in the assembler.
//
// Returns:
//   - uint64: Total transaction count
func (b *BlockAssembler) TxCount() uint64 {
	return b.subtreeProcessor.TxCount()
}

// QueueLength returns the number of transactions currently queued in the
// subtree processor's intake queue, not the number of batches.
//
// Returns:
//   - int64: Current queue length, in transactions
func (b *BlockAssembler) QueueLength() int64 {
	return b.subtreeProcessor.QueueLength()
}

// LastDequeueTime returns the wall-clock time the subtree processor's
// consumer goroutine last passed through its dequeue branch. See
// subtreeprocessor.Interface.LastDequeueTime for why this, not QueueLength
// alone, is what detects a stalled consumer.
//
// Returns:
//   - time.Time: last time the dequeue branch ran
func (b *BlockAssembler) LastDequeueTime() time.Time {
	return b.subtreeProcessor.LastDequeueTime()
}

// ConsumerStarted reports whether the subtree processor's consumer goroutine
// has been started. See subtreeprocessor.Interface.ConsumerStarted for why the
// stall signal needs this to avoid reporting every restart as an incident.
//
// Returns:
//   - bool: true once the consumer goroutine has been started
func (b *BlockAssembler) ConsumerStarted() bool {
	return b.subtreeProcessor.ConsumerStarted()
}

// ConsumerExited reports whether the subtree processor's consumer goroutine
// has exited. See subtreeprocessor.Interface.ConsumerExited for why a stalled
// consumer and a departed one need telling apart.
//
// Returns:
//   - bool: true once the consumer goroutine has exited
func (b *BlockAssembler) ConsumerExited() bool {
	return b.subtreeProcessor.ConsumerExited()
}

// QueueMaxItems returns the enforced (normalized) ingest-queue item cap, or a
// value <= 0 when the queue is unbounded.
//
// Returns:
//   - int64: The enforced item cap (<= 0 when unbounded)
func (b *BlockAssembler) QueueMaxItems() int64 {
	return b.subtreeProcessor.QueueMaxItems()
}

// MaxTransactionsInMemory returns the enforced limit on transactions held in
// memory, or a value <= 0 when there is no limit.
//
// Returns:
//   - int64: The enforced limit (<= 0 when unlimited)
func (b *BlockAssembler) MaxTransactionsInMemory() int64 {
	return b.subtreeProcessor.MaxTransactionsInMemory()
}

// QueueHeadAge returns how long the oldest queued batch has been waiting.
// It is a diagnostic gauge for dispatcher-stall visibility and returns 0 when
// the queue is empty.
//
// Returns:
//   - time.Duration: Age of the oldest queued batch, or 0 if empty
func (b *BlockAssembler) QueueHeadAge() time.Duration {
	return b.subtreeProcessor.QueueHeadAge()
}

// SubtreeCount returns the total number of subtrees.
//
// Returns:
//   - int: Total number of subtrees
func (b *BlockAssembler) SubtreeCount() int {
	return b.subtreeProcessor.SubtreeCount()
}

// GetChainedSubtrees returns all chained subtrees from the subtree processor.
//
// Returns:
//   - []*subtree.Subtree: Slice of chained subtrees
func (b *BlockAssembler) GetChainedSubtrees() []*subtree.Subtree {
	return b.subtreeProcessor.GetChainedSubtrees()
}

// GetChainedSubtreesTotalSize returns the total size in bytes of all chained subtrees.
// This uses atomic access and is safe to call from any context without channel-based
// synchronization, avoiding potential deadlocks.
//
// Returns:
//   - uint64: Total size in bytes of all chained subtrees
func (b *BlockAssembler) GetChainedSubtreesTotalSize() uint64 {
	return b.subtreeProcessor.GetChainedSubtreesTotalSize()
}

// defaultHeartbeatInterval is the idle-tick period every assembler starts with.
// Tests shrink the per-assembler field instead, so waiting several tick
// intervals costs milliseconds rather than tens of seconds.
const defaultHeartbeatInterval = 5 * time.Second

// effectiveHeartbeatInterval is the idle tick the listener goroutine will
// actually use. NewBlockAssembler always sets a positive interval, but the
// package builds &BlockAssembler{} literals in a lot of tests, and
// time.NewTicker panics on a non-positive interval from inside a goroutine,
// which takes the process down rather than failing a test.
func effectiveHeartbeatInterval(configured time.Duration) time.Duration {
	if configured <= 0 {
		return defaultHeartbeatInterval
	}

	return configured
}

// livenessTimeoutTooTight reports whether a configured liveness stall timeout
// sits close enough to the idle tick that it cannot tell an idle loop from a
// wedged one. Split out from the warning it drives so the rule can be tested
// without capturing log output. Zero or less means the check is disabled, which
// is never too tight.
func livenessTimeoutTooTight(stallTimeout, heartbeatInterval time.Duration) bool {
	return stallTimeout > 0 && stallTimeout <= 2*heartbeatInterval
}

// startChannelListeners initializes and starts all channel listeners for block assembly operations.
// It handles blockchain notifications, mining candidate requests, and reset operations.
// The listener goroutine also owns the liveness heartbeat, beating on every pass
// of its select so a wedged loop can be told apart from an idle one.
//
// Parameters:
//   - ctx: Context for cancellation
//
// Returns:
//   - error: Any error encountered subscribing to blockchain notifications
func (b *BlockAssembler) startChannelListeners(ctx context.Context) (err error) {
	// start a subscription for the best block header and the FSM state
	// this will be used to reset the subtree processor when a new block is mined
	b.blockchainSubscriptionCh, err = b.blockchainClient.Subscribe(ctx, blockchain.SubscriberBlockAssembler)
	if err != nil {
		return errors.NewProcessingError("[BlockAssembler] error subscribing to blockchain notifications: %v", err)
	}

	// Trigger an initial reconcile against the blockchain tip. After a crash
	// or any window where notifications were dropped, the persisted checkpoint
	// loaded by initState may lag the chain. processNewBlockAnnouncement's
	// reorg path replays missing blocks from the common ancestor; on a healthy
	// node it returns early when hashes match.
	b.triggerReconcile()

	heartbeatInterval := effectiveHeartbeatInterval(b.heartbeatInterval)

	// A liveness timeout at or below the idle tick cannot tell an idle loop from
	// a wedged one, so it would restart a healthy node. Warn rather than clamp:
	// the operator chose the value and silently overriding it would hide the
	// mistake (issue 1447).
	if stallTimeout := b.settings.BlockAssembly.LivenessStallTimeout; livenessTimeoutTooTight(stallTimeout, heartbeatInterval) {
		b.logger.Warnf("[BlockAssembler] blockassembly_livenessStallTimeout %s is not comfortably longer than the %s heartbeat interval: a healthy idle node may be reported as wedged and restarted", stallTimeout, heartbeatInterval)
	}

	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		// variables are defined here to prevent unnecessary allocations
		b.setCurrentRunningState(StateRunning)

		// Beat on every pass of the select, including the idle tick below, so an
		// idle loop still beats. Why that is the right signal: health.Heartbeat.
		heartbeatTicker := time.NewTicker(heartbeatInterval)
		defer heartbeatTicker.Stop()

		// First beat happens HERE, not at construction, so the heartbeat does
		// not age through the startup work before this point (health.Heartbeat
		// explains why). The first pass claims the heartbeat and every later
		// pass renews it. Work inside a single pass beats as it advances; which
		// steps beat is listed once, in the blockassembly_livenessStallTimeout
		// long description.
		for {
			b.heartbeat.Beat()

			select {
			case <-ctx.Done():
				b.logger.Infof("Stopping blockassembler as ctx is done")

				// A deliberate stop is not a wedge. On the OS-signal shutdown
				// path the health server stays up through the whole drain, so
				// without this the heartbeat would age past the timeout and the
				// probe would report a node that is stopping on purpose as
				// wedged. On Kubernetes that kills the container immediately
				// instead of letting the grace period finish the drain.
				b.heartbeat.Disable()

				// Saves after a pass are spaced out, so save the last position now. The
				// context is done, so the write gets a short one of its own.
				saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bestTipPositionShutdownSaveTimeout)
				b.saveBestTipPosition(saveCtx)
				cancel()

				// Note: We don't close blockchainSubscriptionCh here because we don't own it -
				// it's created by the blockchain client's Subscribe method
				return

			case <-heartbeatTicker.C:
				// Idle tick: proves the loop is alive without requiring work.
				// Also the polling point for a disk tx map post-commit storage
				// error (moveForwardBlock, reorgBlocks, dequeue, removeTx,
				// Stop, or reset's own reload): none of those call sites can
				// fail the operation that observed the error - it already
				// committed - so they request a reset instead, of which this
				// is the only reader. A reset reloads unmined transactions
				// from the UTXO store, the source of truth, curing any
				// phantom the storage error left in the filter.
				//
				//
				// One storage-triggered reset per fault: if that reset hits a
				// storage error itself, the node is degraded and requests are
				// consumed without resetting again, so a persistent disk fault
				// can't loop full reloads. A clean reset of any kind clears it.
				// A storage-triggered reset that failed before the tx map
				// rotation left its phantom in place and is retried here too.
				// Storage-triggered resets are paced by
				// storageResetMinInterval; a request arriving sooner waits.
				// A failed queue drain after a block, or in a catch-up, left
				// the txs it had dequeued in no subtree. Not a storage fault, so it resets
				// even while degraded, as a plain (not storage-triggered)
				// reset.
				b.retryFailedUnminedReload()

				if b.subtreeProcessor.TakeDrainResetRequested() {
					b.logger.Warnf("[BlockAssembler] a queue drain after a block or in a catch-up failed; resetting block assembly")
					b.resetAfterDrainFailure()
				}

				b.requeueRefusedReset()

				requested := b.subtreeProcessor.TakeResetRequested()
				if b.diskTxMapResetPending {
					b.diskTxMapResetPending = false
					requested = true
				}

				if requested {
					switch {
					case b.diskTxMapDegraded:
						b.logger.Debugf("[BlockAssembler] disk tx map degraded; not resetting for another post-commit storage error")
					case time.Since(b.lastStorageResetDone) < b.storageResetInterval():
						b.diskTxMapResetPending = true
					default:
						b.logger.Warnf("[BlockAssembler] disk tx map reported a storage error; resetting block assembly")

						// Stamped when queued too, so a tick before the reset
						// is picked up can't queue a second one.
						b.lastStorageResetDone = time.Now()
						b.resetStorageTriggered()
					}
				}

				// Wake a replay of the tip changes if none ran for
				// blockassembly_reconcileInterval: a dropped subscription
				// delivers no notification until it reconnects. The check
				// runs outside StateReconciling, so a mining candidate asked
				// for meanwhile is not an empty one, and a replay starts only
				// when the tip moved.
				b.wakeIdleReconcile(ctx)

			case resetReq := <-b.resetCh:
				b.setCurrentRunningState(StateResetting)
				b.handleResetRequests(ctx, resetReq)
				b.returnToRunning(ctx)

			case notification := <-b.blockchainSubscriptionCh:
				b.setCurrentRunningState(StateBlockchainSubscription)

				if b.takeBlockNotifications(notification) {
					b.processNewBlockAnnouncement(ctx)
				}

				b.returnToRunning(ctx)

			case <-b.reconcileCh:
				b.setCurrentRunningState(StateReconciling)
				b.processNewBlockAnnouncement(ctx)
				b.returnToRunning(ctx)
			} // select
		} // for
	}()

	return nil
}

// handleResetRequests runs one reset on behalf of first and of every request
// already queued in resetCh, and answers each of them with that reset's result.
//
// The queue is drained before the reset runs, and the flags are merged: the reset
// scans for unmined_since inconsistencies if any request asked for a full reset,
// validates inputs if any asked for it, and counts as storage-triggered if any
// was. Draining after the run instead would answer a queued validating or full
// request with nil although the reset that ran did neither. A request that arrives
// while the reset runs stays queued and gets its own reset on the next pass of the
// loop.
//
// Each ErrCh is buffered (cap 1) by its sender (resetWithOptions,
// resetStorageTriggered, resetAfterDrainFailure), which only logs a non-nil error.
func (b *BlockAssembler) handleResetRequests(ctx context.Context, first resetRequest) {
	batch := []resetRequest{first}

	// Every sender is a goroutine blocked on resetCh once its two slots are full,
	// and each receive lets the next one in, so drain until a receive would block
	// rather than counting len once: a count takes only the buffered two and
	// leaves the rest of a burst to run as resets of their own.
drain:
	for {
		select {
		case req := <-b.resetCh:
			batch = append(batch, req)
		default:
			break drain
		}
	}

	var fullReset, validateInputs, storageTriggered, operator bool

	for _, req := range batch {
		fullReset = fullReset || req.FullReset
		validateInputs = validateInputs || req.ValidateInputs
		storageTriggered = storageTriggered || req.StorageTriggered
		operator = operator || req.Operator
	}

	// While halted on a deep reorg only an operator's reset runs; the others are answered with
	// the halt and not owed, since the operator's reset does what they asked for.
	if b.DeepReorgHalted() && !operator {
		haltErr := b.deepReorgHaltedError()

		for _, req := range batch {
			if req.ErrCh != nil {
				req.ErrCh <- haltErr
			}
		}

		return
	}

	b.operatorResetRunning.Store(operator)
	defer b.operatorResetRunning.Store(false)

	// A reset refused earlier (resetOwed) runs with this one, so it does not run again. If this
	// one then fails before the rotation, the owed options go with it, as a failed reset's own
	// options always did; nothing asks for them again.
	owed := b.resetOwed
	b.resetOwed = nil

	if owed != nil {
		fullReset = fullReset || owed.FullReset
		validateInputs = validateInputs || owed.ValidateInputs
	}

	answer := func(err error) {
		for _, req := range batch {
			if req.ErrCh != nil {
				req.ErrCh <- err
			}
		}
	}

	b.skippedForkMarkRan = false

	// A reset traverses only its endpoint lineages. Keep the replay position so any
	// briefly winning branch outside those lineages is still replayed afterwards. Without a
	// replay position nothing replays them, so the reset owes the mark of skipped fork
	// transactions a move to the best header owes. As for that move, it is recorded first,
	// since the reset persists its new tip, and without the record the reset does not run.
	//
	// Owed work runs before the reset, whose reload takes in what it unmarks, so the pass
	// needs no second reload. Without a replay position the record is then written again
	// and the work owed again: the reset reads the best tip anew, and a block that became the
	// best tip in between is marked by the run that ends the pass. A run that does not finish
	// is not run a second time in the pass (runOwedSkippedForkWork).
	// A refused reset stays owed, since nothing else asks for it again: a storage-triggered one
	// as a reset that failed before the rotation (onResetDone), any other in resetOwed, which
	// the heartbeat queues again after its own back-off.
	refuse := func(err error) {
		b.skippedForkMarkPending = true
		b.noteSkippedForkMarkFailure(time.Now())
		prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_record").Inc()

		refused := errors.NewProcessingError("[BlockAssembler] reset refused: the mark of skipped fork transactions it would owe cannot be recorded", err)
		b.logger.Errorf("%v", refused)

		b.onResetDone(ctx, storageTriggered, subtreeprocessor.ResetResponse{}, refused)

		b.resetOwed = owed

		for _, req := range batch {
			if req.StorageTriggered {
				continue
			}

			if b.resetOwed == nil {
				b.resetOwed = &resetRequest{}
			}

			b.resetOwed.FullReset = b.resetOwed.FullReset || req.FullReset
			b.resetOwed.ValidateInputs = b.resetOwed.ValidateInputs || req.ValidateInputs
			b.resetOwed.Operator = b.resetOwed.Operator || req.Operator
		}

		// Its own back-off, so a mark that keeps failing for another reason, which pushes
		// skippedForkMarkRetryAt out on every pass, does not hold it back. It doubles while
		// refusals follow one another, the heartbeat's retry among them, which arrives as a new
		// request with resetOwed already cleared (requeueRefusedReset).
		if b.resetOwed != nil {
			if b.resetOwedWait == 0 {
				b.resetOwedWait = skippedForkMarkRetryBase
			} else {
				b.resetOwedWait = retry.CappedExponentialBackoff(b.resetOwedWait, 2, skippedForkMarkRetryMax)
			}

			b.resetOwedRetryAt = time.Now().Add(b.resetOwedWait)
		}

		b.drainPendingInvalidations(ctx)
		answer(refused)
	}

	wasPending := b.bestTipResetReplayPending.Load()
	if !b.bestTipPosKnown.Load() {
		if err := b.saveSkippedForkMark(ctx, true); err != nil {
			refuse(err)
			return
		}

		b.skippedForkMarkPending = true
	}

	if b.skippedForkWorkOwed() {
		if err := b.markSkippedForkTxs(ctx, true); err == nil && !b.bestTipPosKnown.Load() {
			if err = b.saveSkippedForkMark(ctx, true); err != nil {
				refuse(err)
				return
			}

			b.skippedForkMarkPending = true
			b.skippedForkMarkRan = false
		}
	}

	// Past the last refusal: the next refused reset starts its back-off over.
	b.resetOwedWait = 0

	// If FullReset requested, run lightweight consistency scan first
	if fullReset {
		if fixErr := b.fixUnminedSinceInconsistencies(ctx); fixErr != nil {
			b.logger.Errorf("[BlockAssembler] error fixing unmined_since inconsistencies: %v", fixErr)
		}
	}

	if b.bestTipPosKnown.Load() {
		b.bestTipResetReplayPending.Store(true)
	}
	resp, err := b.resetWithResponse(ctx, validateInputs)
	// The exemption covers the reset the operator asked for, not the replay and owed work that
	// follow it: those may move back past the retention again and must halt like any other.
	b.operatorResetRunning.Store(false)

	if err == nil && operator {
		err = b.clearDeepReorgHalt(ctx)
	}

	if err != nil && !resp.Rotated {
		// Nothing was discarded: block assembly is still on its old tip with its old pool,
		// and the ordinary replay from the unchanged position carries it forward.
		b.bestTipResetReplayPending.Store(wasPending)
	}

	if err != nil {
		// The failed reset is the pass's one attempt: the owed work, which may need a reload
		// that is a reset too, waits for the next pass or for the idle wake after a back-off,
		// counted once in the pass.
		if b.skippedForkWorkOwed() && !time.Now().Before(b.skippedForkMarkRetryAt) {
			b.noteSkippedForkMarkFailure(time.Now())
		}

		b.skippedForkMarkRan = true
	}
	// Judge the storage outcome of this reset before replay can return an
	// unrelated history error. A clean rotation still cured its disk fault.
	b.onResetDone(ctx, storageTriggered, resp, err)
	// The senders get the reset's own outcome. A failed replay afterwards is not a failed reset:
	// the pending history stays set, and the next pass replays it from the saved position
	// without resetting again.
	if err == nil && b.bestTipPosKnown.Load() {
		b.bestTipResetReplayPending.Store(true)

		if _, replayErr := b.replayBestTipChanges(ctx); replayErr != nil {
			b.logger.Errorf("[BlockAssembler] reset completed but pending tip changes need retrying: %v", replayErr)
			b.triggerReconcile()
		}
	}

	// The pass ends with the work a mark of skipped fork transactions owes, whether or not
	// there is a replay position, unless it ran the mark before the reset.
	b.runOwedSkippedForkWork(ctx)

	// The Reset path replays moveForward blocks through the same
	// conflict resolution, so it can queue refusals too. Unlike the
	// reorg path this does not run inside processNewBlockAnnouncement,
	// so nothing else would drain them until the next block arrives.
	b.drainPendingInvalidations(ctx)

	answer(err)
}

// triggerReconcile asks the channel listener to run processNewBlockAnnouncement.
// The send is non-blocking — reconcileCh is buffered cap 1 and acts as a
// coalescing signal, so concurrent triggers fold into a single pass.
func (b *BlockAssembler) triggerReconcile() {
	select {
	case b.reconcileCh <- struct{}{}:
	default:
	}
}

// takeBlockNotifications takes first and every notification already queued behind it, and
// reports whether any of them calls for a replay pass. One pass covers them all, since it reads
// every block better than the replay position. During initial sync notifications queue up while
// block assembly works, and a pass per notification would cost calls to the blockchain service
// for each one that finds nothing new. A BlockMinedUnset notification means a block was
// invalidated, which may have set the low-water mark, so the next pass reads it.
func (b *BlockAssembler) takeBlockNotifications(first *blockchain.Notification) bool {
	replay := false

	take := func(notification *blockchain.Notification) {
		if notification == nil {
			return
		}

		switch notification.Type {
		case model.NotificationType_Block:
			replay = true
		case model.NotificationType_BlockMinedUnset:
			b.bestTipLowWaterQuiet.Store(false)
			replay = true
		}
	}

	take(first)

	for queued := len(b.blockchainSubscriptionCh); queued > 0; queued-- {
		select {
		case notification, ok := <-b.blockchainSubscriptionCh:
			if !ok {
				return replay
			}

			take(notification)
		default:
			return replay
		}
	}

	return replay
}

// reset performs a full reset of the block assembler state by clearing all subtrees and reloading from blockchain.
//
// This is the "nuclear option" for handling blockchain reorganizations and is used when:
//  1. Large reorgs (>= CoinbaseMaturity blocks AND height > 1000, or >= the UTXO retention at any height)
//     where incremental reorg is too expensive or the moveForward txs may already be pruned
//  2. Failed reorgs where subtreeProcessor.Reorg() encountered errors
//  3. Reorgs involving invalid blocks that require clean state
//
// The reset process:
// 1. Waits for BlockValidation background jobs to complete (WaitForPendingBlocks)
//   - Ensures all blocks have mined_set=true
//   - Invalid blocks: Already have block_ids removed, unmined_since set
//   - moveForward blocks: Already have unmined_since cleared (processed with onLongestChain=true)
//
// 2. Marks transactions from moveBackBlocks as NOT on longest chain (sets unmined_since)
//   - These blocks were on main chain but are now on side chain
//   - They still have mined_set=true (won't be re-processed by BlockValidation)
//   - Must explicitly mark their transactions as unmined
//
// 3. Calls subtreeProcessor.Reset() to clear all subtrees
//
// 4. Calls loadUnminedTransactions() which:
//   - Loads all transactions with unmined_since set into block assembly
//   - Fixes any data inconsistencies (transactions with block_ids on main but unmined_since incorrectly set)
//
// Key insight: BlockValidation handles moveForward and invalid blocks via background jobs.
// reset() only needs to handle moveBack blocks that won't be re-processed.
//
// Parameters:
//   - ctx: Context for cancellation
//
// Returns:
//   - error: Any error encountered during reset
func (b *BlockAssembler) reset(ctx context.Context, validateInputs ...bool) error {
	_, err := b.resetWithResponse(ctx, validateInputs...)
	return err
}

// resetExistenceChunkSize bounds one BatchDecorate call in dropPrunedTxs.
const resetExistenceChunkSize = 10_000

// dropPrunedTxs returns hashes without the ones the UTXO store reports as not
// found (pruned), in order. Any other per-tx error is no evidence the record is
// gone, and no answer either: it is returned, as a failing lookup call or a
// cancelled ctx is. Keeping such a hash would mark a transaction the check
// against the best chain cannot read back, and dropping it would leave a live tx
// flagged mined while its block is off the chain.
func (b *BlockAssembler) dropPrunedTxs(ctx context.Context, hashes []chainhash.Hash) ([]chainhash.Hash, error) {
	kept := make([]chainhash.Hash, 0, len(hashes))
	pruned := 0

	for start := 0; start < len(hashes); start += resetExistenceChunkSize {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		b.heartbeat.BeatIfStarted()

		chunk := hashes[start:min(start+resetExistenceChunkSize, len(hashes))]

		unresolved := make([]*utxo.UnresolvedMetaData, len(chunk))
		for i := range chunk {
			unresolved[i] = &utxo.UnresolvedMetaData{Hash: chunk[i], Idx: i}
		}

		if err := b.utxoStore.BatchDecorate(ctx, unresolved, fields.UnminedSince); err != nil {
			return nil, err
		}

		for i, u := range unresolved {
			switch {
			case u.Err == nil:
				kept = append(kept, chunk[i])
			case errors.Is(u.Err, errors.ErrTxNotFound):
				pruned++
			default:
				return nil, errors.NewProcessingError("[Reset] error looking up moveBack transaction %s", chunk[i], u.Err)
			}
		}
	}

	if pruned > 0 {
		b.logger.Warnf("[BlockAssembler][Reset] moveBack transactions before the unmined mark: %d pruned (no record) left out", pruned)
	}

	return kept, nil
}

// resetWithResponse is reset, also returning the subtree processor's reset
// response for onResetDone: the zero value when reset failed before reaching
// the subtree processor, so before the tx map rotation.
func (b *BlockAssembler) resetWithResponse(ctx context.Context, validateInputs ...bool) (subtreeprocessor.ResetResponse, error) {
	var resp subtreeprocessor.ResetResponse

	bestBlockchainBlockHeader, meta, err := b.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return resp, errors.NewProcessingError("[Reset] error getting best block header", err)
	}

	return b.resetToBlockWithResponse(ctx, bestBlockchainBlockHeader, meta.Height, validateInputs...)
}

// resetToBlockWithResponse rebuilds assembly at the requested block, which may be a
// historical winner being replayed rather than the blockchain service's current tip.
func (b *BlockAssembler) resetToBlockWithResponse(ctx context.Context, bestBlockchainBlockHeader *model.BlockHeader, targetHeight uint32, validateInputs ...bool) (subtreeprocessor.ResetResponse, error) {
	var resp subtreeprocessor.ResetResponse

	operator := b.operatorResetRunning.Load()
	if b.DeepReorgHalted() && !operator {
		return resp, b.deepReorgHaltedError()
	}

	// reset the block assembly
	hash, h := b.CurrentBlock()
	b.logger.Warnf("[BlockAssembler][Reset] resetting: %d: %s -> %d: %s", h, hash.Hash(), targetHeight, bestBlockchainBlockHeader.String())

	moveBackBlocksWithMeta, moveForwardBlocksWithMeta, err := b.getReorgBlocks(ctx, bestBlockchainBlockHeader, targetHeight)
	if err != nil {
		return resp, errors.NewProcessingError("[Reset] error getting reorg blocks", err)
	}

	// Every reset reloads the mempool from the store, so one that moves back at least the UTXO
	// retention would quietly drop what the pruner deleted. It halts instead, unless an operator
	// asked for it. Every path to a reset, a deep reorg in handleReorg included, comes here.
	if movedBack := movedBackCount(moveBackBlocksWithMeta, moveForwardBlocksWithMeta); !operator && deepReorgNeedsHalt(movedBack, b.settings.GetUtxoStoreBlockHeightRetention()) {
		return resp, b.haltForDeepReorg(ctx, bestBlockchainBlockHeader, targetHeight, movedBack, len(moveForwardBlocksWithMeta))
	}

	b.lowerProcessedBlockBelow(moveBackBlocksWithMeta)

	// Fast-forward reset is safe when the whole forward range is at/below the
	// highest checkpoint: these are the genuine historical blocks, whose
	// canonicality is guaranteed by PoW plus upstream checkpoint enforcement
	// (which keeps a non-canonical sub-checkpoint block from ever reaching
	// reset), so the per-block conflicting-transaction processing in the
	// SubtreeProcessor reset is unnecessary.
	//
	// This is the same checkpoint-trust idea blockvalidation uses for
	// skipDifficultyCheck / quickValidate, but it goes a step further: the quick
	// validation path still runs a pre-storage checkParentExistsOnChain
	// double-spend check, whereas this path waives conflict handling for the
	// forward range entirely. The safety therefore rests on these being the real
	// historical chain (gated by the checkpoint), not on the height test alone.
	//
	// Testing targetHeight (the target tip) alone is sufficient: it is the max
	// height of the forward range, so targetHeight <= checkpoint implies every
	// forward block is <= checkpoint. A range that straddles the checkpoint has
	// targetHeight > checkpoint and takes the full path.
	highestCheckpoint := blockchain.HighestCheckpointHeight(b.settings.ChainCfgParams.Checkpoints)
	useFastForwardReset := targetHeight <= highestCheckpoint

	currentHeight := targetHeight

	moveBackBlocks := make([]*model.Block, len(moveBackBlocksWithMeta))
	for i, withMeta := range moveBackBlocksWithMeta {
		moveBackBlocks[i] = withMeta.block
	}

	moveForwardBlocks := make([]*model.Block, len(moveForwardBlocksWithMeta))
	for i, withMeta := range moveForwardBlocksWithMeta {
		moveForwardBlocks[i] = withMeta.block
	}

	b.logger.Warnf("[BlockAssembler][Reset] resetting to new best block header: %d", targetHeight)

	// make sure we have processed all pending blocks before resetting
	if err = b.subtreeProcessor.WaitForPendingBlocks(ctx); err != nil {
		return resp, errors.NewProcessingError("[Reset] error waiting for pending blocks", err)
	}

	// Best-effort wait for BlockValidation to finish processing any invalid moveBack blocks.
	// InvalidateBlock sets mined_set=false and sends a BlockMinedUnset notification.
	// BlockValidation's setTxMinedStatus(unsetMined=true) processes that notification
	// asynchronously — it unsets the mined status for the block's transactions (sets
	// unmined_since) and then sets mined_set=true. We wait for that to complete before
	// loadUnminedTransactions so those txs have unmined_since set and can be recovered.
	// On failure (except context cancellation), we proceed anyway — some txs may not
	// be recovered in this reset cycle but will be picked up on subsequent resets.
	for _, blockWithMeta := range moveBackBlocksWithMeta {
		if blockWithMeta.meta.Invalid {
			blockHash := blockWithMeta.block.Hash()
			b.logger.Infof("[BlockAssembler][Reset] waiting for invalid block %s to be processed by BlockValidation", blockHash.String())
			if waitErr := b.waitForBlockMinedSet(ctx, blockHash); waitErr != nil {
				if ctx.Err() != nil {
					return resp, errors.NewProcessingError("[Reset] context cancelled while waiting for invalid block mined_set", waitErr)
				}
				b.logger.Warnf("[BlockAssembler][Reset] gave up waiting for invalid block %s mined_set: %v (proceeding anyway — txs may be recovered on next reset)", blockHash.String(), waitErr)
			}
		}
	}

	// Mark moveBack transactions as unmined (set unmined_since)
	//
	// Division of Responsibility During Reorg:
	// - Invalid blocks: BlockValidation handles via background job (unsetMined=true removes block_ids, sets unmined_since)
	// - moveForward blocks (side→main): BlockValidation handles via background job (mined_set=false → processes with onLongestChain=true → clears unmined_since)
	// - moveBack blocks (main→side): reset() handles HERE (sets unmined_since)
	//
	// Why moveBack needs explicit handling:
	// - These blocks were on main chain (unmined_since=NULL, mined_set=true)
	// - Reorg moved them to side chain
	// - BlockValidation won't re-process them (mined_set still true, not in GetBlocksMinedNotSet queue)
	// - No background job will update them
	// - Must explicitly mark their transactions as unmined here
	//
	// Why we DON'T handle moveForward:
	// - moveForward blocks have mined_set=false (newly processed or re-validated)
	// - BlockValidation background job processes them
	// - Calls setTxMinedStatus with onLongestChain=CheckBlockIsInCurrentChain() = true
	// - unmined_since is automatically cleared
	// - No action needed from reset()
	if len(moveBackBlocksWithMeta) > 0 {
		// Net unmined = the transactions of the moveBack blocks that no moveForward
		// block has. They are ALSO in the new main chain when a moveForward block has
		// them, and BlockValidation handles those. The set is computed in bounded
		// memory, on disk when the moveForward blocks are too large to hold: a reset
		// can span billions of transactions. A failed mark fails the reset here,
		// before the tx map rotation.
		if err = b.markNetUnminedMoveBackTxs(ctx, moveBackBlocksWithMeta, moveForwardBlocksWithMeta); err != nil {
			return resp, err
		}
	}

	shouldValidateInputs := len(validateInputs) > 0 && validateInputs[0]

	// reloadRan is set once the reload inside postProcessFn has returned, to tell a reset that failed
	// before it from one that failed after it.
	var reloadRan atomic.Bool

	// define a post process function to be called after the reset is complete, but before we release the lock
	// in the for/select in the subtreeprocessor
	postProcessFn := func() error {
		// The reload rebuilds the template under the target's rules and keeps out every
		// transaction validated under other ones, re-deriving which from the UTXO store.
		b.subtreeProcessor.SetTxEra(currentHeight + 1)

		finishDropped := b.subtreeProcessor.RestartDroppedTxs()

		// reload the unmined transactions
		err = b.loadUnminedTransactions(ctx, true, shouldValidateInputs)
		reloadRan.Store(true)

		finishDropped(err == nil)

		if err != nil {
			// The reset has already cleared the subtrees, so the mempool is out of every
			// template until a load succeeds. The callers only log this error, so the retry
			// is queued here rather than left to an operator.
			if ctx.Err() == nil {
				b.noteFailedUnminedReload(shouldValidateInputs)
			}

			return errors.NewProcessingError("[Reset] error loading unmined transactions", err)
		}

		b.clearPendingUnminedReload(shouldValidateInputs)

		// Drop any in-flight children of cascaded conflicting parents from
		// the input queue before the existing post-postProcess drain runs
		// and before default-case dequeue resumes. Report-only: this runs
		// inside reset's postProcess, after reset has already committed.
		_ = b.drainUnminedDropHashes("drainQueue_reset_reload", true) // report-only: never returns a non-nil error for isReload=true

		return nil
	}

	baBestBlockHeader, baHeight := b.CurrentBlock()

	// Update the internal best block reference before SubtreeProcessor.Reset runs the
	// postProcessFn (which calls loadUnminedTransactions). Without this, CurrentBlock()
	// still returns the pre-reorg tip — which may be an invalidated block. That causes
	// loadUnminedTransactions to include the invalid block's ID in bestBlockHeaderIDsMap,
	// incorrectly skipping transactions from the invalidated block as "already mined".
	//
	// If SubtreeProcessor.Reset fails, setBestBlockHeader below overwrites this with the
	// subtree processor's fallback state. The intermediate value only affects
	// loadUnminedTransactions (inside postProcessFn), where the target chain is correct.
	b.bestBlock.Store(&BestBlockInfo{
		Header: bestBlockchainBlockHeader,
		Height: currentHeight,
	})

	// Heights for every block the subtree processor can legitimately be parked on
	// once the reset below has run, built before the attempt so the failure path
	// does not depend on a lookup that can itself fail. See resetBlockHeights.
	resetHeights := resetBlockHeights(bestBlockchainBlockHeader, currentHeight, moveBackBlocksWithMeta, moveForwardBlocksWithMeta)

	wasIncomplete, wasPending := b.bestTipResetIncomplete.Load(), b.bestTipResetReplayPending.Load()
	if b.bestTipPosKnown.Load() {
		b.bestTipResetIncomplete.Store(true)
		b.bestTipResetReplayPending.Store(true)
	}

	b.poolResets.Add(1)

	resp = b.subtreeProcessor.Reset(baBestBlockHeader, moveBackBlocks, moveForwardBlocks, useFastForwardReset, postProcessFn)

	// A reset that emptied the pool and failed before its reload ran, or in it, left no note of
	// the missing pool: the one inside postProcessFn runs only when the reload returns an error.
	if resp.Err != nil && resp.Rotated && !reloadRan.Load() && ctx.Err() == nil {
		b.noteFailedUnminedReload(shouldValidateInputs)
	}

	// The count ends after the note, so a candidate that read data around the reset sees either the
	// flag or a changed count.
	b.poolResets.Add(1)

	if resp.Err != nil {
		b.logger.Errorf("[BlockAssembler][Reset] resetting error resetting subtree processor: %v", resp.Err)

		if !resp.Rotated {
			// The subtree processor failed before its tx map rotation, so it still holds its
			// old tip, subtrees and pool. Nothing was discarded that a replay must rebuild.
			b.bestTipResetIncomplete.Store(wasIncomplete)
			b.bestTipResetReplayPending.Store(wasPending)
		}
		// something went wrong, we need to set the best block header in the block assembly to be the
		// same as the subtree processor's best block header
		stpHeader := b.subtreeProcessor.GetCurrentBlockHeader()
		if stpHeader == nil {
			// Nothing to realign to at all. Restore the pre-reset tip for the
			// same reason as the unresolvable-height branch below.
			b.setBestBlockHeader(baBestBlockHeader, baHeight)
			return resp, errors.NewProcessingError("[Reset] subtree processor has no current block header after a failed reset", resp.Err)
		}

		// Resolve the height locally first. Every entry in resetHeights came from
		// a BlockHeaderMeta this reset already fetched, so it is exactly as
		// authoritative as the GetBlockHeader lookup below — and it cannot fail,
		// which is what keeps a partially-applied reset out of the branch that
		// has to guess between two tips.
		stpHeight, resolved := resetHeights[*stpHeader.Hash()]
		if !resolved {
			_, stpHeaderMeta, err := b.blockchainClient.GetBlockHeader(ctx, stpHeader.Hash())
			if err != nil {
				// The subtree processor is parked on a block this reset never
				// saw and the blockchain client cannot place it either, so
				// block assembly cannot be pointed at what the processor
				// actually holds.
				//
				// Restore the pre-reset tip rather than leaving the optimistic
				// write from the top of reset(). That is not a claim the
				// pre-reset tip still matches the coinbase state: a reset with
				// moveBack blocks deletes their coinbases before most of the
				// ways it can fail, and a reset that aborts before
				// processCoinbaseUtxos leaves the new tip's coinbases
				// uncreated, so after a partial reset neither tip is reliably
				// consistent. It is chosen because it is the only one of the
				// two that is guaranteed to differ from the chain tip, and that
				// difference is what makes the next reconcile fire. Leaving the
				// optimistic write parks the pointer level with the chain tip,
				// where the "tips equal" short-circuit strands the divergence
				// with nothing left to trigger a retry. Being behind is
				// recoverable; being wrongly level is not.
				b.setBestBlockHeader(baBestBlockHeader, baHeight)
				return resp, errors.NewProcessingError("[Reset] error getting best block header meta", err)
			}

			stpHeight = stpHeaderMeta.Height
		}

		// set the new height based on the best block header from the subtree processor
		bestBlockchainBlockHeader = stpHeader
		currentHeight = stpHeight

		b.setBestBlockHeader(bestBlockchainBlockHeader, currentHeight)

		// Realigning is the right state to land on, but it is not a reset. Falling
		// through from here would run SetState, log "resetting block assembler
		// DONE" and return nil, so a caller whose reset never rebuilt the subtree
		// processor's state would be told it succeeded -- and a failed reset is
		// the drift this whole recovery exists to undo. Report it instead, so the
		// return value and the Errorf above agree with each other. The two
		// branches above already return without persisting state for the same
		// reason.
		return resp, errors.NewProcessingError("[Reset] subtree processor reset failed; block assembly realigned to %s at height %d", stpHeader.Hash().String(), currentHeight, resp.Err)
	}

	b.setBestBlockHeader(bestBlockchainBlockHeader, currentHeight)
	b.setProcessedBlock(bestBlockchainBlockHeader, currentHeight)

	if err = b.SetState(ctx); err != nil {
		return resp, errors.NewProcessingError("[Reset] error setting state", err)
	}

	_, height := b.CurrentBlock()
	prometheusBlockAssemblyCurrentBlockHeight.Set(float64(height))

	b.bestTipResetIncomplete.Store(false)

	b.logger.Warnf("[BlockAssembler][Reset] resetting block assembler DONE")

	return resp, nil
}

// resetBlockHeights maps the hash of every block a reset can leave the subtree
// processor parked on to that block's authoritative height.
//
// The reset's failure path has to point block assembly at whatever the subtree
// processor actually holds, and the processor stores a bare header with no
// height — so resolving that height used to need a blockchain round-trip that
// can itself fail. When it did fail there was no good answer left: after a
// partially-applied reset neither the pre-reset tip nor the new tip is reliably
// consistent with the coinbase state.
//
// Every height here comes from a BlockHeaderMeta the blockchain client already
// returned during this same reset, so a hit is exactly as authoritative as the
// lookup it saves. model.Block.Height is deliberately not used as a source:
// it is documented as possibly-unset, and SubtreeProcessor already has to repair
// it with a blockchain lookup of its own.
//
// The covered set is every header the reset writes: the target tip, each
// moveForward block (finalizeBlockProcessing stores each one as it is applied),
// each moveBack block (the pre-reset tip is moveBack[0]), and the common
// ancestor, which the reset settles on when it moves back without moving
// forward. When both sides are empty the pointer cannot move, so there is
// nothing to resolve.
func resetBlockHeights(targetHeader *model.BlockHeader, targetHeight uint32, moveBack, moveForward []blockWithMeta) map[chainhash.Hash]uint32 {
	heights := make(map[chainhash.Hash]uint32, len(moveBack)+len(moveForward)+2)

	if targetHeader != nil {
		heights[*targetHeader.Hash()] = targetHeight
	}

	add := func(blocks []blockWithMeta) {
		for _, blockWithMeta := range blocks {
			if blockWithMeta.block == nil || blockWithMeta.block.Header == nil || blockWithMeta.meta == nil {
				continue
			}

			heights[*blockWithMeta.block.Header.Hash()] = blockWithMeta.meta.Height
		}
	}

	add(moveBack)
	add(moveForward)

	// The common ancestor is the parent of the lowest block on whichever side of
	// the fork is populated: moveBack descends from block assembly's tip, and
	// moveForward ascends to the new tip.
	var lowest *blockWithMeta

	switch {
	case len(moveBack) > 0:
		lowest = &moveBack[len(moveBack)-1]
	case len(moveForward) > 0:
		lowest = &moveForward[0]
	}

	if lowest != nil && lowest.block != nil && lowest.block.Header != nil &&
		lowest.block.Header.HashPrevBlock != nil && lowest.meta != nil && lowest.meta.Height > 0 {
		heights[*lowest.block.Header.HashPrevBlock] = lowest.meta.Height - 1
	}

	return heights
}

// waitForBlockMinedSet polls until the given block has mined_set=true, indicating
// that BlockValidation's setTxMinedStatus has completed for it.
// Non-retriable errors (e.g., block not found) cause an immediate return rather
// than burning the full retry budget.
func (b *BlockAssembler) waitForBlockMinedSet(ctx context.Context, blockHash *chainhash.Hash) error {
	retryCtx, retryCancel := context.WithCancel(ctx)
	defer retryCancel()

	var nonRetriableErr error

	_, err := retry.Retry(retryCtx, b.logger, func() (bool, error) {
		isMined, err := b.blockchainClient.GetBlockIsMined(retryCtx, blockHash)

		// An answered poll is progress for liveness, a failed call is not: see
		// the blockassembly_livenessStallTimeout long description (issue 1447).
		if err == nil {
			b.heartbeat.BeatIfStarted()
		}

		if err != nil {
			// Short-circuit on non-retriable errors (block doesn't exist in DB)
			if errors.Is(err, errors.ErrBlockNotFound) {
				nonRetriableErr = errors.NewProcessingError(
					"[waitForBlockMinedSet] block %s not found — cannot wait for mined_set", blockHash.String(), err)
				retryCancel()
				return false, nonRetriableErr
			}
			return false, err
		}
		if !isMined {
			return false, errors.NewBlockParentNotMinedError(
				"[waitForBlockMinedSet] block %s mined_set not yet true", blockHash.String())
		}
		return true, nil
	},
		retry.WithMessage("[BlockAssembler][Reset] waitForBlockMinedSet "+blockHash.String()),
		retry.WithBackoffDurationType(b.settings.BlockValidation.IsParentMinedRetryBackoffDuration),
		retry.WithRetryCount(b.settings.BlockValidation.IsParentMinedRetryMaxRetry),
		retry.WithExponentialBackoff(),
		retry.WithBackoffFactor(2.0),
		retry.WithMaxBackoff(2*time.Second),
	)

	if nonRetriableErr != nil {
		return nonRetriableErr
	}
	return err
}

// processNewBlockAnnouncement brings block assembly to the chain's best tip. Every block
// notification and every reconcile wake-up lands here, and the notification's own block is
// not read: the blocks that sort better than the replay position are.
//
// It moves through every valid block that sorts better than the last one block assembly
// handled, in the blockchain store's best-tip order, and from the low-water mark the store
// records when the tip drops (replayBestTipChanges), so a branch that was the best chain only
// briefly is moved forward and back like any other, even when block assembly was busy while
// it won and lost. Against a blockchain service without that order it follows the best
// header, as before.
//
// Parameters:
//   - ctx: Context for cancellation
func (b *BlockAssembler) processNewBlockAnnouncement(ctx context.Context) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "processNewBlockAnnouncement",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockAssemblerUpdateBestBlock),
		tracing.WithLogMessage(b.logger, "[processNewBlockAnnouncement] called"),
	)
	defer func() {
		b.setCurrentRunningState(StateRunning)

		deferFn()
	}()

	// Halted on a deep reorg: block assembly stays on its tip until an operator resets it, and
	// the halt was logged once when it began.
	if b.DeepReorgHalted() {
		return
	}

	// Drain on every exit path, including the error returns below: a refusal is
	// recorded during block movement, and the block still needs invalidating
	// even if a later step of this round failed. Cheap when empty (one mutex
	// acquisition), and it must run AFTER movement, never during it.
	defer b.drainPendingInvalidations(ctx)

	// Whatever path this pass takes, it ends with the work a mark of skipped fork transactions
	// owes (deferred after the drain, so it runs before it).
	b.skippedForkMarkRan = false
	defer b.runOwedSkippedForkWork(ctx)

	b.lastBestTipReplay.Store(time.Now().UnixNano())

	b.tipSeenAt = time.Now()
	defer func() { b.tipSeenAt = time.Time{} }()

	if !b.followBestTipChanges(ctx) {
		// Nothing left to move to. A settle that failed after the last block move is retried
		// here, on the tip block assembly is on: no new block would otherwise retry it.
		b.retryUnsettledTemplate(ctx)

		return
	}

	// Use context-aware logger for trace correlation
	ctxLogger := b.logger.WithTraceContext(ctx)

	bestBlockchainBlockHeader, bestBlockchainBlockHeaderMeta, err := b.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		ctxLogger.Errorf("[BlockAssembler] error getting best block header: %v", err)
		return
	}

	before, _ := b.CurrentBlock()

	// Following the best header owes a mark of the fork blocks it skips when it moves the tip.
	// The move persists block assembly's new tip, so the mark is recorded first: a crash right
	// after the move still finishes it at the next start. Without that record block assembly
	// does not move, and the pending run wakes the next pass after a back-off. With no move the
	// mark a replay give-up owes is recorded already (followBestTipChanges), and the pass ends
	// with it (runOwedSkippedForkWork), unless a failed reset was the pass's one attempt; the
	// idle wake then runs it after the back-off.
	if before == nil || !bestBlockchainBlockHeader.Hash().IsEqual(before.Hash()) {
		if err = b.saveSkippedForkMark(ctx, true); err != nil {
			b.skippedForkMarkPending = true
			b.noteSkippedForkMarkFailure(time.Now())
			prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_record").Inc()
			b.logger.Errorf("[BlockAssembler] not following the best header to %s, the mark of skipped fork transactions it would owe cannot be recorded, retrying at %s: %v", bestBlockchainBlockHeader.Hash(), b.skippedForkMarkRetryAt.Format(time.RFC3339), err)

			// The failure is this pass's one attempt (runOwedSkippedForkWork).
			b.skippedForkMarkRan = true

			return
		}

		b.skippedForkMarkPending = true
	}

	// A move that ran a reset ends on the best tip as well (errBestTipReset is the replay's
	// version of the same outcome).
	if err = b.moveToBlock(ctx, bestBlockchainBlockHeader, bestBlockchainBlockHeaderMeta); err != nil && !errors.Is(err, errors.ErrBlockAssemblyReset) {
		// The pending mark keeps the idle wake retrying the move, after a back-off. The
		// failure is this pass's one attempt (runOwedSkippedForkWork).
		b.noteSkippedForkMarkFailure(time.Now())
		b.skippedForkMarkRan = true
	}
}

// moveToBlock moves block assembly from its tip to the given block by the shortest path
// through their common ancestor: a single move-forward, a catch-up, an in-memory reorg, or a
// full reset. The block need not be the best tip: the replay passes each block that may
// have been the best tip in turn. On success block assembly's tip is the block and its
// state is persisted.
//
// It logs and counts its own failures, and returns the error so the replay can stop at the
// failed change. An ErrBlockAssemblyReset means a reset successfully rebuilt assembly on this block.
func (b *BlockAssembler) moveToBlock(ctx context.Context, bestBlockchainBlockHeader *model.BlockHeader, bestBlockchainBlockHeaderMeta *model.BlockHeaderMeta) (err error) {
	ctxLogger := b.logger.WithTraceContext(ctx)

	ctxLogger.Infof("[BlockAssembler][%s] new best block header: %d", bestBlockchainBlockHeader.Hash(), bestBlockchainBlockHeaderMeta.Height)

	defer ctxLogger.Infof("[BlockAssembler][%s] new best block header: %d DONE", bestBlockchainBlockHeader.Hash(), bestBlockchainBlockHeaderMeta.Height)

	prometheusBlockAssemblyBestBlockHeight.Set(float64(bestBlockchainBlockHeaderMeta.Height))

	bestBlockAccordingToBlockAssembly, bestBlockAccordingToBlockAssemblyHeight := b.CurrentBlock()
	bestBlockAccordingToBlockchain := bestBlockchainBlockHeader

	ctxLogger.Debugf("[BlockAssembler] best block header according to blockchain: %d: %s", bestBlockchainBlockHeaderMeta.Height, bestBlockAccordingToBlockchain.Hash())
	ctxLogger.Debugf("[BlockAssembler] best block header according to block assembly : %d: %s", bestBlockAccordingToBlockAssemblyHeight, bestBlockAccordingToBlockAssembly.Hash())

	// Publish how far block assembly is behind the chain tip so a stall is alertable
	// without a human watching external chain-tip monitoring (issue #980, Bug B). This
	// is a pure height delta: it stays elevated while BA lags on a normal catch-up and
	// is reset to zero on the successful-advance path at the end of this function. It
	// reads 0 for an equal-height reorg stall (tip hash differs but height matches) —
	// processing_stuck_total{reason} is the signal for that case.
	if lag := int64(bestBlockchainBlockHeaderMeta.Height) - int64(bestBlockAccordingToBlockAssemblyHeight); lag > 0 {
		prometheusBlockAssemblyTipLagBlocks.Set(float64(lag))
	} else {
		prometheusBlockAssemblyTipLagBlocks.Set(0)
	}

	switch {
	case bestBlockAccordingToBlockchain.Hash().IsEqual(bestBlockAccordingToBlockAssembly.Hash()):
		ctxLogger.Infof("[BlockAssembler][%s] best block header is the same as the current best block header: %s", bestBlockchainBlockHeader.Hash(), bestBlockAccordingToBlockAssembly.Hash())

		// A settle that failed after the last block move is retried here, on the same tip.
		b.retryUnsettledTemplate(ctx)

		return nil

	case !bestBlockchainBlockHeader.HashPrevBlock.IsEqual(bestBlockAccordingToBlockAssembly.Hash()):
		moveBackBlocksWithMeta, moveForwardBlocksWithMeta, err := b.getReorgBlocks(ctx, bestBlockchainBlockHeader, bestBlockchainBlockHeaderMeta.Height)
		if err != nil {
			ctxLogger.Errorf("[BlockAssembler][%s] error fetching blocks for reorg/catch-up decision: %v", bestBlockchainBlockHeader.Hash(), err)
			prometheusBlockAssemblyProcessingStuck.WithLabelValues("reorg_blocks_fetch").Inc()
			return err
		}

		if len(moveBackBlocksWithMeta) == 0 {
			// Pure catch-up — advance one block at a time, no Reset path.
			ctxLogger.Infof("[BlockAssembler][%s] catching up %d block(s), not a reorg: %s", bestBlockchainBlockHeader.Hash(), len(moveForwardBlocksWithMeta), bestBlockAccordingToBlockAssembly.Hash())
			b.setCurrentRunningState(StateMovingUp)

			if err = b.handleCatchUp(ctx, moveForwardBlocksWithMeta); err != nil {
				if subtreeprocessor.IsResetRequired(err) {
					return b.resetAfterRefusedMove(ctx, bestBlockchainBlockHeader, bestBlockchainBlockHeaderMeta.Height, "catchup", err)
				}

				ctxLogger.Errorf("[BlockAssembler][%s] error catching up: %v", bestBlockchainBlockHeader.Hash(), err)
				prometheusBlockAssemblyProcessingStuck.WithLabelValues("catchup").Inc()
				return err
			}
		} else {
			ctxLogger.Infof("[BlockAssembler][%s] best block header is not the same as the previous best block header, reorging: %s", bestBlockchainBlockHeader.Hash(), bestBlockAccordingToBlockAssembly.Hash())
			b.setCurrentRunningState(StateReorging)

			if err = b.handleReorg(ctx, bestBlockchainBlockHeader, bestBlockchainBlockHeaderMeta.Height); err != nil {
				if errors.Is(err, errors.ErrBlockAssemblyReset) {
					// only warn about the reset
					ctxLogger.Warnf("[BlockAssembler][%s] error handling reorg: %v", bestBlockchainBlockHeader.Hash(), err)
				} else {
					ctxLogger.Errorf("[BlockAssembler][%s] error handling reorg: %v", bestBlockchainBlockHeader.Hash(), err)
					prometheusBlockAssemblyProcessingStuck.WithLabelValues("reorg").Inc()
				}

				return err
			}
		}
	default:
		ctxLogger.Infof("[BlockAssembler][%s] best block header is the same as the previous best block header, moving up: %s", bestBlockchainBlockHeader.Hash(), bestBlockAccordingToBlockAssembly.Hash())

		var block *model.Block

		if block, err = b.blockchainClient.GetBlock(ctx, bestBlockchainBlockHeader.Hash()); err != nil {
			ctxLogger.Errorf("[BlockAssembler][%s] error getting block from blockchain: %v", bestBlockchainBlockHeader.Hash(), err)
			prometheusBlockAssemblyProcessingStuck.WithLabelValues("get_block").Inc()
			return err
		}

		b.setCurrentRunningState(StateMovingUp)

		if err = b.subtreeProcessor.MoveForwardBlock(block); err != nil {
			if subtreeprocessor.IsResetRequired(err) {
				return b.resetAfterRefusedMove(ctx, bestBlockchainBlockHeader, bestBlockchainBlockHeaderMeta.Height, "moveforward", err)
			}

			ctxLogger.Errorf("[BlockAssembler][%s] error moveForwardBlock in subtree processor: %v", bestBlockchainBlockHeader.Hash(), err)
			prometheusBlockAssemblyProcessingStuck.WithLabelValues("moveforward").Inc()
			return err
		}
	}

	b.setBestBlockHeader(bestBlockchainBlockHeader, bestBlockchainBlockHeaderMeta.Height)
	b.setProcessedBlock(bestBlockchainBlockHeader, bestBlockchainBlockHeaderMeta.Height)

	// The move itself succeeded, so a failed settle does not fail it: settleTemplate logs and
	// counts its own failure, keeps candidates empty and queues the retry.
	b.settleTemplate(ctx, bestBlockchainBlockHeader, bestBlockchainBlockHeaderMeta.Height)

	// Block assembly advanced to the chain tip we observed this round: it is no longer
	// behind, so clear the lag gauge (issue #980, Bug B).
	prometheusBlockAssemblyTipLagBlocks.Set(0)

	_, height := b.CurrentBlock()
	prometheusBlockAssemblyCurrentBlockHeight.Set(float64(height))

	if err = b.SetState(ctx); err != nil && !errors.Is(err, context.Canceled) {
		ctxLogger.Errorf("[BlockAssembler][%s] error setting state: %v", bestBlockchainBlockHeader.Hash(), err)
	}

	return nil
}

// resetAfterRefusedMove resets block assembly onto the block that moveToBlock was
// moving to, after the subtree processor refused the move with a ResetRequiredError.
// The processor refuses every reorg and move-forward after a failed fork reorg until a
// reset has rotated its state. handleReorg resets on any failure, but the catch-up and
// the single move-forward return theirs, so without this a chain that went back to the
// losing side of that reorg would be refused on every pass.
//
// It returns ErrBlockAssemblyReset when the reset succeeded, as handleReorg does, so the
// caller does not overwrite the tip the reset set. A reset that fails before the
// processor's tx map rotation, for example in getReorgBlocks or in the sweep before the
// rotation, leaves the processor refusing, so the next pass resets again. A reset that
// fails after the rotation has already cleared the refusal.
func (b *BlockAssembler) resetAfterRefusedMove(ctx context.Context, header *model.BlockHeader, height uint32, stuckLabel string, refusal error) error {
	b.logger.Warnf("[BlockAssembler][%s] the subtree processor needs a reset after a failed fork reorg, resetting instead of moving: %v", header.Hash(), refusal)

	// validateInputs=true for the same reason as a reset after a failed reorg in
	// handleReorg: the refusal stands for that failed reorg.
	if err := b.resetToBlockAndRecord(ctx, header, height, true); err != nil {
		b.logger.Errorf("[BlockAssembler][%s] error resetting after the subtree processor refused to move: %v", header.Hash(), err)
		prometheusBlockAssemblyProcessingStuck.WithLabelValues(stuckLabel).Inc()

		return errors.NewProcessingError("error resetting after the subtree processor refused to move", err)
	}

	return errors.NewBlockAssemblyResetError("reset instead of moving, the last fork reorg failed and left the subtree processor needing a reset")
}

// setBestBlockHeader updates the internal best block header and height atomically.
// This method is used internally to maintain the current blockchain state within
// the block assembler. It updates both the best block header and height in a
// thread-safe manner using a single atomic operation.
//
// The function performs the following operations:
// - Logs the update operation with block hash and Height
// - Atomically stores the new best block info (Header + height together)
//
// This method is critical for maintaining consistency between the block assembler's
// view of the blockchain state and the actual blockchain tip.
//
// Parameters:
//   - bestBlockchainBlockHeader: The new best block header to set
//   - Height: The height of the new best block
//
// It also moves the subtree processor to the transaction rules of the next block (see
// subtreeprocessor.SetTxEra).
func (b *BlockAssembler) setBestBlockHeader(bestBlockchainBlockHeader *model.BlockHeader, height uint32) {
	b.logger.Infof("[BlockAssembler][%s] setting best block header to height %d", bestBlockchainBlockHeader.Hash(), height)

	b.bestBlock.Store(&BestBlockInfo{
		Header: bestBlockchainBlockHeader,
		Height: height,
	})

	if b.subtreeProcessor != nil {
		b.subtreeProcessor.SetTxEra(height + 1)
	}

	// Send state change notification if a listener is registered
	b.stateChangeMu.RLock()
	stateChangeCh := b.stateChangeCh
	b.stateChangeMu.RUnlock()

	if stateChangeCh != nil {
		// Protect against send on closed channel
		func() {
			defer func() {
				if r := recover(); r != nil {
					b.logger.Debugf("[BlockAssembler] stateChangeCh closed; skipping state change notification")
				}
			}()
			stateChangeCh <- BestBlockInfo{
				Header: bestBlockchainBlockHeader,
				Height: height,
			}
		}()
	}
}

// txEraRange is a subtree processor's transaction rules: the range of validated heights it
// admits, or ok false when it admits every height.
type txEraRange struct {
	lo, hi uint32
	ok     bool
}

func (b *BlockAssembler) currentTxEra() txEraRange {
	if b.subtreeProcessor == nil {
		return txEraRange{}
	}

	lo, hi, ok := b.subtreeProcessor.TxEra()
	return txEraRange{lo: lo, hi: hi, ok: ok}
}

// filterReloadByTxEra keeps out of a reload the transactions validated under other rules
// than the next block's, and their descendants (subtreeprocessor.FilterUnminedTxEra).
// blockHeights caches block id to height across the calls of one reload. targetRows is the reload
// target's chain in the lane index at lanes (laneWindowLoad.parentRows), nil below it.
func (b *BlockAssembler) filterReloadByTxEra(ctx context.Context, txs []*utxo.UnminedTransaction, blockHeights map[uint32]uint32,
	targetRows *lane.ChainView) ([]*utxo.UnminedTransaction, error) {
	// Without an era the heights are not needed, but the recorded drops still apply.
	if _, _, ok := b.subtreeProcessor.TxEra(); !ok {
		return b.subtreeProcessor.FilterUnminedTxEra(txs, nil), nil
	}

	heights, err := b.reloadValidatedHeights(ctx, txs, blockHeights, targetRows)
	if err != nil {
		return nil, err
	}

	return b.subtreeProcessor.FilterUnminedTxEra(txs, heights), nil
}

// reloadValidatedHeights returns the height each reloaded transaction was validated at, 0
// when unknown. One mined in blocks that are not on the main chain (a side block, or moved
// back by a reorg) was validated at those blocks' heights, and takes the highest. Otherwise
// a transaction was created, and validated, at its unmined_since, unless a reorg or an
// invalidation moved it back: then unmined_since is backdated to the tip less the unmined
// retention, or 1 (utxo.BackdatedUnminedSince), and says nothing about the rules it was
// validated under. Such a value, 1 or at least the retention below the tip, is unknown; a
// transaction created that long ago is due for pruning anyway. At lanes unmined_since does not say
// what is mined, and one in no block is dated by its lane position instead (newLaneEraDates).
func (b *BlockAssembler) reloadValidatedHeights(ctx context.Context, txs []*utxo.UnminedTransaction, blockHeights map[uint32]uint32,
	targetRows *lane.ChainView) ([]uint32, error) {
	heights := make([]uint32, len(txs))

	_, tip := b.CurrentBlock()
	dates := b.newLaneEraDates(tip, targetRows)

	for i, tx := range txs {
		height, err := b.reloadValidatedHeight(ctx, tx, tip, blockHeights, dates)
		if err != nil {
			return nil, err
		}

		heights[i] = height
	}

	return heights, nil
}

// newLaneEraDates returns, at lanes with a transaction era set, the dater of one reload's records
// in no block (subtreeprocessor.LaneEraDates), and nil otherwise. It dates them against targetRows,
// the reload target's chain, waiting for a spilled row; with no view it can judge none of them.
func (b *BlockAssembler) newLaneEraDates(tip uint32, targetRows *lane.ChainView) *subtreeprocessor.LaneEraDates {
	if !b.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return nil
	}

	lo, hi, ok := b.subtreeProcessor.TxEra()
	if !ok {
		return nil
	}

	offChain := func(ctx context.Context, pos uint64) (uint32, bool, bool) {
		if targetRows == nil {
			return 0, false, false
		}

		return b.laneOffChainHeightWait(ctx, targetRows, pos)
	}

	return subtreeprocessor.NewLaneEraDates(lo, hi, tip, b.settings.UtxoStore.UnminedTxRetention, offChain, b.blockchainClient.LaneCap)
}

// reloadValidatedHeight is reloadValidatedHeights for one transaction, with the tip read once
// and the lanes dater made once (newLaneEraDates) by the caller.
func (b *BlockAssembler) reloadValidatedHeight(ctx context.Context, tx *utxo.UnminedTransaction, tip uint32, blockHeights map[uint32]uint32,
	dates *subtreeprocessor.LaneEraDates) (uint32, error) {
	if len(tx.BlockIDs) == 0 {
		if dates != nil {
			height, judged, err := dates.ValidatedHeight(ctx, tx.LanePosition)
			if err != nil {
				return 0, errors.NewProcessingError("[loadUnminedTransactions] dating %s for the transaction era", tx.Node.Hash, err)
			}

			if !judged {
				return 0, errors.NewProcessingError("[loadUnminedTransactions] dating %s for the transaction era: the lane index cannot read a row that may take position %d", tx.Node.Hash, tx.LanePosition)
			}

			return height, nil
		}

		unminedSince := uint32(max(tx.UnminedSince, 0)) //nolint:gosec // a block height

		return utxo.UnminedValidatedHeight(unminedSince, tip, b.settings.UtxoStore.UnminedTxRetention), nil
	}

	return b.highestBlockHeight(ctx, tx, blockHeights)
}

// highestBlockHeight returns the highest height of the blocks tx is mined in, 0 for none. blockHeights
// caches block id to height across the calls of one reload.
func (b *BlockAssembler) highestBlockHeight(ctx context.Context, tx *utxo.UnminedTransaction, blockHeights map[uint32]uint32) (uint32, error) {
	var highest uint32

	for _, id := range tx.BlockIDs {
		height, ok := blockHeights[id]
		if !ok {
			block, err := b.blockchainClient.GetBlockByID(ctx, uint64(id))
			if err != nil {
				return 0, errors.NewProcessingError("[loadUnminedTransactions] error getting block %d, which mined %s", id, tx.Hash, err)
			}

			height = block.Height
			blockHeights[id] = height
		}

		highest = max(highest, height)
	}

	return highest, nil
}

// templateTxEraIsStale reports whether the subtree processor admits other transaction
// rules than the ones the template was last loaded under. The template then still holds
// transactions validated under the old rules, and must be reloaded. Comparing with the
// last successful load, rather than reacting to a change, keeps a failed reload stale, so
// the next block retries it.
func (b *BlockAssembler) templateTxEraIsStale() bool {
	built := b.templateTxEra.Load()

	return built != nil && *built != b.currentTxEra()
}

// retryUnsettledTemplate runs settleTemplate again on block assembly's tip when the template is
// under other rules than the next block's: the last rebuild failed.
func (b *BlockAssembler) retryUnsettledTemplate(ctx context.Context) {
	if !b.templateTxEraIsStale() {
		return
	}

	header, height := b.CurrentBlock()
	if header == nil {
		return
	}

	if b.settleTemplate(ctx, header, height) {
		if err := b.SetState(ctx); err != nil && !errors.Is(err, context.Canceled) {
			b.logger.Errorf("[BlockAssembler][%s] error setting state: %v", header.Hash(), err)
		}
	}
}

// settleTemplate brings the template under the transaction rules of the block it is now mined
// on, after a block move. The template holds transactions validated for an earlier next
// height. When the next height falls under other transaction rules (an activation height), it
// is rebuilt from the UTXO store, whose reload keeps out the ones validated under the old rules.
// It reports whether the template is under the next block's rules. Until it is, mining
// candidates are empty (templateTxEraIsStale), and a failed rebuild is retried on the same tip
// after main's unmined reload interval (defaultUnminedReloadRetryInterval).
func (b *BlockAssembler) settleTemplate(ctx context.Context, header *model.BlockHeader, _ uint32) bool {
	ctxLogger := b.logger.WithTraceContext(ctx)

	// An empty template with no transaction kept out has nothing to rebuild: the queue is
	// decided under the new rules. That is the first block on a fresh regtest chain, whose next
	// height enables P2SH. A transaction kept out under the old rules is recovered by the
	// reload, so a template that recorded one still reloads.
	if b.templateTxEraIsStale() && b.subtreeProcessor != nil && b.subtreeProcessor.NothingToReload() {
		era := b.currentTxEra()
		b.templateTxEra.Store(&era)
	}

	if !b.templateTxEraIsStale() {
		return true
	}

	ctxLogger.Warnf("[BlockAssembler][%s] the next block falls under other transaction rules; rebuilding the template", header.Hash())

	if err := b.reset(ctx); err != nil {
		ctxLogger.Errorf("[BlockAssembler][%s] error rebuilding the template for new transaction rules: %v", header.Hash(), err)
		prometheusBlockAssemblyProcessingStuck.WithLabelValues("tx_rules_reset").Inc()

		// One retry is scheduled at a time, however often the rebuild fails.
		if b.settleRetryScheduled.CompareAndSwap(false, true) {
			delay := b.unminedReloadRetryInterval
			if delay <= 0 {
				delay = defaultUnminedReloadRetryInterval
			}

			time.AfterFunc(delay, func() {
				b.settleRetryScheduled.Store(false)
				b.triggerReconcile()
			})
		}

		return false
	}

	return true
}

// setCurrentRunningState sets the current operational state.
//
// Parameters:
//   - state: New state to set
func (b *BlockAssembler) setCurrentRunningState(state State) {
	now := time.Now()

	oldStateValue := b.currentRunningState.Load()
	if oldStateValue != nil {
		oldState := oldStateValue.(State)

		if oldState != state {
			startTimeValue := b.stateStartTime.Load()
			if startTimeValue != nil {
				startTime := startTimeValue.(time.Time)
				duration := now.Sub(startTime).Seconds()

				prometheusBlockAssemblerStateDuration.WithLabelValues(StateStrings[oldState]).Observe(duration)
			}

			prometheusBlockAssemblerStateTransitions.WithLabelValues(StateStrings[oldState], StateStrings[state]).Inc()
		}
	}

	b.currentRunningState.Store(state)
	b.stateStartTime.Store(now)
	prometheusBlockAssemblerCurrentState.Set(float64(state))
}

// GetCurrentRunningState returns the current operational state.
//
// Returns:
//   - string: Current state description
func (b *BlockAssembler) GetCurrentRunningState() State {
	return b.currentRunningState.Load().(State)
}

// Start initializes and begins the block assembler operations.
//
// Parameters:
//   - ctx: Context for cancellation
//
// Returns:
//   - error: Any error encountered during startup
func (b *BlockAssembler) Start(ctx context.Context) (err error) {
	defer b.endStartupLoad()

	if err = b.initState(ctx); err != nil {
		return errors.NewProcessingError("[BlockAssembler] failed to initialize state: %v", err)
	}

	// A halt on a deep reorg outlives the restart. Block assembly still starts on its own tip and
	// pool, which the reorg never touched, and answers the operator's reset.
	if err = b.loadDeepReorgHalt(ctx); err != nil {
		return err
	}

	// Read the replay position before the first wake-up, so the best tips made while block
	// assembly was down are replayed from where it stopped.
	b.loadBestTipPosition(ctx)
	b.lastBestTipReplay.Store(time.Now().UnixNano())

	// Wait for any pending blocks to be processed before loading unmined transactions
	if !b.skipWaitForPendingBlocks {
		if err = b.subtreeProcessor.WaitForPendingBlocks(ctx); err != nil {
			// we cannot start block assembly if we have not processed all pending blocks
			return errors.NewProcessingError("[BlockAssembler] failed to wait for pending blocks: %v", err)
		}
	}

	// A mark of skipped fork transactions a restart cut short makes them unmined, so it runs
	// before they are loaded.
	if err = b.finishSkippedForkMarkAtStart(ctx); err != nil {
		return err
	}

	// Replay any conflict-resolution WAL intents left behind by a crash mid-
	// ProcessConflicting / ReverseProcessConflicting (#861), BEFORE chain-tip
	// reconciliation — loadUnminedTransactions and any reset() rebuild must see a
	// healed UTXO state. Unresolved recovery prevents startup below.
	replayFailed := b.replayPendingConflictIntents(ctx)
	if err = b.checkConflictRecoveryReady(ctx, replayFailed); err != nil {
		return err
	}

	// Load unmined transactions (this includes cleanup of old unmined transactions first)
	if err = b.loadUnminedAtStart(ctx); err != nil {
		return err
	}

	// That load is the pool reload a mark of skipped fork transactions at start-up may owe.
	b.clearSkippedForkReload(ctx)

	recoveredIDs, recoveryErr := b.prepareRecoveredConflictUpdates(ctx)
	if recoveryErr != nil {
		return recoveryErr
	}

	// the unmined txs were added outside the processing loop, so the loop has not yet
	// checked the resulting subtrees against blockmaxsize
	b.subtreeProcessor.RequestBlockMaxSizeCheck()

	// AddTx is already enqueueing on the gRPC side. If loadUnminedTransactions
	// flagged any tx as conflicting (and cascaded its descendants), drain the
	// input queue with that set as a drop filter before the event-loop
	// goroutine starts — otherwise in-flight children whose parent was just
	// flagged would be admitted to the next mining candidate.
	// Same reasoning as the reset postProcess DrainQueue call (see
	// drainUnminedDropHashes): DrainQueue's own writes land after
	// loadUnminedTransactions' end-of-load flush and need the same
	// flush-and-check. Unlike reset, this is the startup load itself
	// (isReload=false): fail, consistent with the load rule.
	if err = b.drainUnminedDropHashes("drainQueue_startup", false); err != nil {
		return errors.NewStorageError("[BlockAssembler] failed to flush disk tx map after startup queue drain: %v", err)
	}

	for _, id := range recoveredIDs {
		if err = utxo.CompleteConflictIntent(ctx, b.utxoStore, id); err != nil {
			return err
		}
	}

	b.endStartupLoad()

	// Start SubtreeProcessor goroutine after loading unmined transactions to avoid race conditions
	b.subtreeProcessor.Start(ctx)

	// Detect and repair a coinbase divergence left by a prior unclean shutdown
	// (e.g. crash mid fast-forward create loop) before the node begins
	// advancing. Must run after subtreeProcessor.Start, since a repair uses
	// subtreeProcessor.ReconcileCoinbases, and before startChannelListeners,
	// so no new block/subtree notifications are processed against a diverged
	// tip. It returns nothing by design: an unrecoverable divergence is logged
	// loudly (and surfaced via the "escalated" metric) rather than failing
	// Start, since crash-looping the process would not help an operator.
	b.checkCoinbaseDivergenceOnStart(ctx)

	// The readiness wait reads the tip only from here, after the check above has looked
	// for coinbases an unclean shutdown left missing below it. As before, startup goes on
	// when that check cannot repair one or skips the scan.
	if header, height := b.CurrentBlock(); header != nil {
		b.setProcessedBlock(header, height)
	}

	if err = b.startChannelListeners(ctx); err != nil {
		return errors.NewProcessingError("[BlockAssembler] failed to start channel listeners: %v", err)
	}

	_, height := b.CurrentBlock()
	prometheusBlockAssemblyCurrentBlockHeight.Set(float64(height))

	return nil
}

// loadUnminedAtStart is Start's load of the unmined transactions. At utxostore_laneMigration rows and
// lanes, a saved tip not worth waiting for leaves the load to a reset onto the current tip. That
// is a saved tip at or below the lane index's floor anchor (block assembly was down while the chain
// moved past the lane depth), or one the index does not hold that is no longer on the best chain (the
// node stopped after a new tip was stored, or its own tip refused, before block assembly saved its
// move; the index is built from the best chain only). The reset is queued as a reset whose reload
// failed is retried (retryFailedUnminedReload), at the first heartbeat tick. Start also asks for a
// first reconcile, which moves block assembly over the blocks it missed, their coinbases included,
// when it succeeds; if it has not, the reset does. Until the reset's reload succeeds the old pool is
// in no template and mining candidates are coinbase-only (unminedPoolOut), but new transactions are
// still taken in, as after a failed reset reload.
func (b *BlockAssembler) loadUnminedAtStart(ctx context.Context) error {
	err := b.loadUnminedTransactions(ctx, false)

	switch {
	case err == nil:
		return nil
	case laneReloadNeedsNewTarget(err):
		b.logger.Warnf("[BlockAssembler] the lane index cannot judge block assembly's saved tip, so the unmined transactions are loaded by a reset onto the current tip: %v", err)
		b.noteFailedUnminedReload(false)
		b.unminedReloadFailedAt.Store(0)

		return nil
	default:
		// we cannot start block assembly if we have not loaded unmined transactions successfully
		return errors.NewStorageError("[BlockAssembler] failed to load un-mined transactions: %v", err)
	}
}

// Defaults of conflictWALReadBackoff. The read is retried for conflictWALReadBudget: long enough to
// ride out a storage cluster that is slow while every service starts at once, short enough that a
// store that keeps failing still stops Block Assembly with the store's error.
const (
	conflictWALReadInitialBackoff = time.Second
	conflictWALReadMaxBackoff     = 30 * time.Second
	conflictWALReadBudget         = 10 * time.Minute
)

// conflictWALReadBackoff paces the retries of a startup read of the conflict WAL. A zero field
// takes its default.
type conflictWALReadBackoff struct {
	initial time.Duration
	max     time.Duration
	budget  time.Duration
}

// pendingConflictIntents reads the conflict WAL for startup. A failed read is retried with
// exponential backoff until the budget runs out or ctx ends, so a transient storage error delays
// Block Assembly startup instead of failing it. Every error is retried: a permanent one, such as a
// corrupt record, still fails startup, once the budget is spent. No new attempt starts after the
// budget, but one already running is bounded only by the store's own timeouts and ctx.
func (b *BlockAssembler) pendingConflictIntents(ctx context.Context) ([]utxo.ConflictIntent, error) {
	backoff := cmp.Or(b.conflictWALRead.initial, conflictWALReadInitialBackoff)
	maxBackoff := cmp.Or(b.conflictWALRead.max, conflictWALReadMaxBackoff)
	budget := cmp.Or(b.conflictWALRead.budget, conflictWALReadBudget)
	deadline := time.Now().Add(budget)

	for attempt := 1; ; attempt++ {
		intents, err := b.utxoStore.PendingConflictIntents(ctx)
		if err == nil {
			return intents, nil
		}

		if ctx.Err() != nil {
			return nil, err
		}

		if time.Now().Add(backoff).After(deadline) {
			return nil, errors.NewStorageError("[BlockAssembler] could not read the conflict WAL in %d attempt(s) over %s", attempt, budget, err)
		}

		b.logger.Warnf("[BlockAssembler] reading the conflict WAL failed (attempt %d), retrying in %s: %v", attempt, backoff, err)

		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(backoff):
		}

		backoff = retry.CappedExponentialBackoff(backoff, 2, maxBackoff)
	}
}

// replayPendingConflictIntents drives crash recovery for the conflict-resolution
// WAL (#861). It loads every intent that a previous process began but never
// completed (interrupted ProcessConflicting / ReverseProcessConflicting), and
// re-runs each one. Both functions are idempotent under replay — re-applying a
// fully-applied or partially-applied operation converges to the same end-state —
// so a clean restart heals the UTXO store with no operator action.
//
// Replay failures are logged and counted. Start checks the remaining WAL before
// loading transactions and refuses to mine against unresolved recovery. The
// returned set holds the IDs of the intents that replay could not resolve.
//
// Reverse intents run first. A successful reverse retires the finished forward
// intent of its block, so the forward intents are read again afterwards. A
// forward intent whose block still has a pending reverse intent is left alone:
// rolling it back over a partial reverse would corrupt the store.
func (b *BlockAssembler) replayPendingConflictIntents(ctx context.Context) (failed map[chainhash.Hash]struct{}) {
	failed = make(map[chainhash.Hash]struct{})

	if b.utxoStore == nil {
		return failed
	}

	intents, err := b.pendingConflictIntents(ctx)
	if err != nil {
		// Distinct from per-intent "failure": this is a failure to read the WAL at
		// all, not a replay attempt — keep the two apart on dashboards/alerts.
		prometheusBlockAssemblerConflictIntentReplay.WithLabelValues("load_error").Inc()
		b.logger.Errorf("[BlockAssembler][replayPendingConflictIntents] failed to load pending conflict intents: %v", err)

		return failed
	}

	prometheusBlockAssemblerConflictIntentsPending.Set(float64(len(intents)))

	if len(intents) == 0 {
		return failed
	}

	b.logger.Warnf("[BlockAssembler][replayPendingConflictIntents] replaying %d interrupted conflict-resolution intent(s)", len(intents))

	var forwards []utxo.ConflictIntent

	for _, intent := range intents {
		if intent.Kind == utxo.ConflictIntentReverse {
			if !b.replayOneConflictIntent(ctx, intent) {
				failed[intent.IntentID()] = struct{}{}
			}

			continue
		}

		forwards = append(forwards, intent)
	}

	if len(forwards) > 0 && len(forwards) < len(intents) {
		pending, err := b.pendingConflictIntents(ctx)
		if err != nil {
			prometheusBlockAssemblerConflictIntentReplay.WithLabelValues("load_error").Inc()
			b.logger.Errorf("[BlockAssembler][replayPendingConflictIntents] failed to re-read pending conflict intents after the reverse intents: %v", err)

			for _, intent := range forwards {
				failed[intent.IntentID()] = struct{}{}
			}

			return failed
		}

		forwards = forwards[:0]
		reverseBlocks := make(map[chainhash.Hash]struct{})

		for _, intent := range pending {
			if intent.Kind == utxo.ConflictIntentReverse {
				reverseBlocks[intent.BlockHash] = struct{}{}
			}
		}

		for _, intent := range pending {
			if intent.Kind == utxo.ConflictIntentReverse {
				continue
			}

			if _, ok := reverseBlocks[intent.BlockHash]; ok {
				b.logger.Errorf("[BlockAssembler][replayPendingConflictIntents] leaving %s intent %s pending: the reverse intent of block %s is unresolved",
					intent.Kind, intent.IntentID().String(), intent.BlockHash.String())

				failed[intent.IntentID()] = struct{}{}

				continue
			}

			forwards = append(forwards, intent)
		}
	}

	for _, intent := range forwards {
		if !b.replayOneConflictIntent(ctx, intent) {
			failed[intent.IntentID()] = struct{}{}
		}
	}

	// Re-read the WAL so the pending gauge reflects post-replay reality. Without
	// this the gauge latches at the startup count and an alert on
	// conflict_intents_pending > 0 keeps firing after a successful recovery until
	// the next restart. The remaining count is whatever could not be resolved
	// (replay/heal failures, chain-check errors, or completions that failed to
	// delete) — exactly what an operator should still be alerted on.
	if remaining, err := b.utxoStore.PendingConflictIntents(ctx); err != nil {
		b.logger.Warnf("[BlockAssembler][replayPendingConflictIntents] could not re-read WAL to update pending gauge: %v", err)
	} else {
		prometheusBlockAssemblerConflictIntentsPending.Set(float64(len(remaining)))
	}

	return failed
}

// replayOneConflictIntent replays or heals one pending intent and reports whether it resolved it.
func (b *BlockAssembler) replayOneConflictIntent(ctx context.Context, intent utxo.ConflictIntent) bool {
	// Gate on chain membership before re-applying. An intent only describes a
	// valid operation while the block that triggered it is in the expected
	// chain position: a forward resolution is valid only while its block is on
	// the longest chain; a reverse is valid only while its block is off it.
	// A completed-but-not-tombstoned intent whose block was since reorged the
	// other way is STALE — blindly re-running it would undo the later, valid
	// reorg and corrupt UTXO state. Such intents are healed (inverse applied),
	// not replayed — see the stale branch below.
	onChain, chainErr := b.isBlockOnLongestChain(ctx, intent.BlockHash)
	if chainErr != nil {
		// Could not determine chain state — leave the intent for the next
		// restart rather than guess. Counted distinctly from a replay failure.
		prometheusBlockAssemblerConflictIntentReplay.WithLabelValues("chain_check_error").Inc()
		b.logger.Errorf("[BlockAssembler][replayPendingConflictIntents] could not check chain membership of block %s for %s intent (id %s): %v",
			intent.BlockHash.String(), intent.Kind, intent.IntentID().String(), chainErr)

		return false
	}

	if b.isConflictIntentStale(intent.Kind, onChain) {
		// The block reorged into the OPPOSITE position from what the operation
		// assumed. Re-running the original op would be wrong, but so would a bare
		// discard: a partially-applied op (e.g. a forward killed after step 2
		// locked parents but before step 5 unlocked them, whose block then
		// reorged off-chain while block assembly was down) would be left torn
		// with no recovery path. Heal by applying the INVERSE so the UTXO state
		// converges to the new chain reality.
		b.logger.Warnf("[BlockAssembler][replayPendingConflictIntents] healing stale %s intent for block %s (onLongestChain=%t, id %s) — block reorged the other way; applying the inverse",
			intent.Kind, intent.BlockHash.String(), onChain, intent.IntentID().String())

		if healErr := b.healStaleConflictIntent(ctx, intent); healErr != nil {
			prometheusBlockAssemblerConflictIntentReplay.WithLabelValues("failure").Inc()
			b.logger.Errorf("[BlockAssembler][replayPendingConflictIntents] MANUAL INTERVENTION MAY BE REQUIRED: failed to heal stale %s intent (height %d, %d txs, id %s): %v",
				intent.Kind, intent.BlockHeight, len(intent.TxHashes), intent.IntentID().String(), healErr)

			return false
		}

		prometheusBlockAssemblerConflictIntentReplay.WithLabelValues("stale_healed").Inc()

		if completeErr := utxo.CompleteConflictIntent(ctx, b.utxoStore, intent.IntentID()); completeErr != nil {
			b.logger.Errorf("[BlockAssembler][replayPendingConflictIntents] healed stale %s intent %s but failed to clear WAL record (will retry next restart): %v",
				intent.Kind, intent.IntentID().String(), completeErr)
		}

		return true
	}

	if replayErr := b.replayConflictIntent(ctx, intent); replayErr != nil {
		prometheusBlockAssemblerConflictIntentReplay.WithLabelValues("failure").Inc()
		b.logger.Errorf("[BlockAssembler][replayPendingConflictIntents] MANUAL INTERVENTION MAY BE REQUIRED: failed to replay %s intent (height %d, %d txs, id %s): %v",
			intent.Kind, intent.BlockHeight, len(intent.TxHashes), intent.IntentID().String(), replayErr)

		return false
	}

	prometheusBlockAssemblerConflictIntentReplay.WithLabelValues("success").Inc()

	// A replayed forward intent stays pending until Start acknowledges it.
	if intent.Kind == utxo.ConflictIntentForward {
		return true
	}

	// ProcessConflicting / ReverseProcessConflicting already complete the
	// intent on success via their own wrapper; this is a belt-and-suspenders
	// delete (idempotent) so replay is self-contained.
	if completeErr := utxo.CompleteConflictIntent(ctx, b.utxoStore, intent.IntentID()); completeErr != nil {
		b.logger.Errorf("[BlockAssembler][replayPendingConflictIntents] replayed %s intent %s but failed to clear WAL record (will retry next restart): %v",
			intent.Kind, intent.IntentID().String(), completeErr)
	}

	return true
}

// isConflictIntentStale reports whether an intent of the given kind is stale —
// i.e. the block that triggered it is no longer in the chain position the
// operation assumes. A forward intent is stale once its block leaves the longest
// chain; a reverse intent is stale once its block rejoins it.
func (b *BlockAssembler) isConflictIntentStale(kind utxo.ConflictIntentKind, blockOnLongestChain bool) bool {
	switch kind {
	case utxo.ConflictIntentForward:
		return !blockOnLongestChain
	case utxo.ConflictIntentReverse:
		return blockOnLongestChain
	default:
		// Unknown kind: not classified as stale here; replayConflictIntent surfaces
		// it as an error.
		return false
	}
}

// isBlockOnLongestChain reports whether the given block hash is currently on the
// longest chain. A block that is unknown to the blockchain (e.g. pruned after a
// reorg) is treated as not on the longest chain.
func (b *BlockAssembler) isBlockOnLongestChain(ctx context.Context, blockHash chainhash.Hash) (bool, error) {
	_, meta, err := b.blockchainClient.GetBlockHeader(ctx, &blockHash)
	if err != nil {
		if errors.Is(err, errors.ErrBlockNotFound) || errors.Is(err, errors.ErrNotFound) {
			return false, nil
		}

		return false, errors.NewProcessingError("[isBlockOnLongestChain][%s] failed to get block header", blockHash.String(), err)
	}

	if meta == nil {
		return false, nil
	}

	return b.blockchainClient.CheckBlockIsInCurrentChain(ctx, []uint32{meta.ID})
}

// conflictIntentRefusalHandler builds the refusal callback used by WAL replay. Unlike the block-movement path there is no block movement in flight
// here, but invalidating a block during startup replay would fight the FSM, so
// refusals are logged and counted only. A refused replay leaves the UTXO set
// consistent with the honest chain, which is the outcome that matters.
func (b *BlockAssembler) conflictIntentRefusalHandler(blockHash chainhash.Hash) utxo.ProcessConflictingOption {
	return utxo.WithRefusalHandler(
		func(loser chainhash.Hash) {
			b.logger.Errorf("[replayPendingConflictIntents][%s] REFUSED to demote transaction %s during WAL replay: it is mined on that block's own ancestry",
				blockHash.String(), loser.String())

			// Queue it like the live path does. A refusal here means a previous
			// process recorded an intent for a block that is an ancestor double
			// spend; the demotion is correctly not re-applied, but the block is
			// still on the chain, and logging alone would leave it there with
			// nothing to act on it. The first drain after startup picks it up.
			if b.subtreeProcessor != nil {
				b.subtreeProcessor.QueueInvalidation(blockHash)
			}
		},
	)
}

// conflictIntentConfirmedLoserHandler logs a losing transaction that WAL replay did not demote
// because it is mined on the current chain. #2071 was this shape: a replay demoted the winner's own
// mined descendants and the pruner deleted them. The block is not queued for invalidation.
func (b *BlockAssembler) conflictIntentConfirmedLoserHandler(blockHash chainhash.Hash) utxo.ProcessConflictingOption {
	return utxo.WithConfirmedLoserHandler(
		func(loser chainhash.Hash) {
			b.logger.Errorf("[replayPendingConflictIntents][%s] REFUSED to demote transaction %s during WAL replay: it is mined on the current chain, so it cannot lose to that block",
				blockHash.String(), loser.String())
		},
	)
}

// drainPendingInvalidations invalidates any block whose conflict resolution was
// refused because it would have reversed a confirmed spend. Called after block
// movement has completed, never during it: InvalidateBlock re-enters the
// blockchain service and emits notifications, which is unsafe while the subtree
// processor still holds movement state. "Completed" means MoveForwardBlock has
// returned, so the block is committed and finalized; the subtree processor may
// still be draining its queue (see deferredBlockDrain), but any reorg or reset
// that InvalidateBlock leads to reaches it as a request it only takes once that
// drain is done.
//
// Best-effort by design. The UTXO set is already consistent with the honest
// chain thanks to the refusal itself; invalidation is what restores agreement
// on which chain is best. A failure here is logged, not propagated, so it can
// never turn a consensus problem into a block-assembly outage.
func (b *BlockAssembler) drainPendingInvalidations(ctx context.Context) {
	if b.subtreeProcessor == nil {
		return
	}

	for _, blockHash := range b.subtreeProcessor.DrainPendingInvalidations() {
		blockHash := blockHash

		b.logger.Errorf("[drainPendingInvalidations][%s] invalidating block: its conflict resolution would have reversed a spend confirmed in its own ancestry",
			blockHash.String())

		if _, err := b.blockchainClient.InvalidateBlock(ctx, &blockHash); err != nil {
			// Put it back rather than dropping it. The refusal already made
			// conflict resolution a no-op for this block, so until it is
			// actually invalidated the node is extending a chain it knows to be
			// invalid. A transient RPC failure must not be the thing that makes
			// that permanent — the next block announcement retries.
			b.subtreeProcessor.QueueInvalidation(blockHash)

			b.logger.Errorf("[drainPendingInvalidations][%s] failed to invalidate block, re-queued for retry: %v",
				blockHash.String(), err)
		}
	}
}

// replayConflictIntent re-runs a single WAL intent against the UTXO store.
func (b *BlockAssembler) replayConflictIntent(ctx context.Context, intent utxo.ConflictIntent) error {
	if intent.Kind == utxo.ConflictIntentForward {
		recovery, err := b.utxoStore.LoadConflictRecovery(ctx, intent.IntentID())
		if err != nil {
			return err
		}
		if recovery == nil {
			return errors.NewProcessingError("legacy forward conflict intent %s requires manual repair; no recovery checklist", intent.IntentID().String())
		}
	}

	switch intent.Kind {
	case utxo.ConflictIntentForward:

		// Replay is chain-authorised too. The isBlockOnLongestChain gate above
		// only establishes that the intent's block is still on the main chain; it
		// says nothing about whether a losing transaction is confirmed on that
		// block's own ancestry. Without the guard, replaying an intent recorded by
		// a pre-fix process would re-apply the very corruption this prevents.
		return b.processConflictingAndEvict(ctx, intent, intent.TxHashes)
	case utxo.ConflictIntentReverse:
		return b.reverseProcessConflictingAndEvict(ctx, intent)
	default:
		return errors.NewProcessingError("[replayConflictIntent] unknown conflict intent kind %q", intent.Kind)
	}
}

// processConflictingAndEvict re-runs ProcessConflicting for the given winners of a
// WAL intent and evicts every tx it marked conflicting (losers and their cascaded
// descendants) from subtree validation's txmeta cache. On failure it evicts what
// the run may have flipped.
func (b *BlockAssembler) processConflictingAndEvict(ctx context.Context, intent utxo.ConflictIntent, winners []chainhash.Hash) error {
	_, allMarkedConflicting, err := utxo.ProcessConflicting(ctx, b.utxoStore, intent.BlockHeight, intent.BlockHash, winners, nil,
		subtreeprocessor.AncestryGuard(b.blockchainClient, b.settings), b.conflictIntentRefusalHandler(intent.BlockHash), utxo.WithDeferredConflictCompletion(), utxo.WithRecoveryChainGuard(b.currentChainGuard()),
		b.conflictIntentConfirmedLoserHandler(intent.BlockHash),
		utxo.WithConflictEvictor(b.txMetaEvictor.Evict))

	b.txMetaEvictor.Evict(allMarkedConflicting)

	return err
}

// reverseProcessConflictingAndEvict re-runs ReverseProcessConflicting for a WAL
// intent and evicts every tx the reverse flipped to conflicting (the demoted
// winners and their descendants). The counter side it flips back to
// non-conflicting needs no eviction: the txmeta cache never holds conflicting
// entries, so there is nothing stale, and a miss repopulates from the store. On
// failure it evicts what the run may have flipped.
//
// After a successful reverse it retires the block's forward checklist. A failure there is only
// logged: a re-add of the block or the next startup retires a checklist whose winners are reversed.
func (b *BlockAssembler) reverseProcessConflictingAndEvict(ctx context.Context, intent utxo.ConflictIntent) error {
	cascadedToConflicting, _, err := utxo.ReverseProcessConflicting(ctx, b.utxoStore, intent.BlockHeight, intent.BlockHash, intent.TxHashes, b.currentChainGuard())

	b.txMetaEvictor.Evict(cascadedToConflicting)

	if err != nil {
		return err
	}

	if retireErr := utxo.RetireConflictIntentsForBlocks(ctx, b.utxoStore, []chainhash.Hash{intent.BlockHash}); retireErr != nil {
		b.logger.Warnf("[reverseProcessConflictingAndEvict] could not retire the forward conflict checklist of reversed block %s: %v", intent.BlockHash.String(), retireErr)
	}

	return nil
}

// healStaleConflictIntent converges the UTXO state for an intent whose block has
// reorged into the OPPOSITE chain position, by applying the inverse operation
// rather than discarding it. A bare discard would leave a partially-applied
// operation torn with no recovery path — the exact failure class this WAL exists
// to prevent.
//
// A stale forward restores its durable before-image. A stale reverse starts a
// forward operation and retains its WAL until caller updates are acknowledged.
func (b *BlockAssembler) healStaleConflictIntent(ctx context.Context, intent utxo.ConflictIntent) error {
	switch intent.Kind {
	case utxo.ConflictIntentForward:
		mayBeMarked, err := utxo.HealStaleForwardIntent(ctx, b.utxoStore, intent, b.currentChainGuard(), func(ctx context.Context) (bool, error) {
			return b.assemblyReachedBlock(ctx, intent.BlockHash)
		})

		b.txMetaEvictor.Evict(mayBeMarked)

		return err
	case utxo.ConflictIntentReverse:
		// The reverse may have stopped before it reached some winners. ProcessConflicting skips the
		// winners that are still applied and plans the rest.
		//
		// Replay is chain-authorised too. The isBlockOnLongestChain gate above
		// only establishes that the intent's block is still on the main chain; it
		// says nothing about whether a losing transaction is confirmed on that
		// block's own ancestry. Without the guard, replaying an intent recorded by
		// a pre-fix process would re-apply the very corruption this prevents.
		return b.processConflictingAndEvict(ctx, intent, intent.TxHashes)
	default:
		return errors.NewProcessingError("[healStaleConflictIntent] unknown conflict intent kind %q", intent.Kind)
	}
}

// spentOutpoints returns the outpoints a stored transaction spends, preferring
// the stored inpoints on the identity record over the serialized body.
//
// The two carry the same set, but only the inpoints survive the loss of the
// body, and a UTXO store may legitimately hold a transaction with Tx nil: once
// its tx_body partition has aged out, and, with utxostore_skipTxBodyBelowCheckpoint
// on, for every transaction mined at or below the hardcoded checkpoint, whose
// bytes were never written. Reading the body alone meant every such record
// yielded no outpoints and was skipped in silence.
//
// A record carrying NEITHER is an error rather than an empty result, which is
// the same call the store layer already makes for the same question (see
// counterConflictingInpoints in stores/utxo/process_conflicting.go): an empty
// result reports a transaction that spends nothing, and the caller here acts on
// that answer: it decides whether a transaction may be mined. Both shapes exist on the utxoset store below the checkpoint, where
// createMinedPlanSQL stores NULL tx_inpoints and the skip-body gate stores no
// body, so this is not a hypothetical.
//
// Precondition: hash is never a coinbase. A coinbase genuinely spends nothing, so
// the both-absent branch would refuse it for telling the truth. The caller cannot
// be handed one, because a coinbase is never an unmined transaction, which is why there is no coinbase carve-out here
// rather than a silent exemption that would also swallow the real case.
func spentOutpoints(hash *chainhash.Hash, txMeta *meta.Data, caller string) ([]subtree.Inpoint, error) {
	if txMeta == nil {
		return nil, errors.NewTxNotFoundError("[%s][%s] no metadata for the transaction", caller, hash.String())
	}

	if len(txMeta.TxInpoints.ParentTxHashes) > 0 {
		return txMeta.TxInpoints.GetTxInpoints(), nil
	}

	if txMeta.Tx == nil {
		// Permanent: asking again reads the same record. Marked here, at the one place the
		// condition is known, so a caller can tell it from a store that did not answer.
		return nil, permanentInputCheck{errors.NewProcessingError("[%s][%s] record carries neither stored inpoints nor a transaction body, so its parents cannot be resolved (a body-less record is the steady state once the tx_body partition has aged out, or below the boundary when utxostore_skipTxBodyBelowCheckpoint is on)", caller, hash.String())}
	}

	inpoints := make([]subtree.Inpoint, 0, len(txMeta.Tx.Inputs))

	for _, in := range txMeta.Tx.Inputs {
		inpoints = append(inpoints, subtree.Inpoint{
			Hash:  *in.PreviousTxIDChainHash(),
			Index: in.PreviousTxOutIndex,
		})
	}

	return inpoints, nil
}

// spentOutpointsFromStore is spentOutpoints with the body fetched lazily: the
// stored inpoints answer on their own for every record that has them, and only a
// record without them is worth a second read.
//
// Splitting the read matters on the reload path. validateUnminedTxInputs runs
// once per unmined transaction at startup, and asking for fields.Tx up front
// undoes what the original "NOT full Tx (avoids loading heavy output data)"
// comment was protecting: on the SQL store it adds an outputs query per
// transaction, and on aerospike it pulls a large transaction back from the
// external blob store. The fallback exists for correctness, not for the common
// case, so it costs nothing until it is needed.
func (b *BlockAssembler) spentOutpointsFromStore(ctx context.Context, hash *chainhash.Hash,
	txMeta *meta.Data, caller string) ([]subtree.Inpoint, error) {
	if txMeta != nil && len(txMeta.TxInpoints.ParentTxHashes) > 0 {
		return txMeta.TxInpoints.GetTxInpoints(), nil
	}

	withBody, err := b.utxoStore.Get(ctx, hash, fields.Tx)
	if err != nil {
		if errors.Is(err, errors.ErrTxNotFound) || errors.Is(err, errors.ErrNotFound) {
			return nil, errors.NewTxNotFoundError("[%s][%s] no record for the transaction", caller, hash.String())
		}

		return nil, errors.NewProcessingError("[%s][%s] failed to load the transaction body", caller, hash.String(), err)
	}

	return spentOutpoints(hash, withBody, caller)
}

// Wait blocks until all background goroutines have finished.
// This should be called after the context is cancelled to ensure clean shutdown.
func (b *BlockAssembler) Wait() {
	b.wg.Wait()
}

func (b *BlockAssembler) initState(ctx context.Context) error {
	var stateFound bool

	bestBlockHeader, bestBlockHeight, err := b.GetState(ctx)
	if err != nil {
		if errors.Is(err, errors.ErrNotFound) || strings.Contains(err.Error(), sql.ErrNoRows.Error()) {
			b.logger.Warnf("[BlockAssembler] no state found in blockchain db")
		} else {
			b.logger.Errorf("[BlockAssembler] error getting state from blockchain db: %v", err)
		}
	} else {
		stateFound = true

		b.logger.Infof("[BlockAssembler] setting best block header from state: %d: %s", bestBlockHeight, bestBlockHeader.Hash())
		b.setBestBlockHeader(bestBlockHeader, bestBlockHeight)
		b.subtreeProcessor.InitCurrentBlockHeader(bestBlockHeader)
	}

	// we did not get any state back from the blockchain db, so we get the current best block header
	if !stateFound {
		baBestBlockHeader, baBestBlockHeight := b.CurrentBlock()
		if baBestBlockHeader == nil || baBestBlockHeight == 0 {
			header, meta, err := b.blockchainClient.GetBestBlockHeader(ctx)
			if err != nil {
				// we must return an error here since we cannot continue without a best block header
				return errors.NewProcessingError("[BlockAssembler] error getting best block header: %v", err)
			}

			// No persisted checkpoint exists. Adopting the chain tip as the resume
			// point only safely produces complete state when the chain is itself at
			// genesis: block assembly is the sole writer of coinbase UTXOs (via
			// processCoinbaseUtxos during moveForwardBlock), so jumping straight to a
			// non-genesis tip skips that per-block work for every block below the tip,
			// leaving permanent UTXO holes that surface as TX_NOT_FOUND ~100 blocks
			// later (issue #980, Bug A). Refuse to start instead — partial state is
			// worse than no progress. The operator must reseed the BlockAssembler
			// state (e.g. via the rewindblockchain tool) or rebuild from scratch.
			if meta.Height > 0 {
				return errors.NewProcessingError("[BlockAssembler] refusing to start: no persisted BlockAssembler state but chain is at height %d (past genesis); adopting the tip would skip coinbase UTXO creation for blocks below it and corrupt the UTXO set — reseed BlockAssembler state or rebuild", meta.Height)
			}

			// Log the header we are adopting (genesis here). b.CurrentBlock() is still
			// unset on this path, so logging it would nil-deref.
			b.logger.Infof("[BlockAssembler] setting best block header from GetBestBlockHeader: %s", header.Hash())
			b.setBestBlockHeader(header, meta.Height)
			b.subtreeProcessor.InitCurrentBlockHeader(header)
		}
	}

	if err = b.SetState(ctx); err != nil {
		b.logger.Errorf("[BlockAssembler] error setting state: %v", err)
	}

	return nil
}

// GetState retrieves the current state of the block assembler from the blockchain.
//
// Parameters:
//   - ctx: Context for cancellation
//
// Returns:
//   - *model.BlockHeader: Current best block header
//   - uint32: Current block height
//   - error: Any error encountered during state retrieval
func (b *BlockAssembler) GetState(ctx context.Context) (*model.BlockHeader, uint32, error) {
	state, err := b.blockchainClient.GetState(ctx, StateKey)
	if err != nil {
		return nil, 0, err
	}

	return DecodeState(state)
}

// SetState persists the current state of the block assembler to the blockchain.
//
// Parameters:
//   - ctx: Context for cancellation
//
// Returns:
//   - error: Any error encountered during state persistence
func (b *BlockAssembler) SetState(ctx context.Context) error {
	blockHeader, blockHeight := b.CurrentBlock()
	if blockHeader == nil {
		return errors.NewError("bestBlockHeader is nil")
	}

	// A restart replays from the recorded tip, which redoes any deferral past it; one before it must
	// already be in the recheck record, since nothing would redo it.
	if err := b.saveLaneRecheck(ctx); err != nil {
		return err
	}

	b.logger.Debugf("[BlockAssembler] setting state: %d: %s", blockHeight, blockHeader.Hash())

	return b.blockchainClient.SetState(ctx, StateKey, EncodeState(blockHeader, blockHeight))
}

func (b *BlockAssembler) SetStateChangeCh(ch chan BestBlockInfo) {
	b.stateChangeMu.Lock()
	defer b.stateChangeMu.Unlock()
	b.stateChangeCh = ch
}

// CurrentBlock returns the current best block header and height atomically.
// This is the preferred method to access the best block state as it ensures
// the header and height are always consistent with each other.
//
// Returns:
//   - *model.BlockHeader: Current best block header (nil if not set)
//   - uint32: Current block height (0 if not set)
func (b *BlockAssembler) CurrentBlock() (*model.BlockHeader, uint32) {
	info := b.bestBlock.Load()
	if info == nil {
		return nil, 0
	}
	return info.Header, info.Height
}

// ProcessedBlock returns the processed block (see the processedBlock field), and false
// before Start has published it.
func (b *BlockAssembler) ProcessedBlock() (ProcessedBlock, bool) {
	tip := b.processedBlock.Load()
	if tip == nil {
		return ProcessedBlock{}, false
	}

	return ProcessedBlock{Hash: tip.hash, Height: tip.height, Generation: tip.generation}, true
}

// setProcessedBlock raises the processed block to a block whose move has succeeded and keeps
// its generation. The first one after a start draws a random generation, so a reader holding
// one from before a restart sees it change.
func (b *BlockAssembler) setProcessedBlock(header *model.BlockHeader, height uint32) {
	for {
		current := b.processedBlock.Load()

		next := &processedTip{hash: *header.Hash(), height: height}
		if current == nil {
			next.generation = randomGeneration()
		} else {
			next.generation = current.generation
		}

		if b.processedBlock.CompareAndSwap(current, next) {
			return
		}
	}
}

// randomGeneration draws the first generation of a block assembly process.
func randomGeneration() uint64 {
	var seed [8]byte

	_, _ = cryptorand.Read(seed[:])

	return binary.LittleEndian.Uint64(seed[:])
}

// lowerProcessedBlockBelow changes the processed block's generation before the subtree
// processor removes the coinbases of moveBack, the blocks a reorg or reset is about to take
// off the chain. If the block is above their common ancestor it also lowers it to that
// ancestor; a block already at or below it, after an earlier failed move, stays. Only a
// success raises it again. Before Start has published it, it stays unset.
func (b *BlockAssembler) lowerProcessedBlockBelow(moveBack []blockWithMeta) {
	if len(moveBack) == 0 {
		return
	}

	lowest := moveBack[0]
	for _, candidate := range moveBack[1:] {
		if candidate.meta.Height < lowest.meta.Height {
			lowest = candidate
		}
	}

	for {
		current := b.processedBlock.Load()
		if current == nil {
			return
		}

		// The generation changes even when the block is already at or below the ancestor:
		// coinbases are about to be removed either way.
		next := &processedTip{hash: current.hash, height: current.height, generation: current.generation + 1}
		if lowest.meta.Height > 0 && current.height >= lowest.meta.Height {
			next.hash, next.height = *lowest.block.Header.HashPrevBlock, lowest.meta.Height-1
		}

		if b.processedBlock.CompareAndSwap(current, next) {
			return
		}
	}
}

// AddTxBatchBounded offers a batch under the configured bounds and reports which bound refused
// it, if one did. inBlock marks transactions that arrived inside a block, which the in-memory
// transaction limit does not refuse.
//
// Parameters:
//   - nodes: Transaction nodes to add
//   - txInpoints: Parent transaction references for each node
//   - inBlock: Whether the transactions arrived inside a block
//   - validatedHeights: Height each node was validated at, or nil when untagged
//
// Returns:
//   - subtreeprocessor.Admission: Admitted, or the bound that refused the batch
func (b *BlockAssembler) AddTxBatchBounded(nodes []subtree.Node, txInpoints []*subtree.TxInpoints, inBlock bool, validatedHeights []uint32) subtreeprocessor.Admission {
	return b.subtreeProcessor.AddBatchBounded(nodes, txInpoints, inBlock, validatedHeights)
}

// AddPositionedTxBatchBounded is AddTxBatchBounded for a batch that carries each transaction's own
// lane position (util/lane), positions[i] for nodes[i] and 0 for none, at utxostore_laneMigration
// shadow. A nil positions takes AddTxBatchBounded's path unchanged.
func (b *BlockAssembler) AddPositionedTxBatchBounded(nodes []subtree.Node, txInpoints []*subtree.TxInpoints, inBlock bool, validatedHeights []uint32, positions []uint64) subtreeprocessor.Admission {
	if positions == nil {
		return b.subtreeProcessor.AddBatchBounded(nodes, txInpoints, inBlock, validatedHeights)
	}

	return b.subtreeProcessor.AddPositionedBatchBounded(nodes, txInpoints, inBlock, validatedHeights, positions)
}

// HeldCount returns the transactions held in memory: queued, dequeued but not yet counted, already
// in subtrees, and kept dropped by the running cap.
//
// Returns:
//   - int64: Transactions held in memory
func (b *BlockAssembler) HeldCount() int64 {
	return b.subtreeProcessor.HeldCount()
}

// RemoveTx removes a transaction from the block assembler.
//
// Parameters:
//   - ctx: Context for the removal operation
//   - hash: Hash of the transaction to remove
//
// Returns:
//   - error: Any error encountered during removal
func (b *BlockAssembler) RemoveTx(ctx context.Context, hash chainhash.Hash) error {
	return b.subtreeProcessor.Remove(ctx, hash)
}

type resetRequest struct {
	FullReset      bool
	ValidateInputs bool
	ErrCh          chan error

	// StorageTriggered marks a reset requested because the subtree processor
	// reported a post-commit disk tx map storage error (see
	// SubtreeProcessor.TakeResetRequested). Only such a reset can leave block
	// assembly degraded (onResetDone); a clean reset of any kind clears it.
	StorageTriggered bool

	// Operator marks a reset an operator asked for (OperatorReset), the only reset that runs
	// while block assembly is halted on a deep reorg, and that lifts the halt once it completes.
	Operator bool
}

// Reset triggers a reset of the block assembler state.
// This operation runs asynchronously to prevent blocking.
func (b *BlockAssembler) Reset(fullReset bool) {
	b.resetWithOptions(fullReset, false)
}

// ResetWithInputValidation triggers a reset with UTXO input validation.
// For each unmined transaction, verifies inputs are still spent by this tx.
// If an input is spent by a different tx, marks the tx as conflicting and skips it.
// Uses index-based scan (not full scan) for performance — only iterates unmined txs
// via the unminedSince secondary index, avoiding a scan of the entire UTXO store.
func (b *BlockAssembler) ResetWithInputValidation() {
	b.resetWithOptions(false, true)
}

// OperatorReset is a reset an operator asked for through the resetblockassembly commands. It is
// the one reset that runs while block assembly is halted on a deep reorg, and it lifts the halt
// once it completes, accepting that the mempool it reloads drops what the pruner deleted.
func (b *BlockAssembler) OperatorReset(fullReset bool, validateInputs bool) {
	b.queueReset(resetRequest{FullReset: fullReset, ValidateInputs: validateInputs, Operator: true})
}

// OperatorResetAndWait reports whether the operator's reset and durable halt clear completed.
func (b *BlockAssembler) OperatorResetAndWait(ctx context.Context, fullReset, validateInputs bool) error {
	return b.resetAndWait(ctx, resetRequest{FullReset: fullReset, ValidateInputs: validateInputs, Operator: true})
}

func (b *BlockAssembler) resetAndWait(ctx context.Context, req resetRequest) error {
	req.ErrCh = make(chan error, 1)
	select {
	case b.resetCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case err := <-req.ErrCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *BlockAssembler) resetWithOptions(fullReset bool, validateInputs bool) {
	b.queueReset(resetRequest{FullReset: fullReset, ValidateInputs: validateInputs})
}

func (b *BlockAssembler) queueReset(req resetRequest) {
	// run in a go routine to prevent blocking
	go func() {
		errCh := make(chan error, 1)
		req.ErrCh = errCh

		b.resetCh <- req

		if err := <-errCh; err != nil {
			b.logger.Errorf("[BlockAssembler] error resetting: %v", err)
		}
	}()
}

// resetStorageTriggered requests a reset because the subtree processor
// reported a post-commit disk tx map storage error (heartbeatTicker.C's
// TakeResetRequested poll). onResetDone decides, once the resetCh handler has
// run it, whether it cured the map or left block assembly degraded.
func (b *BlockAssembler) resetStorageTriggered() {
	go func() {
		errCh := make(chan error, 1)

		b.resetCh <- resetRequest{
			ErrCh:            errCh,
			StorageTriggered: true,
		}

		if err := <-errCh; err != nil {
			b.logger.Errorf("[BlockAssembler] error resetting (storage-triggered): %v", err)
		}
	}()
}

// resetAfterDrainFailure queues a reset that is not storage-triggered, for a
// failed queue drain after a block or in a catch-up (see Interface.TakeDrainResetRequested).
func (b *BlockAssembler) resetAfterDrainFailure() {
	go func() {
		errCh := make(chan error, 1)

		b.resetCh <- resetRequest{ErrCh: errCh}

		if err := <-errCh; err != nil {
			b.logger.Errorf("[BlockAssembler] error resetting after a failed queue drain: %v", err)
		}
	}()
}

// requeueRefusedReset queues again, with its options, a reset handleResetRequests refused
// (resetOwed), once its back-off is over (resetOwedRetryAt), so a record that keeps failing
// does not refuse one reset after another. While halted on a deep reorg it waits: the halt
// would refuse the retry and drop it, and the operator's reset takes in what is owed.
func (b *BlockAssembler) requeueRefusedReset() {
	if b.resetOwed == nil || time.Now().Before(b.resetOwedRetryAt) {
		return
	}

	if b.DeepReorgHalted() && !b.resetOwed.Operator {
		return
	}

	owed := *b.resetOwed
	b.resetOwed = nil

	b.logger.Warnf("[BlockAssembler] retrying a reset refused because the mark of skipped fork transactions it would owe could not be recorded")

	go func() {
		errCh := make(chan error, 1)
		owed.ErrCh = errCh

		b.resetCh <- owed

		if err := <-errCh; err != nil {
			b.logger.Errorf("[BlockAssembler] error retrying a refused reset: %v", err)
		}
	}()
}

// defaultStorageResetMinInterval is the default storageResetMinInterval.
const defaultStorageResetMinInterval = 10 * time.Minute

// storageResetInterval returns storageResetMinInterval, or its default.
func (b *BlockAssembler) storageResetInterval() time.Duration {
	if b.storageResetMinInterval > 0 {
		return b.storageResetMinInterval
	}

	return defaultStorageResetMinInterval
}

// resetAndRecord runs a reset that is not storage-triggered (the reorg
// fallbacks) and records its outcome like the resetCh handler does.
func (b *BlockAssembler) resetAndRecord(ctx context.Context, validateInputs bool) error {
	resp, err := b.resetWithResponse(ctx, validateInputs)
	b.onResetDone(ctx, false, resp, err)

	return err
}

// resetToBlockAndRecord preserves the movement target when a reorg needs a reset.
func (b *BlockAssembler) resetToBlockAndRecord(ctx context.Context, header *model.BlockHeader, height uint32, validateInputs bool) error {
	resp, err := b.resetToBlockWithResponse(ctx, header, height, validateInputs)
	b.onResetDone(ctx, false, resp, err)

	return err
}

// onResetDone updates the disk tx map degraded state once a reset has run,
// from how that reset ended (every reset completion path calls it):
//   - completed without a storage error: clears degraded;
//   - storage-triggered and hit a storage error itself (resp.StorageFailed):
//     sets degraded;
//   - storage-triggered and failed before the tx map rotation: the phantom it
//     was for is still there, so the next heartbeat retries it (any reset
//     that rotates cancels that retry);
//   - anything else (a non-storage failure after the rotation, which
//     discarded the phantom, or a manual/reorg reset whose reload left one,
//     which raises its own request): unchanged.
func (b *BlockAssembler) onResetDone(ctx context.Context, storageTriggered bool, resp subtreeprocessor.ResetResponse, resetErr error) {
	if storageTriggered {
		b.lastStorageResetDone = time.Now()
	}

	// Any rotation discards the phantom a pending reset was for.
	if resp.Rotated {
		b.diskTxMapResetPending = false
	}

	// A reset that finished reloaded every unmined transaction, which is the pool reload a
	// mark of skipped fork transactions may still owe.
	if resetErr == nil {
		b.clearSkippedForkReload(ctx)
	}

	switch {
	case resetErr == nil && !resp.StorageFailed:
		if b.diskTxMapDegraded {
			b.logger.Infof("[BlockAssembler] reset completed without a disk tx map storage error; no longer degraded")
		}

		b.diskTxMapDegraded = false
		prometheusBlockAssemblyDiskTxMapDegraded.Set(0)
	case storageTriggered && resp.StorageFailed:
		if !b.diskTxMapDegraded {
			b.logger.Errorf("[BlockAssembler] reset for a disk tx map storage error hit a storage error again (reset error: %v); degraded, not resetting again until a reset completes clean", resetErr)
		}

		b.diskTxMapDegraded = true
		prometheusBlockAssemblyDiskTxMapDegraded.Set(1)
	case storageTriggered && resetErr != nil && !resp.Rotated:
		b.logger.Warnf("[BlockAssembler] reset for a disk tx map storage error failed before the tx map rotation; retrying once storageResetMinInterval allows: %v", resetErr)
		b.diskTxMapResetPending = true
	}
}

// GetMiningCandidate retrieves a candidate block for mining.
//
// Parameters:
//   - ctx: Context for cancellation
//   - hold: optional; when given, the returned subtrees stay mapped from before they are
//     read here until the caller releases the hold, so a block or reset that retires them
//     in between cannot unmap them (mmap mode); Stop closes them regardless of a hold
//
// Returns:
//   - *model.MiningCandidate: Mining candidate block
//   - []*util.Subtree: Associated subtrees
//   - error: Any error encountered during retrieval
func (b *BlockAssembler) GetMiningCandidate(ctx context.Context, hold ...*subtreeprocessor.SubtreeHold) (*model.MiningCandidate, []*subtree.Subtree, error) {
	candidate, subtrees, err := b.getMiningCandidate(ctx, hold...)
	if err == nil {
		prometheusBlockAssemblerLastMiningCandidateTime.SetToCurrentTime()
	}

	return candidate, subtrees, err
}

func (b *BlockAssembler) getMiningCandidate(ctx context.Context, hold ...*subtreeprocessor.SubtreeHold) (*model.MiningCandidate, []*subtree.Subtree, error) {
	ctx, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "GetMiningCandidate",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockAssemblyGetMiningCandidateDuration),
		tracing.WithDebugLogMessage(b.logger, "[GetMiningCandidate] called"),
	)
	defer deferFn()

	prometheusBlockAssemblerGetMiningCandidate.Inc()

	if b.DeepReorgHalted() {
		return nil, nil, b.deepReorgHaltedError()
	}

	// Handle block-processing-in-progress state. A reorg, reconcile or reset is
	// still moving block assembly to the chain tip, so a candidate built on the
	// block assembly tip would mine on the old side of a reorg.
	currentState := b.GetCurrentRunningState()
	if currentState == StateBlockchainSubscription || currentState == StateMovingUp ||
		currentState == StateReorging || currentState == StateReconciling || currentState == StateResetting || b.bestTipResetReplayPending.Load() {
		b.logger.Infof("[GetMiningCandidate] Block processing in progress (state: %s), returning empty block template for new height", StateStrings[currentState])

		bestBlockHeader, bestBlockMeta, err := b.blockchainClient.GetBestBlockHeader(ctx)
		if err != nil {
			return nil, nil, errors.NewProcessingError("failed to get best block header during block processing", err)
		}

		return b.generateEmptyBlockCandidate(ctx, bestBlockHeader, bestBlockMeta.Height)
	}

	// Get current block state first (single atomic read for consistency)
	baBestBlockHeader, baBestBlockHeight := b.CurrentBlock()
	if baBestBlockHeader == nil {
		return nil, nil, errors.NewError("best block header is not available")
	}

	// Block assembly is idle but behind the chain: a failed catch-up or move-forward left it on an
	// older tip, and nothing is moving it forward. A candidate built on that tip is an
	// orphan, and its transaction set grows without bound because mined transactions are never
	// removed. Hand out an empty block on the chain tip instead, as for the in-motion states. If
	// the chain tip cannot be read, fall through: a transient error must not stop mining.
	chainTipHeader, chainTipMeta, tipErr := b.blockchainClient.GetBestBlockHeader(ctx)

	if tipErr != nil {
		b.logger.Warnf("[GetMiningCandidate] could not read the blockchain tip to check for a stale block assembly tip: %v", tipErr)
	} else if behind, sustained := b.staleTip.check(chainTipHeader.Hash(), chainTipMeta.Height, baBestBlockHeader.Hash(), baBestBlockHeight, time.Now()); behind {
		if sustained {
			prometheusBlockAssemblyStaleTipCandidates.Inc()
			b.logger.Warnf("[GetMiningCandidate] block assembly tip %s (height %d) is behind the blockchain tip %s (height %d), returning empty block template on the blockchain tip",
				baBestBlockHeader.Hash(), baBestBlockHeight, chainTipHeader.Hash(), chainTipMeta.Height)
		} else {
			b.logger.Debugf("[GetMiningCandidate] block assembly tip %s is catching up to the blockchain tip %s, returning empty block template on the blockchain tip",
				baBestBlockHeader.Hash(), chainTipHeader.Hash())
		}

		return b.generateEmptyBlockCandidate(ctx, chainTipHeader, chainTipMeta.Height)
	}

	// The unmined transactions are not all loaded, or the subtree processor is resetting, so a transaction taken in
	// since may spend one that is not, and a template that held it without its parent is not a valid
	// block. Hand out a coinbase-only template until a reload succeeds (see emptyCandidateWithoutPool).
	// The count is read before the flag: a reset that ends in between changes it.
	resets := b.poolResets.Load()
	if b.unminedPoolOut() || resets%2 == 1 {
		return b.emptyCandidateWithoutPool(ctx, baBestBlockHeader, baBestBlockHeight)
	}

	// The template may hold transactions validated under other rules until settleTemplate
	// succeeds on this tip, which retries on its own. Hand out an empty block meanwhile.
	if b.templateTxEraIsStale() {
		b.logger.Warnf("[GetMiningCandidate] the template is not yet settled on %s, returning empty block template", baBestBlockHeader.Hash())

		return b.generateEmptyBlockCandidate(ctx, baBestBlockHeader, baBestBlockHeight)
	}

	// Get pre-computed data (atomic read, no locks, no channel sync)
	data := b.subtreeProcessor.GetPrecomputedMiningData()
	if len(hold) > 0 {
		data = hold[0].PinCurrent(b.subtreeProcessor.GetPrecomputedMiningData)
	}

	// Check if we have valid precomputed data with subtrees
	var subtrees []*subtree.Subtree
	if data != nil && data.PreviousHeader != nil && data.PreviousHeader.Hash().IsEqual(baBestBlockHeader.Hash()) {
		subtrees = data.Subtrees
	} else if data != nil && data.PreviousHeader != nil {
		b.logger.Warnf("[GetMiningCandidate] Pre-computed data is stale (data prev: %s, current best: %s)", data.PreviousHeader.Hash().String(), baBestBlockHeader.Hash().String())
	}

	// If no complete subtrees, try on-demand incomplete subtree snapshot
	if len(subtrees) == 0 {
		incompleteData := b.subtreeProcessor.GetIncompleteSubtreeMiningData(ctx)
		if incompleteData != nil && len(incompleteData.Subtrees) > 0 && incompleteData.PreviousHeader.Hash().IsEqual(baBestBlockHeader.Hash()) {
			data = incompleteData
			subtrees = incompleteData.Subtrees
		} else {
			return b.generateEmptyBlockCandidate(ctx, baBestBlockHeader, baBestBlockHeight)
		}
	}

	// Reading the data can wait up to 5 s for the subtree processor, and a reset can empty the pool
	// meanwhile, even fail and be retried, after which the data can hold a new child without its
	// parent. A changed count means one ran since the check above, and its failure note may not be
	// set yet.
	if b.unminedPoolOut() || b.poolResets.Load() != resets {
		return b.emptyCandidateWithoutPool(ctx, baBestBlockHeader, baBestBlockHeight)
	}

	// Apply max block size limit if configured
	maxBlockSize := b.settings.Policy.BlockMaxSize
	if maxBlockSize > 0 && len(subtrees) > 0 {
		var filterErr error
		subtrees, filterErr = b.filterSubtreesByMaxSize(subtrees, maxBlockSize)
		if filterErr != nil {
			return nil, nil, filterErr
		}
	}

	// Compute derived values from subtrees
	var totalFees uint64
	var txCount uint32
	var sizeWithoutCoinbase = uint64(model.BlockHeaderSize)
	subtreeHashes := make([][]byte, len(subtrees))

	topTree, err := subtree.NewIncompleteTreeByLeafCount(len(subtrees))
	if err != nil {
		return nil, nil, errors.NewProcessingError("error creating top tree", err)
	}

	for i, st := range subtrees {
		totalFees += st.Fees
		sizeWithoutCoinbase += st.SizeInBytes
		subtreeHashes[i] = st.RootHash().CloneBytes()

		lenNodes, convErr := safeconversion.IntToUint32(len(st.Nodes))
		if convErr != nil {
			b.logger.Errorf("[GetMiningCandidate] error converting nodes length: %s", convErr)
			continue
		}
		txCount += lenNodes

		_ = topTree.AddNode(*st.RootHash(), st.Fees, st.SizeInBytes)
	}

	// Remove coinbase from tx count (it's a placeholder in the first subtree)
	if txCount > 0 {
		txCount--
	}

	// Compute merkle proof for coinbase
	coinbaseMerkleProof, err := subtree.GetMerkleProofForCoinbase(subtrees)
	if err != nil {
		return nil, nil, errors.NewProcessingError("error getting merkle proof", err)
	}
	merkleProofBytes := make([][]byte, len(coinbaseMerkleProof))
	for i, hash := range coinbaseMerkleProof {
		merkleProofBytes[i] = hash.CloneBytes()
	}

	subtreeCountUint32, _ := safeconversion.IntToUint32(len(subtrees))

	// Compute time-sensitive fields. The candidate time is the wall clock
	// floored at the parent chain's median-time-past+1, so the block we hand
	// to miners cannot violate the median-time rule that block validation
	// enforces (see candidateTime).
	timeNow, err := b.candidateTime(ctx, data.PreviousHeader)
	if err != nil {
		return nil, nil, err
	}

	timeNowUint32, err := safeconversion.Int64ToUint32(timeNow)
	if err != nil {
		return nil, nil, errors.NewProcessingError("error converting time now", err)
	}

	nBits, err := b.getNextNbits(data.PreviousHeader, timeNow)
	if err != nil {
		return nil, nil, err
	}

	if b.settings.ChainCfgParams == nil {
		return nil, nil, errors.NewProcessingError("ChainCfgParams is nil")
	}

	blockSubsidy := util.GetBlockSubsidyForHeight(baBestBlockHeight+1, b.settings.ChainCfgParams)

	// Generate job ID from top tree hash, previous hash, and time
	topTreeRootHash := topTree.RootHash()
	timeBytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(timeBytes, timeNowUint32)
	previousHash := data.PreviousHeader.Hash()
	id := chainhash.HashB(append(append(topTreeRootHash[:], previousHash[:]...), timeBytes...))

	candidate := &model.MiningCandidate{
		Id:                  id,
		PreviousHash:        previousHash[:],
		CoinbaseValue:       totalFees + blockSubsidy,
		Version:             miningCandidateVersion,
		NBits:               nBits.CloneBytes(),
		Height:              baBestBlockHeight + 1, // next block height
		Time:                timeNowUint32,
		MerkleProof:         merkleProofBytes,
		NumTxs:              txCount,
		SizeWithoutCoinbase: sizeWithoutCoinbase,
		SubtreeCount:        subtreeCountUint32,
		SubtreeHashes:       subtreeHashes,
	}

	b.logger.Debugf("[GetMiningCandidate] Returning mining candidate: height=%d, fees=%d, subsidy=%d, txCount=%d, subtreeCount=%d", candidate.Height, totalFees, blockSubsidy, txCount, subtreeCountUint32)

	return candidate, subtrees, nil
}

// filterSubtreesByMaxSize filters subtrees to fit within the configured maximum block size.
// Returns the filtered subtrees slice. Derived values are computed by the caller from the result.
// Returns an error if the first subtree doesn't fit within maxBlockSize.
func (b *BlockAssembler) filterSubtreesByMaxSize(subtrees []*subtree.Subtree, maxBlockSize int) ([]*subtree.Subtree, error) {
	maxBlockSizeUint64 := uint64(maxBlockSize)

	var totalSize = uint64(model.BlockHeaderSize)
	includedSubtrees := make([]*subtree.Subtree, 0, len(subtrees))

	for _, st := range subtrees {
		if totalSize+st.SizeInBytes > maxBlockSizeUint64 {
			break
		}
		totalSize += st.SizeInBytes
		includedSubtrees = append(includedSubtrees, st)
	}

	// If all subtrees fit, return original slice
	if len(includedSubtrees) == len(subtrees) {
		return subtrees, nil
	}

	// If no subtrees fit, return an error
	if len(includedSubtrees) == 0 {
		return nil, errors.NewProcessingError("max block size is less than the size of the subtree")
	}

	return includedSubtrees, nil
}

func (b *BlockAssembler) generateEmptyBlockCandidate(ctx context.Context, bestBlockHeader *model.BlockHeader, bestBlockHeight uint32) (*model.MiningCandidate, []*subtree.Subtree, error) {
	nextBlockHeight := bestBlockHeight + 1

	// Same median-time-past floor as the main candidate path (see candidateTime).
	timeNow, err := b.candidateTime(ctx, bestBlockHeader)
	if err != nil {
		return nil, nil, err
	}

	b.logger.Infof("[generateEmptyBlockCandidate] Generating empty block template for height %d (prev: %s)", nextBlockHeight, bestBlockHeader.Hash())

	timeNowUint32, err := safeconversion.Int64ToUint32(timeNow)
	if err != nil {
		return nil, nil, errors.NewProcessingError("error converting time", err)
	}

	nBits, err := b.getNextNbits(bestBlockHeader, timeNow)
	if err != nil {
		return nil, nil, err
	}

	blockSubsidy := util.GetBlockSubsidyForHeight(nextBlockHeight, b.settings.ChainCfgParams)

	// The id covers the time as well as the parent, as the main candidate's does. A job keeps the
	// time it was issued with, and a solution that omits its time is mined with the job's. With an id
	// from the parent alone every poll at one tip shared a job, each poll overwrote its time, and a
	// miner still hashing an earlier poll's time submitted a header the node rebuilt with a later one,
	// which failed the proof-of-work check. A poll with a different candidate time now gets a job of
	// its own. Polls that share a time, in the same second or while the median-time-past floor holds
	// the time fixed, share a job and that time.
	timeBytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(timeBytes, timeNowUint32)
	previousHash := bestBlockHeader.Hash()
	id := chainhash.HashB(append(previousHash.CloneBytes(), timeBytes...))

	// Version uses miningCandidateVersion (same as the main candidate) rather than the tip's version.
	miningCandidate := &model.MiningCandidate{
		Id:                  id,
		PreviousHash:        previousHash[:],
		CoinbaseValue:       blockSubsidy,
		Version:             miningCandidateVersion,
		NBits:               nBits[:],
		Time:                timeNowUint32,
		Height:              nextBlockHeight,
		NumTxs:              0,
		SizeWithoutCoinbase: uint64(model.BlockHeaderSize),
		MerkleProof:         [][]byte{},
		SubtreeHashes:       [][]byte{},
	}

	b.logger.Infof("[generateEmptyBlockCandidate] Empty block template: height=%d, subsidy=%d, prev=%s", nextBlockHeight, blockSubsidy, bestBlockHeader.Hash())

	return miningCandidate, []*subtree.Subtree{}, nil
}

// reorgNeedsReset decides whether a reorg must go through a full reset instead of
// subtreeProcessor.Reorg.
//
// A reorg whose deeper side reaches the effective UTXO retention can bring forward
// blocks whose transactions the pruner has already deleted (delete-at-height is
// height + retention), which reorgBlocks cannot handle after its commit point, so
// those reorgs reset at any height. Reorgs of at least CoinbaseMaturity blocks reset
// above height 1000; below that the incremental reorg is kept. A retention of 0
// means pruning is disabled, so only the maturity rule applies.
//
// moveBack is what bounds the risk: the pruner runs at most up to block assembly's
// tip (checkBlockAssemblySafeForPruner), so a side-chain record stamped after the
// fork is deletable only once the main chain is retention blocks past it. Taking
// the deeper of the two sides is deliberately conservative, and >= resets one block
// before the earliest deletable height. Catch-up without a moveBack does not come
// through here.
//
// It returns which rule fired, for the log, or "" when the reorg can go in place.
func reorgNeedsReset(moveBack, moveForward int, currentHeight, coinbaseMaturity, utxoRetention uint32) string {
	depth := uint64(max(moveBack, moveForward)) //nolint:gosec // block counts, never negative

	if utxoRetention > 0 && depth >= uint64(utxoRetention) {
		return "depth reaches UTXO retention"
	}

	if depth >= uint64(coinbaseMaturity) && currentHeight > 1000 {
		return "depth reaches coinbase maturity above height 1000"
	}

	return ""
}

// handleReorg handles blockchain reorganization.
//
// Parameters:
//   - ctx: Context for cancellation
//   - header: New block header
//   - height: New block height
//
// Returns:
//   - error: Any error encountered during reorganization
func (b *BlockAssembler) handleReorg(ctx context.Context, header *model.BlockHeader, height uint32) error {
	startTime := time.Now()

	prometheusBlockAssemblerReorg.Inc()

	moveBackBlocksWithMeta, moveForwardBlocksWithMeta, err := b.getReorgBlocks(ctx, header, height)
	if err != nil {
		return errors.NewProcessingError("error getting reorg blocks", err)
	}

	b.logger.Infof("[BlockAssembler] handling reorg, moveBackBlocks: %d, moveForwardBlocks: %d", len(moveBackBlocksWithMeta), len(moveForwardBlocksWithMeta))

	_, currentHeight := b.CurrentBlock()

	if why := reorgNeedsReset(len(moveBackBlocksWithMeta), len(moveForwardBlocksWithMeta), currentHeight, uint32(b.settings.ChainCfgParams.CoinbaseMaturity), b.settings.GetUtxoStoreBlockHeightRetention()); why != "" {
		// large reorg, log it and Reset the block assembler
		b.logger.Warnf("[BlockAssembler] large reorg detected (%s), resetting block assembly, moveBackBlocks: %d, moveForwardBlocks: %d", why, len(moveBackBlocksWithMeta), len(moveForwardBlocksWithMeta))

		// make sure we wait for the reset to complete
		// validateInputs=true: getConflictingNodes() may miss conflicts not stored in subtree
		// files; validateUnminedTxInputs() independently catches them via SpendingData.
		err = b.resetToBlockAndRecord(ctx, header, height, true)

		if err != nil {
			return errors.NewProcessingError("error resetting after large reorg", err)
		}

		// return an error to indicate we reset due to a large reorg
		return errors.NewBlockAssemblyResetError("large reorg, moveBackBlocks: %d, moveForwardBlocks: %d, resetting block assembly", len(moveBackBlocksWithMeta), len(moveForwardBlocksWithMeta))
	}

	b.lowerProcessedBlockBelow(moveBackBlocksWithMeta)

	hasInvalidBlock := false

	moveBackBlocks := make([]*model.Block, len(moveBackBlocksWithMeta))
	for i, moveBackBlockWithMeta := range moveBackBlocksWithMeta {
		if moveBackBlockWithMeta.meta.Invalid {
			hasInvalidBlock = true
		}

		moveBackBlocks[i] = moveBackBlockWithMeta.block
	}

	moveForwardBlocks := make([]*model.Block, len(moveForwardBlocksWithMeta))
	for i, moveForwardBlockWithMeta := range moveForwardBlocksWithMeta {
		moveForwardBlocks[i] = moveForwardBlockWithMeta.block
	}

	reset := hasInvalidBlock
	reorgFailed := false

	// now do the reorg in the subtree processor
	if err = b.subtreeProcessor.Reorg(moveBackBlocks, moveForwardBlocks, subtreeprocessor.WithTipSeenAt(b.tipSeenAt)); err != nil {
		b.logger.Warnf("[BlockAssembler] error doing reorg, will reset instead: %v", err)
		// fallback to full reset
		reset = true
		reorgFailed = true
	}

	b.takeDeferredMarkOffs(ctx)

	if reset {
		// we have an invalid block in the reorg or reorg failed, we need to reset the block assembly and load the unmined transactions again
		b.logger.Warnf("[BlockAssembler] reorg contains invalid block, resetting block assembly, moveBackBlocks: %d, moveForwardBlocks: %d", len(moveBackBlocks), len(moveForwardBlocks))

		// Only validate inputs when the Reorg itself failed — in that case
		// getConflictingNodes() may miss conflicts not stored in subtree files and
		// validateUnminedTxInputs() independently catches them via SpendingData.
		// When Reorg succeeded (e.g. reset is due to hasInvalidBlock), conflicts were
		// already detected by reorgBlocks; re-running validateInputs here is redundant
		// and currently broken (fields.Inputs alone does not populate data.Tx in the
		// SQL store, so validateUnminedTxInputs always returns false).
		err = b.resetToBlockAndRecord(ctx, header, height, reorgFailed)

		if err != nil {
			return errors.NewProcessingError("error resetting block assembly after reorg with invalid block", err)
		}

		prometheusBlockAssemblerReorgDuration.Observe(float64(time.Since(startTime).Microseconds()) / 1_000_000)

		// Return ErrBlockAssemblyReset so that processNewBlockAnnouncement knows not to
		// overwrite the reset's setBestBlockHeader with a potentially stale value.
		// This matches the large-reorg path above which also returns ErrBlockAssemblyReset.
		return errors.NewBlockAssemblyResetError("reorg fallback reset, moveBackBlocks: %d, moveForwardBlocks: %d", len(moveBackBlocks), len(moveForwardBlocks))
	}

	prometheusBlockAssemblerReorgDuration.Observe(float64(time.Since(startTime).Microseconds()) / 1_000_000)

	return nil
}

// handleCatchUp executes a forward-only catch-up. Delegates to the subtree
// processor's reorgBlocks fast path (the `len(moveBackBlocks)==0 && len(moveForwardBlocks)>0`
// branch), which drains the queue into the subtrees first, so every block's remainder pass
// filters the backlog, then iterates moveForwardBlock per block with skipNotification +
// skipDequeue on every block except the last, and rolls back to the drained pre-catchup
// state on mid-loop failure. ctx is unused at this layer — Reorg controls
// its own internal lifecycle via reorgBlockChan.
func (b *BlockAssembler) handleCatchUp(_ context.Context, moveForward []blockWithMeta) error {
	if len(moveForward) == 0 {
		return nil
	}

	prometheusBlockAssemblerCatchUp.Inc()
	b.logger.Infof("[BlockAssembler] catching up %d block(s)", len(moveForward))

	blocks := make([]*model.Block, len(moveForward))
	for i, bwm := range moveForward {
		blocks[i] = bwm.block
	}
	// MUST be non-nil empty slice — reorgBlocks rejects nil (SubtreeProcessor.go:2778)
	// but takes the fast path at len(moveBackBlocks)==0 (SubtreeProcessor.go:2794).
	return b.subtreeProcessor.Reorg([]*model.Block{}, blocks)
}

// getReorgBlocks retrieves blocks involved in reorganization.
//
// Parameters:
//   - ctx: Context for cancellation
//   - header: Target block header
//   - height: Target block height
//
// Returns:
//   - []*model.Block: Blocks to move down
//   - []*model.Block: Blocks to move up
//   - error: Any error encountered
func (b *BlockAssembler) getReorgBlocks(ctx context.Context, header *model.BlockHeader, height uint32) ([]blockWithMeta, []blockWithMeta, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "getReorgBlocks",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockAssemblerGetReorgBlocksDuration),
		tracing.WithLogMessage(b.logger, "[getReorgBlocks] called"),
	)
	defer deferFn()

	moveBackBlockHeadersWithMeta, moveForwardBlockHeadersWithMeta, err := b.getReorgBlockHeaders(ctx, header, height)
	if err != nil {
		return nil, nil, errors.NewServiceError("error getting reorg block headers", err)
	}

	// moveForwardBlocks will contain all blocks we need to move up to get to the new tip from the common ancestor
	moveForwardBlocks := make([]blockWithMeta, 0, len(moveForwardBlockHeadersWithMeta))

	// moveBackBlocks will contain all blocks we need to move down to get to the common ancestor
	moveBackBlocks := make([]blockWithMeta, 0, len(moveBackBlockHeadersWithMeta))

	// Both loops below run one GetBlock round trip per block inside a single pass
	// of the main select, so each iteration beats. The beat sits at the top, so for
	// every block after the first it proves the previous fetch returned: a fetch
	// that stops progressing still goes stale. BeatIfStarted so a future startup
	// caller cannot arm the probe (issue 1447).
	var block *model.Block
	for _, headerWithMeta := range moveForwardBlockHeadersWithMeta {
		b.heartbeat.BeatIfStarted()

		block, err = b.blockchainClient.GetBlock(ctx, headerWithMeta.header.Hash())
		if err != nil {
			return nil, nil, errors.NewServiceError("error getting block", err)
		}

		moveForwardBlocks = append(moveForwardBlocks, blockWithMeta{
			block: block,
			meta:  headerWithMeta.meta,
		})
	}

	for _, headerWithMeta := range moveBackBlockHeadersWithMeta {
		b.heartbeat.BeatIfStarted()

		block, err = b.blockchainClient.GetBlock(ctx, headerWithMeta.header.Hash())
		if err != nil {
			return nil, nil, errors.NewServiceError("error getting block", err)
		}

		moveBackBlocks = append(moveBackBlocks, blockWithMeta{
			block: block,
			meta:  headerWithMeta.meta,
		})
	}

	return moveBackBlocks, moveForwardBlocks, nil
}

// getReorgBlockHeaders returns the block headers that need to be moved down and up to get to the new tip
// it is based on a common ancestor between the current chain and the new chain
// TODO optimize this function
func (b *BlockAssembler) getReorgBlockHeaders(ctx context.Context, header *model.BlockHeader, height uint32) ([]blockHeaderWithMeta, []blockHeaderWithMeta, error) {
	if header == nil {
		return nil, nil, errors.NewError("header is nil")
	}

	// We want to use block locators to find the common ancestor
	// This is because block locators are more efficient than fetching blocks
	// and we want to avoid fetching blocks that we don't need

	// We will get a block locator for requested header
	// and another block locator for on the best block header

	// Important: in order to compare 2 block locators, it is critical that
	// the starting height of both locators is the same
	// otherwise the common ancestor might be the genesis block
	// because none of the mentioned block hashes in the block locators
	// are necessarily going to be on the same height

	baBestBlockHeader, baBestBlockHeight := b.CurrentBlock()
	if baBestBlockHeader == nil {
		return nil, nil, errors.NewProcessingError("best block header is nil, reorg not possible")
	}

	startingHeight := baBestBlockHeight
	if height < startingHeight {
		startingHeight = height
	}

	currentChainLocator, err := b.blockchainClient.GetBlockLocator(ctx, baBestBlockHeader.Hash(), startingHeight)
	if err != nil {
		return nil, nil, errors.NewServiceError("error getting current chain block locator", err)
	}

	newChainLocator, err := b.blockchainClient.GetBlockLocator(ctx, header.Hash(), startingHeight)
	if err != nil {
		return nil, nil, errors.NewServiceError("error getting new chain block locator", err)
	}

	newChainLocatorSet := make(map[chainhash.Hash]struct{}, len(newChainLocator))
	for _, h := range newChainLocator {
		newChainLocatorSet[*h] = struct{}{}
	}

	var commonAncestorHash *chainhash.Hash
	for _, currentHash := range currentChainLocator {
		if _, ok := newChainLocatorSet[*currentHash]; ok {
			commonAncestorHash = currentHash
			break
		}
	}

	if commonAncestorHash == nil {
		return nil, nil, errors.NewProcessingError("common ancestor not found, reorg not possible")
	}

	commonAncestor, commonAncestorMeta, err := b.blockchainClient.GetBlockHeader(ctx, commonAncestorHash)
	if err != nil {
		return nil, nil, errors.NewServiceError("error getting common ancestor header", err)
	}

	if commonAncestor == nil || commonAncestorMeta == nil {
		return nil, nil, errors.NewProcessingError("common ancestor not found, reorg not possible")
	}

	// Get headers from current tip down to common ancestor
	headerCount := baBestBlockHeight - commonAncestorMeta.Height + 1

	moveBackBlockHeaders, moveBackBlockHeaderMetas, err := b.blockchainClient.GetBlockHeaders(ctx, baBestBlockHeader.Hash(), uint64(headerCount))
	if err != nil {
		return nil, nil, errors.NewServiceError("error getting current chain headers", err)
	}

	moveBackBlockHeadersWithMeta := make([]blockHeaderWithMeta, 0, len(moveBackBlockHeaders))
	for i, moveBackBlockHeader := range moveBackBlockHeaders {
		moveBackBlockHeadersWithMeta = append(moveBackBlockHeadersWithMeta, blockHeaderWithMeta{
			header: moveBackBlockHeader,
			meta:   moveBackBlockHeaderMetas[i],
		})
	}

	// Handle empty moveBackBlockHeaders or when length is 1 (only common ancestor)
	var filteredMoveBack []blockHeaderWithMeta
	if len(moveBackBlockHeaders) > 1 {
		filteredMoveBack = moveBackBlockHeadersWithMeta[:len(moveBackBlockHeadersWithMeta)-1]
	}

	// Get headers from new tip down to common ancestor
	moveForwardBlockHeaders, moveForwardBlockHeaderMetas, err := b.blockchainClient.GetBlockHeaders(ctx, header.Hash(), uint64(height-commonAncestorMeta.Height))
	if err != nil {
		return nil, nil, errors.NewServiceError("error getting new chain headers", err)
	}

	moveForwardBlockHeadersWithMeta := make([]blockHeaderWithMeta, 0, len(moveForwardBlockHeaders))
	for i, moveForwardBlockHeader := range moveForwardBlockHeaders {
		moveForwardBlockHeadersWithMeta = append(moveForwardBlockHeadersWithMeta, blockHeaderWithMeta{
			header: moveForwardBlockHeader,
			meta:   moveForwardBlockHeaderMetas[i],
		})
	}

	// reverse moveForwardBlocks slice
	for i := len(moveForwardBlockHeadersWithMeta)/2 - 1; i >= 0; i-- {
		opp := len(moveForwardBlockHeadersWithMeta) - 1 - i
		moveForwardBlockHeadersWithMeta[i], moveForwardBlockHeadersWithMeta[opp] = moveForwardBlockHeadersWithMeta[opp], moveForwardBlockHeadersWithMeta[i]
	}

	maxGetReorgHashes := b.settings.BlockAssembly.MaxGetReorgHashes
	if len(filteredMoveBack) > maxGetReorgHashes {
		currentHeader, currentHeight := b.CurrentBlock()
		b.logger.Errorf("reorg is too big, max block reorg: current hash: %s, current height: %d, new hash: %s, new height: %d, common ancestor hash: %s, common ancestor height: %d, move down block count: %d, move up block count: %d", currentHeader.Hash(), currentHeight, header.Hash(), height, commonAncestor.Hash(), commonAncestorMeta.Height, len(filteredMoveBack), len(moveForwardBlockHeaders))
		return nil, nil, errors.NewProcessingError("reorg is too big, max block reorg: %d", maxGetReorgHashes)
	}

	return filteredMoveBack, moveForwardBlockHeadersWithMeta, nil
}

// getNextNbits retrieves the next required work difficulty target.
//
// Returns:
//   - *model.NBit: Next difficulty target
//   - error: Any error encountered during retrieval
func (b *BlockAssembler) getNextNbits(baBestBlockHeader *model.BlockHeader, nextBlockTime int64) (*model.NBit, error) {
	nbit, err := b.blockchainClient.GetNextWorkRequired(context.Background(), baBestBlockHeader.Hash(), nextBlockTime)
	if err != nil {
		return nil, errors.NewProcessingError("error getting next work required", err)
	}

	return nbit, nil
}

// validateParentChain validates that unmined transactions have their parent transactions
// either on the best chain or also unmined (to be processed together).
//
// Parameters:
//   - ctx: Context for cancellation
//   - unminedTxs: List of unmined transactions to validate
//   - bestBlockHeaderIDsMap: Map of block IDs on the best chain
//
// Returns:
//   - []*utxo.UnminedTransaction: List of transactions. Invalid parent chains are filtered only if
//     OnRestartRemoveInvalidParentChainTxs is enabled. A tx that sorts before its unmined parent,
//     and its descendants, are dropped when this function runs. With filtering
//     off, a failing parent listed before the unmined parent skips the direct ordering check.
//   - error: Context cancellation error if cancelled, nil otherwise
func (b *BlockAssembler) validateParentChain(
	ctx context.Context,
	unminedTxs []*utxo.UnminedTransaction,
	bestBlockHeaderIDsMap map[uint32]bool,
) ([]*utxo.UnminedTransaction, error) {
	return b.validateParentChainOn(ctx, unminedTxs, bestBlockHeaderIDsMap, nil, false)
}

// laneLookupWait answers pos on view, waiting for a spilled row the lookup queued
// (lane.ChainView.LookupWait), so an empty overflow cache is read back. A wait beats the heartbeat
// when it ends, answered or not: a reset holds block assembly through these lookups, and a batch of
// them, or the input check's retries of one, can wait far longer than one wait's bound.
func (b *BlockAssembler) laneLookupWait(ctx context.Context, view *lane.ChainView, pos uint64) lane.Answer {
	if a := view.Lookup(pos); a.Via != lane.ViaUnread {
		return a
	}

	a := view.LookupWait(ctx, pos)
	b.heartbeat.BeatIfStarted()

	return a
}

// laneOffChainHeightWait is view.OffChainHeight, waiting for a spilled row the look queued as
// laneLookupWait does, and beating the heartbeat when that wait ends.
func (b *BlockAssembler) laneOffChainHeightWait(ctx context.Context, view *lane.ChainView, pos uint64) (uint32, bool, bool) {
	if height, taken, judged := view.OffChainHeight(pos); judged {
		return height, taken, judged
	}

	height, taken, judged := view.OffChainHeightWait(ctx, pos)
	b.heartbeat.BeatIfStarted()

	return height, taken, judged
}

// parentMinedByRows reports whether rows, the target's chain, take tx's parent at parentIdx of its
// TxInpoints.ParentTxHashes, by the lane position tx carries for it. It waits for a spilled row the
// lookup queued (laneLookupWait), so an empty overflow cache is read back.
func (b *BlockAssembler) parentMinedByRows(ctx context.Context, rows *lane.ChainView, tx *utxo.UnminedTransaction, parentIdx int) (bool, error) {
	if parentIdx >= len(tx.ParentLanePositions) || !lane.Valid(tx.ParentLanePositions[parentIdx]) {
		lane.CountStrictRefusal(laneService, lane.StrictStoreRead, lane.StrictReasonParentMissing, 1)

		return false, errors.NewProcessingError("[validateParentChain] transaction %s carries no lane position for its parent %d, so the reload cannot judge it", tx.Hash.String(), parentIdx)
	}

	a := b.laneLookupWait(ctx, rows, tx.ParentLanePositions[parentIdx])
	if a.Via == lane.ViaUnread {
		return false, errors.NewProcessingError("[validateParentChain] the lane index cannot read a row that may take parent %d of transaction %s", parentIdx, tx.Hash.String())
	}

	return a.Mined, nil
}

// validateParentChainOn is validateParentChain judging whether a parent is mined by parentRows, the
// lane rows of the reload target's chain, when not nil (the reload from the lane window at
// utxostore_laneMigration lanes), from each transaction's ParentLanePositions. A parent position
// the rows cannot judge fails it, as the window read does.
func (b *BlockAssembler) validateParentChainOn(
	ctx context.Context,
	unminedTxs []*utxo.UnminedTransaction,
	bestBlockHeaderIDsMap map[uint32]bool,
	parentRows *lane.ChainView,
	byRows bool,
) ([]*utxo.UnminedTransaction, error) {

	if len(unminedTxs) == 0 {
		return unminedTxs, nil
	}

	b.logger.Infof("[BlockAssembler][validateParentChain] Starting parent chain validation for %d unmined transactions", len(unminedTxs))

	filteringEnabled := b.settings.BlockAssembly.OnRestartRemoveInvalidParentChainTxs

	// Cascade tracking: when a parent is conflicting (or descended from a conflicting
	// tx via this run), we must reject the child AND propagate the conflicting flag.
	// The sort order (createdAt) normally processes parents before children, so by the
	// time we reach a child, any rejected ancestor in our list is already in these maps.
	// It does not always: a child created before its parent sorts first, and is dropped
	// for ordering (orderingDropped below).
	//   - conflictingDescendants: cascade triggered by a conflicting ancestor; gets
	//     propagated to the UTXO store via MarkConflictingRecursively at end of run
	//   - rejectedHashes: every tx filtered for an invalid parent chain, and only when
	//     filtering is enabled (not txs dropped for ordering, see orderingDropped); used
	//     purely in-memory to cascade-filter descendants
	conflictingDescendants := make(map[chainhash.Hash]struct{})
	rejectedHashes := make(map[chainhash.Hash]struct{})

	// orderingDropped holds every tx dropped because a parent sorts after it, or because one
	// of its parents was. Unlike rejectedHashes it applies whether or not filtering is
	// enabled: the drop is unconditional, so a descendant would have a parent that is not
	// in block assembly.
	orderingDropped := make(map[chainhash.Hash]struct{})

	// OPTIMIZATION: Two-pass approach to minimize memory usage
	// Pass 1: Collect only the parent hashes that are actually referenced
	// This is MUCH smaller than indexing all transactions
	referencedParents := make(map[chainhash.Hash]bool)
	for _, tx := range unminedTxs {
		parentHashes := tx.TxInpoints.GetParentTxHashes()
		for _, parentHash := range parentHashes {
			referencedParents[parentHash] = true
		}
	}
	b.logger.Debugf("[BlockAssembler][validateParentChain] Found %d unique parent references out of %d transactions", len(referencedParents), len(unminedTxs))

	// Pass 2: Build index ONLY for transactions that are referenced as parents
	// This dramatically reduces memory usage from O(all_txs) to O(referenced_parents)
	parentIndexMap := make(map[chainhash.Hash]int, len(referencedParents))
	for idx, unminedTx := range unminedTxs {
		if referencedParents[unminedTx.Node.Hash] {
			parentIndexMap[unminedTx.Node.Hash] = idx
		}
	}

	validTxs := make([]*utxo.UnminedTransaction, 0, len(unminedTxs))
	skippedCount := 0
	batchSize := b.settings.BlockAssembly.ParentValidationBatchSize

	// Process transactions in batches for performance
	for i := 0; i < len(unminedTxs); i += batchSize {
		// Beat once per batch, at the top, so for every batch after the first it
		// proves the previous one finished (issue 1447). BeatIfStarted because
		// this also runs from Start, before the main loop owns the heartbeat.
		b.heartbeat.BeatIfStarted()

		// Check for context cancellation at start of each batch
		select {
		case <-ctx.Done():
			b.logger.Infof("[BlockAssembler][validateParentChain] Parent validation cancelled during batch processing at index %d", i)
			return nil, ctx.Err()
		default:
		}
		end := i + batchSize
		if end > len(unminedTxs) {
			end = len(unminedTxs)
		}
		batch := unminedTxs[i:end]

		// Collect all unique parent transaction IDs in this batch
		parentTxIDs := make([]chainhash.Hash, 0, len(batch)*2) // Assume average 2 inputs per tx
		parentTxIDMap := make(map[chainhash.Hash]bool)

		for _, tx := range batch {
			parentHashes := tx.TxInpoints.GetParentTxHashes()
			for _, parentTxID := range parentHashes {
				if !parentTxIDMap[parentTxID] {
					parentTxIDs = append(parentTxIDs, parentTxID)
					parentTxIDMap[parentTxID] = true
				}
			}
		}

		// Batch query parent transaction metadata from UTXO store
		var parentMetadata map[chainhash.Hash]*meta.Data

		// The parents the store reported as not found, as against those it failed to read.
		parentNotFound := make(map[chainhash.Hash]bool)
		if len(parentTxIDs) > 0 {
			// Use BatchDecorate for efficient batch fetching of parent metadata
			parentMetadata = make(map[chainhash.Hash]*meta.Data)

			// Create UnresolvedMetaData slice for batch operation
			unresolvedParents := make([]*utxo.UnresolvedMetaData, 0, len(parentTxIDs))
			for parentIdx, parentTxID := range parentTxIDs {
				unresolvedParents = append(unresolvedParents, &utxo.UnresolvedMetaData{
					Hash: parentTxID,
					Idx:  parentIdx,
				})
			}

			// Batch fetch all parent metadata at once
			// Request only the fields we need for validation
			parentFields := []fields.FieldName{fields.BlockIDs, fields.Locked, fields.Conflicting, fields.Creating}
			if parentRows == nil {
				parentFields = append(parentFields, fields.UnminedSince) // parentRows judge a parent without it
			}

			err := b.utxoStore.BatchDecorate(ctx, unresolvedParents, parentFields...)
			if err != nil {
				// Log the batch error but continue - individual errors are in UnresolvedMetaData
				b.logger.Warnf("[BlockAssembler][validateParentChain] BatchDecorate error (will check individual results): %v", err)
			}

			// Process results - check each parent's fetch result
			for _, unresolved := range unresolvedParents {
				if unresolved.Err != nil {
					if errors.Is(unresolved.Err, errors.ErrTxNotFound) || errors.Is(unresolved.Err, errors.ErrNotFound) {
						parentNotFound[unresolved.Hash] = true
					}

					// Parent doesn't exist or error retrieving it
					b.logger.Errorf("[BlockAssembler][validateParentChain] Failed to get parent tx %s metadata: %v",
						unresolved.Hash.String(), unresolved.Err)
					continue
				}

				if unresolved.Data != nil {
					parentMetadata[unresolved.Hash] = unresolved.Data
				}
			}
		}

		// Validate each transaction in the batch
		for batchIdx, tx := range batch {
			// First check: Is this transaction already on the best chain?
			// If yes, we filter it out (it shouldn't be in unmined list, but be defensive)
			// The lane window's reload (byRows) has judged it unmined by the lane rows, which its
			// block IDs do not overrule.
			if len(tx.BlockIDs) > 0 && !byRows {
				onBestChain := false
				for _, blockID := range tx.BlockIDs {
					if bestBlockHeaderIDsMap[blockID] {
						onBestChain = true
						break
					}
				}
				if onBestChain {
					// Transaction is already on the best chain
					// (though it shouldn't be in unmined list - this is a data inconsistency)
					b.logger.Warnf("[BlockAssembler][validateParentChain] Transaction %s is already on best chain but marked as unmined", tx.Hash.String())
					if b.settings.BlockAssembly.OnRestartRemoveInvalidParentChainTxs {
						// Filtering enabled - skip this transaction
						skippedCount++
						continue
					}
					// Filtering disabled - keep transaction despite being on best chain
				}
				// Transaction has BlockIDs but not on best chain - it's on an orphaned chain
				// Continue to validate its parents to decide if it can be re-included
			}

			allParentsValid := true
			invalidReason := ""

			// Check each parent transaction
			parentHashes := tx.TxInpoints.GetParentTxHashes()
			unminedParents := make([]chainhash.Hash, 0) // Track which parents are unmined

			// A parent dropped for ordering earlier in this run drops this tx too. Look at every
			// parent for it, before the checks below stop at the first bad one, so the verdict
			// does not depend on the order of the parents. The checks below still run in full,
			// so what they record (conflicting marks, the drop set) is as if there were no
			// ordering drop.
			parentOrderingDropped := false

			for _, parentTxID := range parentHashes {
				if _, dropped := orderingDropped[parentTxID]; dropped {
					parentOrderingDropped = true
					b.logger.Warnf("[BlockAssembler][validateParentChain] Skipping tx %s: parent tx %s was dropped for ordering (cascade)", tx.Hash.String(), parentTxID.String())

					break
				}
			}

			for parentIdx, parentTxID := range parentHashes {
				// Cascade: parent was filtered earlier in this run as conflicting (or
				// descendant of conflicting). Reject this child too AND propagate the
				// conflicting flag — the parent's store metadata may not yet reflect
				// the conflict, so we cannot rely on parentMeta.Conflicting alone.
				if _, isConflictingCascade := conflictingDescendants[parentTxID]; isConflictingCascade {
					allParentsValid = false
					invalidReason = fmt.Sprintf("parent tx %s is conflicting (cascade)", parentTxID.String())
					b.logger.Warnf(logTxInvalidParent, tx.Hash.String(), invalidReason)
					if filteringEnabled {
						conflictingDescendants[tx.Hash] = struct{}{}
					}
					break
				}

				// Cascade: parent was filtered earlier in this run for some other reason
				// (missing, orphaned, etc). Reject without marking conflicting.
				if _, isRejectedCascade := rejectedHashes[parentTxID]; isRejectedCascade {
					allParentsValid = false
					invalidReason = fmt.Sprintf("parent tx %s was filtered earlier in this run (cascade)", parentTxID.String())
					b.logger.Warnf(logTxInvalidParent, tx.Hash.String(), invalidReason)
					break
				}

				// Check if parent exists in UTXO store
				parentMeta, exists := parentMetadata[parentTxID]
				if !exists && parentRows != nil && parentNotFound[parentTxID] {
					// At lanes nothing preserves the parent of an unmined child, so the pruner may
					// have deleted a parent a row of the chain takes. A parent the store failed to read
					// is not judged so: it may still be conflicting or being created.
					mined, err := b.parentMinedByRows(ctx, parentRows, tx, parentIdx)
					if err != nil {
						return nil, err
					}

					if mined {
						continue
					}
				}

				if !exists {
					// Parent not found in UTXO store at all
					// This means BatchDecorate couldn't find it - it doesn't exist
					allParentsValid = false
					invalidReason = fmt.Sprintf("parent tx %s not found in UTXO store", parentTxID.String())
					b.logger.Warnf(logTxInvalidParent, tx.Hash.String(), invalidReason)
					break
				}

				if parentMeta.Conflicting {
					allParentsValid = false
					invalidReason = fmt.Sprintf("parent tx %s is conflicting", parentTxID.String())
					b.logger.Warnf(logTxInvalidParent, tx.Hash.String(), invalidReason)
					if filteringEnabled {
						conflictingDescendants[tx.Hash] = struct{}{}
					}
					break
				}

				if parentMeta.Creating {
					// Parent is mid create-first flight: its own input spends are
					// unconfirmed, so this child cannot be restored yet. Reject without
					// marking conflicting; recovery finalizes the parent and the next
					// restore picks the child up.
					allParentsValid = false
					invalidReason = fmt.Sprintf("parent tx %s is still being created", parentTxID.String())
					b.logger.Warnf("[BlockAssembler][validateParentChain] Transaction %s has invalid parent: %s", tx.Hash.String(), invalidReason)
					break
				}

				if parentRows != nil {
					mined, err := b.parentMinedByRows(ctx, parentRows, tx, parentIdx)
					if err != nil {
						return nil, err
					}

					switch _, isInUnminedList := parentIndexMap[parentTxID]; {
					case mined:
						continue
					case isInUnminedList:
						unminedParents = append(unminedParents, parentTxID)

						continue
					}

					allParentsValid = false
					invalidReason = fmt.Sprintf("parent tx %s is unmined but not in processing list", parentTxID.String())
					b.logger.Warnf(logTxInvalidParent, tx.Hash.String(), invalidReason)

					break
				}

				// CRITICAL: Check UnminedSince FIRST (authoritative indicator of mined status)
				// UnminedSince is the authoritative indicator:
				//   - UnminedSince == 0: Transaction is mined on the longest chain
				//   - UnminedSince > 0: Transaction is NOT mined on the longest chain (value is block height when unmarked)
				// BlockIDs is a historical record of ALL blocks containing this tx (can include forks)
				//
				// The key insight: After a reorg, a parent tx may have:
				//   - BlockIDs = [5640] (block on wrong chain)
				//   - UnminedSince = 5650 (marked unmined because 5640 is not on longest chain)
				// We must check UnminedSince FIRST to avoid false "wrong chain" warnings
				if parentMeta.UnminedSince > 0 {
					// Parent is unmined (confirmed by UnminedSince field)
					// Check if it's in our unmined list
					if _, isInUnminedList := parentIndexMap[parentTxID]; isInUnminedList {
						// It's in our list - track it for ordering validation
						unminedParents = append(unminedParents, parentTxID)
					} else {
						// Unmined but not in our list - this is a problem
						allParentsValid = false
						invalidReason = fmt.Sprintf("parent tx %s is unmined but not in processing list", parentTxID.String())
						b.logger.Warnf(logTxInvalidParent, tx.Hash.String(), invalidReason)
						break
					}
				} else if len(parentMeta.BlockIDs) > 0 {
					// Parent should be mined (UnminedSince == 0)
					// Verify BlockIDs are on best chain for data consistency
					onBestChain := false
					for _, blockID := range parentMeta.BlockIDs {
						if bestBlockHeaderIDsMap[blockID] {
							onBestChain = true
							break
						}
					}

					if !onBestChain {
						// Data inconsistency: unmined_since=0 BUT block_ids not on best chain
						// This indicates transactions weren't properly marked as unmined during a fork
						// This is a data integrity issue that must be fixed at the source (catchup.go)
						allParentsValid = false
						invalidReason = fmt.Sprintf("parent tx %s is on wrong chain (blocks: %v) and not in unmined list - data integrity issue from fork handling",
							parentTxID.String(), parentMeta.BlockIDs)
						b.logger.Warnf(logTxInvalidParent, tx.Hash.String(), invalidReason)
						break
					}
					// else: parent is mined on best chain - all good, continue
				} else {
					// No BlockIDs and UnminedSince=0 - data inconsistency
					// This should never happen - a tx with unmined_since=0 should have BlockIDs
					allParentsValid = false
					invalidReason = fmt.Sprintf("parent tx %s has data inconsistency (unmined_since=0 but no block_ids)", parentTxID.String())
					b.logger.Warnf(logTxInvalidParent, tx.Hash.String(), invalidReason)
					break
				}
			}

			if parentOrderingDropped {
				orderingDropped[tx.Hash] = struct{}{}
				skippedCount++

				// Same drop-set bookkeeping as the invalid-parent branch below, so a queued
				// copy of a child of a skipped parent is dropped whatever the order of the parents.
				if filteringEnabled && descendsFromDropped(b.unminedDropHashes, parentHashes) {
					b.unminedDropHashes[tx.Hash] = struct{}{}
				}

				continue
			}

			// Handle transactions with unmined parents that ARE in our list
			// Check if unmined parents appear BEFORE this transaction in the sorted list
			if len(unminedParents) > 0 {
				// Calculate the global index of this transaction directly using batchIdx
				currentIdx := i + batchIdx

				// Check if all unmined parents come BEFORE this transaction
				hasInvalidOrdering := false
				for _, parentTxID := range unminedParents {
					parentIdx, parentExists := parentIndexMap[parentTxID]
					if !parentExists {
						// Parent not in index map - this means it's not in the unmined list
						// This shouldn't happen as we just checked it was referenced
						b.logger.Errorf("[BlockAssembler][validateParentChain] Parent tx %s not found in index map", parentTxID.String())
						hasInvalidOrdering = true
						break
					}

					// Parent must come BEFORE child (lower index)
					if parentIdx >= currentIdx {
						// Parent comes after or at same position as child - invalid ordering
						hasInvalidOrdering = true
						invalidReason = fmt.Sprintf("parent tx %s (index %d) comes after child tx %s (index %d)",
							parentTxID.String(), parentIdx, tx.Hash.String(), currentIdx)
						b.logger.Warnf("[BlockAssembler][validateParentChain] Skipping tx %s: %s", tx.Hash.String(), invalidReason)
						break
					}
				}

				if hasInvalidOrdering {
					orderingDropped[tx.Hash] = struct{}{}
					skippedCount++

					// As in the cascade branch: a skipped parent listed after the unmined one
					// still puts a queued copy of this tx in the drop set.
					if filteringEnabled && descendsFromDropped(b.unminedDropHashes, parentHashes) {
						b.unminedDropHashes[tx.Hash] = struct{}{}
					}

					continue
				}

				// All unmined parents come before this transaction - this is valid
				// The parent transactions will be processed first due to the sorted order
			}

			if allParentsValid {
				validTxs = append(validTxs, tx)
			} else {
				// Transaction has invalid parent chain - use setting to decide whether to exclude
				if filteringEnabled {
					// Filtering enabled - skip and track for cascade filtering of descendants
					rejectedHashes[tx.Hash] = struct{}{}
					skippedCount++

					// A descendant of a record the scan skipped can also be queued
					// through AddTx; drop its queued copy too. Other rejections stay
					// out of the drop set: a child whose parent arrived while the
					// scan ran must still be placed from the queue after its parent.
					if descendsFromDropped(b.unminedDropHashes, parentHashes) {
						b.unminedDropHashes[tx.Hash] = struct{}{}
					}
				} else {
					// Filtering disabled (blockassembly_onRestartRemoveInvalidParentChainTxs = false;
					// the default is true) - keep transaction despite invalid parents
					validTxs = append(validTxs, tx)
				}
			}
		}
	}

	// Propagate conflicting flag to UTXO store for cascaded descendants. This prevents
	// future restarts from re-discovering the same orphans and leaking them into block
	// assembly. Best-effort: even on failure the in-memory filter has already protected
	// the current run.
	if len(conflictingDescendants) > 0 {
		cascadeHashes := make([]chainhash.Hash, 0, len(conflictingDescendants))
		for h := range conflictingDescendants {
			cascadeHashes = append(cascadeHashes, h)
		}
		_, marked, mErr := utxo.MarkConflictingRecursively(ctx, b.utxoStore, cascadeHashes)

		// a failed cascade may still have flipped some of them
		b.txMetaEvictor.Evict(marked)

		if mErr != nil {
			b.logger.Errorf("[BlockAssembler][validateParentChain] failed to mark %d cascaded conflicting txs: %v", len(cascadeHashes), mErr)
		} else {
			b.logger.Infof("[BlockAssembler][validateParentChain] marked %d txs conflicting (descendants of conflicting parents)", len(cascadeHashes))
		}
	}

	filteringStatus := "disabled"
	if filteringEnabled {
		filteringStatus = "enabled"
	}

	if skippedCount > 0 {
		b.logger.Warnf("[BlockAssembler][validateParentChain] Skipped %d transactions due to invalid/missing parent chains (filtering: %s)", skippedCount, filteringStatus)
	}

	b.logger.Infof("[BlockAssembler][validateParentChain] Parent chain validation complete: %d valid, %d skipped (filtering: %s)",
		len(validTxs), skippedCount, filteringStatus)

	return validTxs, nil
}

// stableSortUnminedByCreatedAt orders unmined transactions by CreatedAt (oldest
// first) with a topological tiebreak: when transactions share the same
// CreatedAt, any parent that is also in the set is placed before its children.
//
// CreatedAt is stamped independently per transaction with no enforced gap, and
// has coarse resolution — millisecond on the Aerospike store and one-second on
// the SQLite store (its CURRENT_TIMESTAMP default emits "YYYY-MM-DD HH:MM:SS").
// A parent and child created close together therefore routinely share a
// CreatedAt value. An unstable sort could then emit the child before its
// parent, and validateParentChain treats parent-after-child as invalid ordering
// and drops the child (cascading to its descendants). The stable base sort
// preserves iterator order on ties, and the per-run reorder guarantees parents
// precede their children regardless of iterator order.
//
// It runs on every core with a radix sort (see sortUnminedByCreatedAt) and returns
// false when it had to fall back to the comparison sort.
func stableSortUnminedByCreatedAt(txs []*utxo.UnminedTransaction) bool {
	return sortUnminedByCreatedAt(txs, runtime.GOMAXPROCS(0))
}

// orderEqualCreatedAtRunsParentsFirst reorders, within each maximal run of equal
// CreatedAt in txs (already sorted by CreatedAt), in-set parents before their
// children. Only same-timestamp transactions can be misordered, so unrelated
// timestamps are left untouched.
func orderEqualCreatedAtRunsParentsFirst(txs []*utxo.UnminedTransaction) {
	orderEqualCreatedAtRunsParentsFirstWithHeights(txs, nil)
}

// orderEqualCreatedAtRunsParentsFirstWithHeights is orderEqualCreatedAtRunsParentsFirst for a
// batch whose validated heights sit in a parallel slice, nil when there are none: each height
// moves with its transaction.
func orderEqualCreatedAtRunsParentsFirstWithHeights(txs []*utxo.UnminedTransaction, heights []uint32) {
	var scratch runOrderScratch

	for start := 0; start < len(txs); {
		end := start + 1
		for end < len(txs) && txs[end].CreatedAt == txs[start].CreatedAt {
			end++
		}

		if end-start > 1 {
			var runHeights []uint32
			if heights != nil {
				runHeights = heights[start:end]
			}

			orderRunParentsFirst(txs[start:end], runHeights, &scratch)
		}

		start = end
	}
}

// runOrderScratch holds the buffers orderRunParentsFirst reuses from one run to
// the next. A reload has hundreds of thousands of runs, and allocating a map and
// slices per run dominated the reorder.
type runOrderScratch struct {
	slotKeys  []uint64
	slots     []int
	edgeStart []int
	edges     []int
	depth     []int
	state     []int8
	stack     []int
	count     []int
	reordered []*utxo.UnminedTransaction
	heights   []uint32
}

// hashPrefix is the first 8 bytes of a tx hash, the slot table's key.
func hashPrefix(h *chainhash.Hash) uint64 {
	return binary.LittleEndian.Uint64(h[:8])
}

// orderRunParentsFirst reorders, in place, a run of transactions that all share
// the same CreatedAt so any transaction which is a parent of another in the run
// appears before its children. Transactions with no parent/child relationship
// inside the run keep their incoming relative order (the sort is stable), which
// preserves the iterator's ordering for unrelated transactions.
//
// heights, when not nil, holds a value per transaction of run, and is reordered with it.
func orderRunParentsFirst(run []*utxo.UnminedTransaction, heights []uint32, s *runOrderScratch) {
	n := len(run)

	// Map each hash in the run to its slot so intra-run parent edges can be found:
	// an open-addressing table indexed by the hash's first 8 bytes (tx hashes are
	// uniformly distributed), at most half full. slots holds slot+1, 0 is empty.
	// The prefix only narrows the probe; a match is always the full hash.
	tableSize := 1 << mathbits.Len(uint(2*n-1))
	mask := uint64(tableSize - 1)

	if cap(s.slots) < tableSize {
		s.slotKeys = make([]uint64, tableSize)
		s.slots = make([]int, tableSize)
	}

	slotKeys, slots := s.slotKeys[:tableSize], s.slots[:tableSize]
	clear(slots)

	for i, tx := range run {
		k := hashPrefix(&tx.Node.Hash)

		idx := k & mask
		for slots[idx] != 0 && (slotKeys[idx] != k || run[slots[idx]-1].Node.Hash != tx.Node.Hash) {
			idx = (idx + 1) & mask
		}

		// A repeated hash takes the later slot, as a map assignment would.
		slotKeys[idx], slots[idx] = k, i+1
	}

	slotOf := func(h *chainhash.Hash) (int, bool) {
		k := hashPrefix(h)

		for idx := k & mask; slots[idx] != 0; idx = (idx + 1) & mask {
			if p := slots[idx] - 1; slotKeys[idx] == k && run[p].Node.Hash == *h {
				return p, true
			}
		}

		return 0, false
	}

	// The parents of transaction i, as slots within the run, are
	// edges[edgeStart[i]:edgeStart[i+1]].
	s.edgeStart = resizeInts(s.edgeStart, n+1)
	s.edges = s.edges[:0]

	for i, tx := range run {
		s.edgeStart[i] = len(s.edges)

		if tx.TxInpoints == nil {
			continue
		}

		for _, parentHash := range tx.TxInpoints.GetParentTxHashes() {
			if p, ok := slotOf(&parentHash); ok && p != i {
				s.edges = append(s.edges, p)
			}
		}
	}

	s.edgeStart[n] = len(s.edges)

	// Every depth would be 0 and the stable order unchanged.
	if len(s.edges) == 0 {
		return
	}

	parents := func(v int) []int {
		return s.edges[s.edgeStart[v]:s.edgeStart[v+1]]
	}

	// depth[i] = length of the longest in-run ancestor chain ending at i. A
	// parent always has a strictly smaller depth than its child, so ordering by
	// depth places parents before children. Computed iteratively (explicit
	// stack) to avoid deep recursion on long dependency chains.
	const (
		unvisited int8 = iota
		active
		done
	)

	s.depth = resizeInts(s.depth, n)
	s.stack = s.stack[:0]

	if cap(s.state) < n {
		s.state = make([]int8, n)
	}

	s.state = s.state[:n]
	clear(s.state)

	depth, state := s.depth, s.state
	maxDepth := 0

	for i := 0; i < n; i++ {
		if state[i] != unvisited {
			continue
		}

		s.stack = append(s.stack, i)

		for len(s.stack) > 0 {
			v := s.stack[len(s.stack)-1]

			if state[v] == unvisited {
				state[v] = active
				for _, p := range parents(v) {
					if state[p] == unvisited {
						s.stack = append(s.stack, p)
					}
				}

				continue
			}

			s.stack = s.stack[:len(s.stack)-1]
			if state[v] == done {
				continue
			}

			d := 0
			for _, p := range parents(v) {
				// Parents still active indicate a cycle (impossible for a tx
				// DAG); skip them so this terminates rather than looping.
				if state[p] == done && depth[p]+1 > d {
					d = depth[p] + 1
				}
			}

			depth[v] = d
			state[v] = done
			maxDepth = max(maxDepth, d)
		}
	}

	// Counting sort by depth: stable, so equal depths keep their order.
	s.count = resizeInts(s.count, maxDepth+2)
	clear(s.count)

	for _, d := range depth {
		s.count[d+1]++
	}

	for d := 1; d < len(s.count); d++ {
		s.count[d] += s.count[d-1]
	}

	if cap(s.reordered) < n {
		s.reordered = make([]*utxo.UnminedTransaction, n)
	}

	reordered := s.reordered[:n]

	var reorderedHeights []uint32

	if heights != nil {
		if cap(s.heights) < n {
			s.heights = make([]uint32, n)
		}

		reorderedHeights = s.heights[:n]
	}

	for i, tx := range run {
		pos := s.count[depth[i]]
		reordered[pos] = tx

		if heights != nil {
			reorderedHeights[pos] = heights[i]
		}

		s.count[depth[i]]++
	}

	copy(run, reordered)
	clear(reordered)

	if heights != nil {
		copy(heights, reorderedHeights)
	}
}

// resizeInts returns buf with length n, reallocating only when it is too small.
func resizeInts(buf []int, n int) []int {
	if cap(buf) < n {
		return make([]int, n)
	}

	return buf[:n]
}

// fixUnminedSinceInconsistencies performs a lightweight scan of all records in the UTXO store
// to detect and fix unmined_since inconsistencies: transactions that have block_ids on the
// main chain but still have unmined_since set. This can happen from previous bugs, crashes,
// or timing issues.
//
// This replaces the old fullScan=true approach which scanned all records with full
// deserialization (TxInpoints, file I/O, etc.) causing OOM on large datasets.
// The light scan only fetches txid, block_ids, and unmined_since (3 bins).
func (b *BlockAssembler) fixUnminedSinceInconsistencies(ctx context.Context) error {
	if b.utxoStore == nil {
		return errors.NewServiceError("[BlockAssembler] no utxostore")
	}

	// At utxostore_laneMigration lanes unminedSince does not say what is mined, the lane rows do, so
	// there is nothing to make consistent.
	if b.settings != nil && b.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes {
		b.logger.Infof("[fixUnminedSinceInconsistencies] not run at utxostore_laneMigration=lanes")

		return nil
	}

	b.logger.Infof("[fixUnminedSinceInconsistencies] starting lightweight consistency scan")
	start := time.Now()

	// Build full bestBlockHeaderIDsMap (all headers, not just last 1000)
	_, bestBlockHeaderMeta, err := b.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return errors.NewProcessingError("error getting best block header meta", err)
	}

	scanHeaders := uint64(1000)
	if bestBlockHeaderMeta.Height > 0 {
		scanHeaders = uint64(bestBlockHeaderMeta.Height)
	}

	bestBlockHeader, _ := b.CurrentBlock()
	bestBlockHeaderIDs, err := b.blockchainClient.GetBlockHeaderIDs(ctx, bestBlockHeader.Hash(), scanHeaders)
	if err != nil {
		return errors.NewProcessingError(errGettingBestBlockHeaders, err)
	}

	bestBlockHeaderIDsMap := make(map[uint32]bool, len(bestBlockHeaderIDs))
	for _, id := range bestBlockHeaderIDs {
		bestBlockHeaderIDsMap[id] = true
	}

	b.logger.Infof("[fixUnminedSinceInconsistencies] loaded %d block header IDs, starting scan", len(bestBlockHeaderIDsMap))

	// Get the lightweight consistency scan iterator
	it, err := b.utxoStore.ScanInconsistentUnminedTxs()
	if err != nil {
		return errors.NewProcessingError("error creating consistency scan iterator", err)
	}
	if it == nil {
		// SQL store returns nil — no consistency scan needed
		b.logger.Infof("[fixUnminedSinceInconsistencies] store does not support consistency scan, skipping")
		return nil
	}
	defer it.Close()

	// Start progress reporting
	progressDone := make(chan struct{})
	defer close(progressDone) // Always close, even on error paths
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-progressDone:
				return
			case <-ticker.C:
				scanned := it.TotalScanned()
				elapsed := time.Since(start)
				rate := float64(scanned) / elapsed.Seconds()
				b.logger.Infof("[fixUnminedSinceInconsistencies] progress: %d records scanned, %.0f records/sec, elapsed %s",
					scanned, rate, elapsed.Truncate(time.Second))
			}
		}
	}()

	markAsMinedOnLongestChain := make([]chainhash.Hash, 0, 1024)

	// The scan walks every record in the UTXO store inside one pass of the main
	// select (the full-reset case), so each batch beats. The beat sits at the top,
	// so for every batch after the first it proves the previous read returned: a
	// scan that stops answering still goes stale (issue 1447).
	for {
		b.heartbeat.BeatIfStarted()

		batch, err := it.Next(ctx)
		if err != nil {
			return errors.NewProcessingError("error during consistency scan", err)
		}
		if batch == nil {
			break
		}

		for _, rec := range batch {
			if len(rec.BlockIDs) == 0 {
				continue
			}

			// Check if any blockID is on the best chain
			for _, blockID := range rec.BlockIDs {
				if bestBlockHeaderIDsMap[blockID] {
					// Transaction is mined on best chain but has unmined_since set
					if rec.UnminedSince > 0 {
						markAsMinedOnLongestChain = append(markAsMinedOnLongestChain, rec.Hash)
					}
					break
				}
			}
		}
	}

	totalScanned := it.TotalScanned()
	elapsed := time.Since(start)

	if len(markAsMinedOnLongestChain) > 0 {
		markStart := time.Now()
		if err = b.utxoStore.MarkTransactionsOnLongestChain(ctx, markAsMinedOnLongestChain, true); err != nil {
			return errors.NewProcessingError(errMarkingTxsMined, err)
		}
		b.logger.Infof("[fixUnminedSinceInconsistencies] fixed %d inconsistent transactions in %s",
			len(markAsMinedOnLongestChain), time.Since(markStart).Truncate(time.Millisecond))
	}

	b.logger.Infof("[fixUnminedSinceInconsistencies] completed: scanned %d records in %s, found %d inconsistencies",
		totalScanned, elapsed.Truncate(time.Second), len(markAsMinedOnLongestChain))

	return nil
}

// loadUnminedTransactions loads transactions from the UTXO store into block assembly.
//
// Iterates through transactions with unmined_since set via the secondary index,
// filters out transactions already on main chain, and loads remaining transactions
// into the subtree processor for block candidate generation.
//
// Also acts as a data integrity safety net: identifies transactions with block_ids
// on main chain but unmined_since still set, and fixes them via MarkTransactionsOnLongestChain.
// For a full consistency scan of all records (not just indexed), use fixUnminedSinceInconsistencies.
//
// Called from:
//   - reset() as postProcessFn (after reorg processing)
//   - Startup initialization
//
// isReload distinguishes the two: true when called from reset's postProcess,
// false for the startup load. reset has already committed its state change
// (maps cleared, header at the target tip) by the time postProcess runs, so a
// disk tx map error surfacing during this reload cannot be rolled back - it
// is logged and counted (via AddDirectlyReportOnly/AddNodesDirectlyReportOnly)
// rather than failing the reload, matching reset's own commit-point handling.
// The startup load has no such commit to protect, so it keeps failing on a
// pending map error (AddDirectly/AddNodesDirectly): the map may be partially
// populated, and a restart reloads it.
// drainUnminedDropHashes drains the input queue with b.unminedDropHashes (set
// by markAsConflicting and by the skipped-parent scan during the load) as the drop filter,
// then flushes and checks the disk tx map for DrainQueue's own writes: they
// land after loadUnminedTransactions' own end-of-load FlushDiskTxMapForLoad
// call, so a trailing unflushed failure there needs the same check, or it
// surfaces later as a spurious "not found in currentTxMap" failure on an
// unrelated block instead. where and isReload have the same meaning as
// FlushDiskTxMapForLoad: isReload=true (reset's postProcess) reports only;
// isReload=false (startup) fails, consistent with the load rule. A no-op,
// returning nil, when there is nothing to drop.
func (b *BlockAssembler) drainUnminedDropHashes(where string, isReload bool) error {
	drop := b.unminedDropHashes
	b.unminedDropHashes = nil

	if len(drop) == 0 {
		return nil
	}

	b.subtreeProcessor.DrainQueue(drop)

	return b.subtreeProcessor.FlushDiskTxMapForLoad(where, isReload)
}

// descendsFromDropped reports whether any parent is in the load's drop set. The
// parent chain check runs parents before children, so a rejected descendant
// added here carries the drop down to its own children.
func descendsFromDropped(drop map[chainhash.Hash]struct{}, parents []chainhash.Hash) bool {
	if drop == nil {
		return false
	}

	for _, parent := range parents {
		if _, ok := drop[parent]; ok {
			return true
		}
	}

	return false
}

// unminedTxIteratorForLoad opens the unmined scan block assembly loads from.
// A store that can leave out an external record whose file is missing (the
// Aerospike store) is asked to: the file never comes back, so failing the scan
// would stop block assembly on every restart. Other callers keep the scan that
// fails.
//
// The skip is taken only when the load drops the children of a transaction it
// did not load, which is when blockassembly_onRestartValidateParentChain and
// blockassembly_onRestartRemoveInvalidParentChainTxs are both on. Otherwise a
// skipped transaction's children would reach a block template without their
// parent, so the load keeps the scan that fails. The disk-sorted load runs only
// with the parent check off, so it always keeps the failing scan. A child queued
// through AddTx during the load is dropped by the queue drain that follows it
// (drainUnminedDropHashes), with one gap: on a reset, with
// double_spend_window_millis above 0 (it is 0 by default), a child queued inside
// the window is left for the normal dequeue and placed without the filter.
func (b *BlockAssembler) unminedTxIteratorForLoad() (utxo.UnminedTxIterator, error) {
	dropsOrphanedChildren := b.settings.BlockAssembly.OnRestartValidateParentChain &&
		b.settings.BlockAssembly.OnRestartRemoveInvalidParentChainTxs

	if skipper, ok := utxo.As[utxo.MissingExternalSkipper](b.utxoStore); ok && dropsOrphanedChildren {
		return skipper.GetUnminedTxIteratorSkippingMissingExternal()
	}

	return b.utxoStore.GetUnminedTxIterator()
}

// unminedReloadIterator opens what the reload reads: at utxostore_laneMigration rows and lanes the
// lane window against the running cap rc, for the target's chain ids (lane_window_load.go); otherwise
// the unmined scan (unminedTxIteratorForLoad).
func (b *BlockAssembler) unminedReloadIterator(ctx context.Context, rc *reloadCap, ids map[uint32]bool) (utxo.UnminedTxIterator, error) {
	if !b.settings.UtxoStore.LaneMigration.ReadsRows() {
		return b.unminedTxIteratorForLoad()
	}

	// As in unminedTxIteratorForLoad, a record whose parents cannot be read is left out only when
	// the load drops the children of what it did not load.
	dropsOrphanedChildren := b.settings.BlockAssembly.OnRestartValidateParentChain &&
		b.settings.BlockAssembly.OnRestartRemoveInvalidParentChainTxs

	return b.openLaneWindowLoad(ctx, rc, ids, dropsOrphanedChildren)
}

// minedOnReloadTarget reports whether the reload leaves tx out as already mined on its target's
// chain: at rows by the lane rows, which the window read marks as Mined, otherwise when one of its
// block IDs is on that chain (ids).
func minedOnReloadTarget(tx *utxo.UnminedTransaction, ids map[uint32]bool, byRows bool) bool {
	if byRows {
		return tx.Mined
	}

	for _, blockID := range tx.BlockIDs {
		if ids[blockID] {
			return true
		}
	}

	return false
}

func (b *BlockAssembler) loadUnminedTransactions(ctx context.Context, isReload bool, validateInputs ...bool) (err error) {
	shouldValidateInputs := len(validateInputs) > 0 && validateInputs[0]

	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "loadUnminedTransactions",
		tracing.WithParentStat(b.stats),
		tracing.WithLogMessage(b.logger, "[loadUnminedTransactions] called with validateInputs=%t", shouldValidateInputs),
	)
	defer deferFn()

	// The reload filters under these rules; record them once it has succeeded.
	loadTxEra := b.currentTxEra()

	defer func() {
		if err == nil {
			b.templateTxEra.Store(&loadTxEra)
		}
	}()

	// Set flag to indicate unmined transactions are being loaded
	b.unminedTransactionsLoading.Store(true)
	b.subtreeProcessor.SetUnminedLoading(true)
	defer func() {
		b.subtreeProcessor.SetUnminedLoading(false)

		// Clear flag when loading is complete
		b.unminedTransactionsLoading.Store(false)
		b.logger.Infof("[loadUnminedTransactions] unmined transaction loading completed")
	}()

	// Reset the accumulator: any cascade fired during this load goes here so
	// the caller can drain the input queue with this set as a drop filter.
	b.unminedDropHashes = make(map[chainhash.Hash]struct{})

	if b.utxoStore == nil {
		return errors.NewServiceError("[BlockAssembler] no utxostore")
	}

	// Use disk-based sorting for large datasets when:
	// 1. UnminedTxDiskSortEnabled is true
	// 2. OnRestartValidateParentChain is false (parent validation requires in-memory for small datasets)
	if b.settings.BlockAssembly.UnminedTxDiskSortEnabled && !b.settings.BlockAssembly.OnRestartValidateParentChain {
		b.logger.Infof("[loadUnminedTransactions] using disk-based sorting to reduce RAM usage")
		return b.loadUnminedTransactionsWithDiskSort(ctx, isReload)
	}

	// At rows the reload reads the lane window, not the unmined_since index.
	byRows := b.settings.UtxoStore.LaneMigration.ReadsRows()

	// Wait for the unmined_since index to be ready before attempting to get the iterator
	if indexWaiter, ok := utxo.As[interface {
		WaitForIndexReady(ctx context.Context, indexName string) error
	}](b.utxoStore); ok && !byRows {
		indexName := "unminedSinceIndex"
		prometheusBlockAssemblerUtxoIndexReady.WithLabelValues(indexName).Set(0)

		start := time.Now()
		err := indexWaiter.WaitForIndexReady(ctx, indexName)

		duration := time.Since(start).Seconds()
		if err != nil {
			b.logger.Warnf("[BlockAssembler] failed to wait for unmined_since index: %v", err)
			prometheusBlockAssemblerUtxoIndexReady.WithLabelValues(indexName).Set(2)
			prometheusBlockAssemblerUtxoIndexWaitDuration.WithLabelValues(indexName, "error").Observe(duration)
			// Continue anyway as this may be a non-Aerospike store
		} else {
			prometheusBlockAssemblerUtxoIndexReady.WithLabelValues(indexName).Set(1)
			prometheusBlockAssemblerUtxoIndexWaitDuration.WithLabelValues(indexName, "success").Observe(duration)
		}
	}

	// Load all block header IDs from the current block back to genesis so we can
	// correctly identify already-mined transactions and validate parent chains.
	// The recursive CTE result is cached (10 min TTL), so the cost is one-time
	// per restart. We use CurrentBlock's height (not GetBestBlockHeader) because
	// during reset, CurrentBlock may still point to a pre-reorg tip that differs
	// from the blockchain service's best block.
	bestBlockHeader, bestBlockHeight := b.CurrentBlock()
	scanHeaders := uint64(bestBlockHeight) + 1 // +1 to include genesis
	b.logger.Infof("[loadUnminedTransactions] scanning all %d headers for best chain coverage", scanHeaders)

	bestBlockHeaderIDs, err := b.blockchainClient.GetBlockHeaderIDs(ctx, bestBlockHeader.Hash(), scanHeaders)
	if err != nil {
		return errors.NewProcessingError(errGettingBestBlockHeaders, err)
	}

	bestBlockHeaderIDsMap := make(map[uint32]bool, len(bestBlockHeaderIDs))
	for _, id := range bestBlockHeaderIDs {
		bestBlockHeaderIDsMap[id] = true
	}

	// At utxostore_laneMigration shadow, what this reload reads and keeps is gathered for the lanes
	// restart dry run, which starts once the reload has succeeded; nil at off.
	laneToday := b.newLaneRestartToday(bestBlockHeaderIDsMap, time.Now())

	// The running cap: a record over it, or spending one, is neither loaded nor unlocked
	// (running_cap.go). Read before the scan, since at rows the window the reload reads starts from
	// it. It is read for the tip read above, so the window and the chain it is judged on agree.
	reloadCap, err := b.newReloadCap(ctx, bestBlockHeader, bestBlockHeight)
	if err != nil {
		return err
	}

	b.logger.Infof("[loadUnminedTransactions] requesting unmined tx iterator from UTXO store")
	start := time.Now()
	it, err := b.unminedReloadIterator(ctx, reloadCap, bestBlockHeaderIDsMap)
	duration := time.Since(start).Seconds()
	if err != nil {
		prometheusBlockAssemblerGetUnminedTxIteratorTime.WithLabelValues("false", "error").Observe(duration)
		return errors.NewProcessingError(errGettingUnminedTxIterator, err)
	}
	prometheusBlockAssemblerGetUnminedTxIteratorTime.WithLabelValues("false", "success").Observe(duration)
	b.logger.Infof("[loadUnminedTransactions] successfully created unmined tx iterator, starting to process transactions")

	// What the parent check judges a parent's mined state by: the lane rows at lanes.
	var parentRows *lane.ChainView

	window, byWindow := it.(*laneWindowLoad)
	if byWindow {
		parentRows = window.parentRows()
	}

	iteratorClosed := false
	defer func() {
		if !iteratorClosed {
			if closeErr := it.Close(); closeErr != nil {
				b.logger.Warnf("[loadUnminedTransactions] error closing unmined iterator: %v", closeErr)
			}
		}
	}()

	unminedTransactions := make([]*utxo.UnminedTransaction, 0, 16*1024*1024) // preallocate a large slice to avoid reallocations
	lockedTransactions := make([]chainhash.Hash, 0, 1024)

	// keep track of transactions that we need to mark as mined on the longest chain
	// this is for transactions that are included in a block that is in the best chain
	// but the transaction itself is still marked as unmined, this can happen if block assembly got dirty
	markAsMinedOnLongestChain := make([]chainhash.Hash, 0, 1024)

	iteratorStart := time.Now()
	totalProcessed := atomic.Int64{}
	skippedCount := atomic.Int64{}
	alreadyMinedCount := atomic.Int64{}
	lockedCount := atomic.Int64{}
	invalidInputCount := atomic.Int64{}

	// The input checks the store could not answer. See undecidedLoad.
	b.undecidedMu.Lock()
	undecided := newUndecidedLoad(b.undecidedSince, b.undecidedExcludeAfterOrDefault(), time.Now())
	b.undecidedMu.Unlock()

	// Worker pool configuration — workers only filter and append to slices,
	// they are not the bottleneck (Aerospike partition queries are). Keep low.
	numWorkers := 4
	workChan := make(chan []*utxo.UnminedTransaction, numWorkers*2)
	var wg sync.WaitGroup

	// Per-worker local buffers to eliminate lock contention
	type workerResult struct {
		unminedTxs              []*utxo.UnminedTransaction
		lockedTxs               []chainhash.Hash
		markAsMinedOnLongestTxs []chainhash.Hash
		skippedHashes           []chainhash.Hash
	}
	workerResults := make([]workerResult, numWorkers)

	// Pre-allocate per-worker buffers
	for i := range workerResults {
		workerResults[i].unminedTxs = make([]*utxo.UnminedTransaction, 0, 1024*128)
		workerResults[i].lockedTxs = make([]chainhash.Hash, 0, 128)
		workerResults[i].markAsMinedOnLongestTxs = make([]chainhash.Hash, 0, 128)
	}

	// Start worker goroutines
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			localResult := &workerResults[workerID]

			for batch := range workChan {
				for _, unminedTransaction := range batch {
					// A Skip record with no Node (an unmined coinbase) carries
					// nothing else to check.
					if unminedTransaction.Skip && unminedTransaction.Node == nil {
						skippedCount.Add(1)
						continue
					}

					// A hashed Skip record (an external record whose file is
					// missing) carries its block IDs, so it goes through the
					// already-mined check first: one mined on the best chain is
					// repaired, not dropped with its children.
					if minedOnReloadTarget(unminedTransaction, bestBlockHeaderIDsMap, byRows) {
						alreadyMinedCount.Add(1)

						if unminedTransaction.UnminedSince > 0 {
							localResult.markAsMinedOnLongestTxs = append(localResult.markAsMinedOnLongestTxs, unminedTransaction.Hash)
						}

						continue
					}

					if unminedTransaction.Skip {
						skippedCount.Add(1)
						localResult.skippedHashes = append(localResult.skippedHashes, unminedTransaction.Hash)

						continue
					}

					localResult.unminedTxs = append(localResult.unminedTxs, unminedTransaction)

					if unminedTransaction.Locked {
						// if the transaction is locked, we need to add it to the locked transactions list, so we can unlock them
						localResult.lockedTxs = append(localResult.lockedTxs, unminedTransaction.Hash)
						lockedCount.Add(1)
					}
				}
			}
		}(i)
	}

	b.logger.Infof("[loadUnminedTransactions] feeding unmined transactions to %d workers", numWorkers)

	// Feed batches from the iterator to workers. This runs inside reset's
	// post-process step as well as at startup, and scales with the unmined set,
	// so each batch beats (issue 1447). BeatIfStarted keeps the startup call
	// from arming the probe.
	lastLogTime := time.Now()
	for {
		b.heartbeat.BeatIfStarted()

		batch, err := it.Next(ctx)
		if err != nil {
			close(workChan)
			wg.Wait()

			return errors.NewProcessingError("error getting unmined transaction", err)
		}

		if batch == nil || len(batch) == 0 {
			break
		}

		totalProcessed.Add(int64(len(batch)))

		if time.Since(lastLogTime) >= 10*time.Second {
			elapsed := time.Since(iteratorStart)
			count := totalProcessed.Load()
			rate := float64(count) / elapsed.Seconds()
			b.logger.Infof("[loadUnminedTransactions] progress: %d txs processed, %.0f txs/sec, elapsed %s",
				count, rate, elapsed.Truncate(time.Second))
			lastLogTime = time.Now()
		}

		workChan <- batch
	}

	// Close channel and wait for all workers to finish
	close(workChan)
	wg.Wait()

	b.logger.Infof("[loadUnminedTransactions] completed processing unmined transactions from iterator, merging results")

	// Merge per-worker results into final slices
	for idx := range workerResults {
		for _, hash := range workerResults[idx].skippedHashes {
			b.unminedDropHashes[hash] = struct{}{}
		}
		unminedTransactions = append(unminedTransactions, workerResults[idx].unminedTxs...)
		workerResults[idx].unminedTxs = nil // Clear slice to release memory

		lockedTransactions = append(lockedTransactions, workerResults[idx].lockedTxs...)
		workerResults[idx].lockedTxs = nil // Clear slice to release memory

		markAsMinedOnLongestChain = append(markAsMinedOnLongestChain, workerResults[idx].markAsMinedOnLongestTxs...)
		workerResults[idx].markAsMinedOnLongestTxs = nil // Clear slice to release memory
	}

	workerResults = nil // release memory

	laneToday.noteRead(uint64(totalProcessed.Load())) //nolint:gosec // a count

	// Validation can mark conflicts and their descendants. Drain and close the
	// iterator before those writes: SQLite's open read cursor otherwise blocks
	// the write transaction, while a worker waits for it and prevents the drain.
	if err = it.Close(); err != nil {
		return errors.NewProcessingError("error closing unmined iterator before validation", err)
	}

	iteratorClosed = true

	// Before input validation, which would leave a record it cannot check out unlocked, the cap skips
	// the roots, the records over it by their own lane position or a parent position they carry, and
	// locks them, so their descendants are judged only from the roots that locked; filter, after the
	// sort, finds the descendants by hash.
	unminedTransactions = reloadCap.filterRoots(unminedTransactions)

	if err = b.lockReloadRoots(ctx, reloadCap); err != nil {
		return err
	}

	if shouldValidateInputs {
		unminedTransactions, lockedTransactions, err = b.validateLoadedUnminedTxs(ctx, unminedTransactions, lockedTransactions,
			bestBlockHeaderIDsMap, undecided, numWorkers, &invalidInputCount)
		if err != nil {
			return err
		}
	}

	iteratorDuration := time.Since(iteratorStart).Seconds()
	prometheusBlockAssemblerIteratorProcessingTime.WithLabelValues("false").Observe(iteratorDuration)
	prometheusBlockAssemblerIteratorTransactionsTotal.WithLabelValues("false").Add(float64(totalProcessed.Load()))
	prometheusBlockAssemblerIteratorTransactionsStats.WithLabelValues("false", "skipped").Add(float64(skippedCount.Load()))
	prometheusBlockAssemblerIteratorTransactionsStats.WithLabelValues("false", "already_mined").Add(float64(alreadyMinedCount.Load()))
	prometheusBlockAssemblerIteratorTransactionsStats.WithLabelValues("false", "locked").Add(float64(lockedCount.Load()))
	prometheusBlockAssemblerIteratorTransactionsStats.WithLabelValues("false", "added").Add(float64(len(unminedTransactions)))

	// Always fix data inconsistencies: transactions with block_ids on main chain but unmined_since set
	// This ensures data integrity on every load, catching issues from previous bugs, crashes, or edge cases
	// The performance impact is minimal since the list is usually empty when data is correct
	if len(markAsMinedOnLongestChain) > 0 {
		markStart := time.Now()
		if err = b.utxoStore.MarkTransactionsOnLongestChain(ctx, markAsMinedOnLongestChain, true); err != nil {
			return errors.NewProcessingError(errMarkingTxsMined, err)
		}
		prometheusBlockAssemblerMarkTransactionsTime.Observe(time.Since(markStart).Seconds())
		prometheusBlockAssemblerMarkTransactionsCount.Add(float64(len(markAsMinedOnLongestChain)))

		b.logger.Infof("[BlockAssembler] fixed %d transactions with inconsistent unmined_since (had block_ids on main but unmined_since set)", len(markAsMinedOnLongestChain))
	}

	// order the transactions by createdAt
	sortStart := time.Now()

	b.logger.Infof("[loadUnminedTransactions] sorting %d unmined transactions by createdAt", len(unminedTransactions))

	if !stableSortUnminedByCreatedAt(unminedTransactions) {
		b.logger.Warnf("[loadUnminedTransactions] CreatedAt range of %d unmined transactions too wide for the radix sort, used the comparison sort", len(unminedTransactions))
	}

	txCount := len(unminedTransactions)

	var countBucket string

	switch {
	case txCount < 1000:
		countBucket = "<1k"
	case txCount < 10000:
		countBucket = "1k-10k"
	case txCount < 100000:
		countBucket = "10k-100k"
	case txCount < 1000000:
		countBucket = "100k-1M"
	default:
		countBucket = ">1M"
	}

	prometheusBlockAssemblerSortTransactionsTime.WithLabelValues(countBucket).Observe(time.Since(sortStart).Seconds())

	// The running cap, in load order, so a parent is judged before its children; filterRoots and
	// lockReloadRoots skipped and locked the roots before input validation.
	unminedTransactions = reloadCap.filter(unminedTransactions)
	lockedTransactions = reloadCap.unlockable(lockedTransactions)

	if err = b.finishReloadCap(ctx, reloadCap); err != nil {
		return err
	}

	// Apply parent chain validation if enabled
	if b.settings.BlockAssembly.OnRestartValidateParentChain {
		var err error

		validateStart := time.Now()
		beforeCount := len(unminedTransactions)

		unminedTransactions, err = b.validateParentChainOn(ctx, unminedTransactions, bestBlockHeaderIDsMap, parentRows, byWindow)
		if err != nil {
			// Cancelled, or a parent the lane rows cannot judge
			return err
		}

		prometheusBlockAssemblerValidateParentChainTime.Observe(time.Since(validateStart).Seconds())

		filteredCount := beforeCount - len(unminedTransactions)
		if filteredCount > 0 {
			prometheusBlockAssemblerValidateParentChainFiltered.Add(float64(filteredCount))
		}
	}

	if invalidInputCount.Load() > 0 {
		b.logger.Warnf("[BlockAssembler] input validation: marked %d transactions as conflicting (inputs spent by different tx)", invalidInputCount.Load())
	}

	b.logger.Infof("[BlockAssembler] loaded %d unmined transactions into block assembly (total processed: %d, skipped: %d, already mined: %d, locked: %d, invalid inputs: %d)",
		len(unminedTransactions), totalProcessed.Load(), skippedCount.Load(), alreadyMinedCount.Load(), lockedCount.Load(), invalidInputCount.Load())

	b.logger.Infof("[loadUnminedTransactions] adding unmined transactions to subtree processor")

	batchStart := time.Now()
	addStart := time.Now()
	addTxs := float64(0)

	if unminedTransactions, err = b.filterReloadByTxEra(ctx, unminedTransactions, map[uint32]uint32{}, parentRows); err != nil {
		return err
	}

	for _, unminedTransaction := range unminedTransactions {
		if err = b.refuseUnpositionedReload(unminedTransaction); err != nil {
			return err
		}
	}

	laneToday.expect(len(unminedTransactions))
	laneToday.keep(unminedTransactions)

	// Use batch insertion if UnminedLoadingBatchSize is set (> 0)
	batchSize := b.settings.BlockAssembly.UnminedLoadingBatchSize // default 10 million
	if batchSize > 0 {
		// Batch mode: use AddNodesDirectly for parallel currentTxMap insertion
		// Process directly from original slice to avoid doubling memory usage
		totalTxs := len(unminedTransactions)
		for start := 0; start < totalTxs; start += batchSize {
			end := start + batchSize
			if end > totalTxs {
				end = totalTxs
			}

			b.heartbeat.BeatIfStarted()

			// Pass slice segment directly - no copy needed
			batch := unminedTransactions[start:end]
			if isReload {
				err = b.subtreeProcessor.AddNodesDirectlyReportOnly(batch, true)
			} else {
				err = b.subtreeProcessor.AddNodesDirectly(batch, true)
			}
			if err != nil {
				return errors.NewProcessingError("error adding unmined transactions batch to subtree processor", err)
			}

			batchCount := len(batch)
			addTxs += float64(batchCount)

			// Log progress of batch addition
			prometheusBlockAssemblerAddDirectlyBatchTime.Observe(time.Since(addStart).Seconds())
			prometheusBlockAssemblerAddDirectlyTotal.Add(float64(batchCount))
			addStart = time.Now()

			// Nil out processed elements to allow GC of UnminedTransaction objects
			for j := start; j < end; j++ {
				unminedTransactions[j] = nil
			}
		}
	} else {
		// Sequential mode: use AddDirectly for each transaction
		for idx, unminedTransaction := range unminedTransactions {
			switch {
			case unminedTransaction.LanePosition != 0:
				// at utxostore_laneMigration shadow the tx's lane position goes into the pool with it
				err = b.subtreeProcessor.AddDirectlyAt(unminedTransaction.Node, unminedTransaction.TxInpoints, unminedTransaction.LanePosition, true, isReload)
			case isReload:
				err = b.subtreeProcessor.AddDirectlyReportOnly(unminedTransaction.Node, unminedTransaction.TxInpoints, true)
			default:
				err = b.subtreeProcessor.AddDirectly(unminedTransaction.Node, unminedTransaction.TxInpoints, true)
			}
			if err != nil {
				return errors.NewProcessingError("error adding unmined transaction to subtree processor", err)
			}

			// add every 10_000 transactions log the time taken
			if (idx+1)%10_000 == 0 {
				b.heartbeat.BeatIfStarted()

				prometheusBlockAssemblerAddDirectlyTime.Observe(time.Since(addStart).Seconds())
				prometheusBlockAssemblerAddDirectlyTotal.Add(addTxs)
				addStart = time.Now()
				addTxs = 0
			}

			unminedTransactions[idx] = nil // release memory

			addTxs++
		}
	}

	unminedTransactions = nil // release memory

	prometheusBlockAssemblerAddDirectlyBatchTime.Observe(time.Since(batchStart).Seconds())

	// The tail of the load leaves writes below the disk tx map's flush
	// threshold unflushed; AddNodesDirectly/AddDirectly's own per-call check
	// cannot see a flush failure for those. Flush once here, after the whole
	// load, and check.
	if err = b.subtreeProcessor.FlushDiskTxMapForLoad("loadUnminedTransactions", isReload); err != nil {
		return errors.NewProcessingError("error flushing disk tx map after loading unmined transactions", err)
	}

	// unlock any locked transactions
	if len(lockedTransactions) > 0 {
		if err = b.unlockLoaded(ctx, lockedTransactions); err != nil {
			return errors.NewProcessingError("[BlockAssembler] failed to unlock %d unmined transactions so block assembly cannot start on this attempt; the store error below names the transaction and the record that rejected the unlock: %v", len(lockedTransactions), err)
		} else {
			b.logger.Infof("[BlockAssembler] unlocked %d previously locked unmined transactions", len(lockedTransactions))
		}
	}

	b.startLaneRestartDryRun(ctx, laneToday)

	return nil
}

// validateLoadedUnminedTxs checks the inputs of every loaded transaction, with workers
// bounded and concurrent store reads, once the unmined iterator is closed. It returns the
// transactions and locked hashes that stay in the candidate.
//
// The checks only read. A transaction found conflicting is collected, and the marks are written
// after every check has finished (applyDeferredConflictMarks), so its cascade also drops any
// child that was checked first. An input check the store could not answer fails the load, as an
// iterator error does, unless it has stayed undecided long enough to be left out (undecidedLoad).
func (b *BlockAssembler) validateLoadedUnminedTxs(ctx context.Context, txs []*utxo.UnminedTransaction, locked []chainhash.Hash,
	bestBlockHeaderIDsMap map[uint32]bool, undecided *undecidedLoad, numWorkers int, invalidInputCount *atomic.Int64) ([]*utxo.UnminedTransaction, []chainhash.Hash, error) {
	type validationResult struct{ keep, conflicting bool }

	results := make([]validationResult, len(txs))
	work := make(chan int, numWorkers)

	var (
		wg             sync.WaitGroup
		validatedCount atomic.Int64
	)

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for idx := range work {
				b.heartbeat.BeatIfStarted()

				if n := validatedCount.Add(1); n%1000 == 0 {
					b.logger.Infof("[loadUnminedTransactions] validated %d/%d unmined transactions, %d invalid", n, len(txs), invalidInputCount.Load())
				}

				// The load is already failing, so nothing it would decide here is used. Not
				// checking keeps a store outage from costing a timeout per transaction.
				if undecided.failing.Load() {
					continue
				}

				hash := txs[idx].Hash

				valid, conflicting, validateErr := b.checkUnminedTxInputsRetrying(ctx, hash, bestBlockHeaderIDsMap, &undecided.failing)
				results[idx].conflicting = conflicting

				if validateErr != nil {
					if isPermanentInputCheck(validateErr) {
						// It cannot be decided, now or by retrying, so it is left out, and the
						// load goes on.
						undecided.answered.Add(1)

						b.logger.Errorf("[loadUnminedTransactions][%s] could not validate inputs (permanent), leaving the transaction out of the candidate: %v",
							hash.String(), validateErr)
						prometheusBlockAssemblerUnminedUndecidedExcluded.Inc()
						invalidInputCount.Add(1)

						continue
					}

					// Undecided, not decided: the store did not answer, even on a retry. It
					// stays out of this load either way. Whether the load fails for it or goes
					// on without it is undecidedLoad's call, made from how long it has been
					// undecided.
					if !undecided.undecided(hash, validateErr) {
						b.logger.Errorf("[loadUnminedTransactions][%s] could not validate inputs, failing the load: %v", hash.String(), validateErr)
					}

					continue
				}

				undecided.decided(hash)

				if !valid {
					invalidInputCount.Add(1)
					continue
				}

				results[idx].keep = true
			}
		}()
	}

	for idx := range txs {
		work <- idx
	}

	close(work)
	wg.Wait()

	// The collected conflicting marks are dropped with a failed load, for the same cause.
	undecidedErr := undecided.finish()

	b.undecidedMu.Lock()
	b.undecidedSince = undecided.next()
	b.undecidedMu.Unlock()

	if undecidedErr != nil {
		return nil, nil, undecidedErr
	}

	for _, p := range undecided.persistent {
		b.logger.Errorf("[loadUnminedTransactions][%s] could not validate inputs, undecided since %s, leaving the transaction out of the candidate: %v",
			p.hash.String(), p.since.Format(time.RFC3339), p.err)
		prometheusBlockAssemblerUnminedUndecidedExcluded.Inc()
		invalidInputCount.Add(1)
	}

	conflictingTxs := make([]chainhash.Hash, 0)

	for idx := range txs {
		if results[idx].conflicting {
			conflictingTxs = append(conflictingTxs, txs[idx].Hash)
		}
	}

	markedConflicting := b.applyDeferredConflictMarks(ctx, conflictingTxs, numWorkers)

	// Leave out every transaction that failed its check, and anything the marks above made
	// conflicting, including a child checked before its parent was marked.
	dropped := make(map[chainhash.Hash]struct{})
	kept := txs[:0]

	for idx, tx := range txs {
		_, marked := markedConflicting[tx.Hash]
		if results[idx].keep && !marked {
			kept = append(kept, tx)
			continue
		}

		dropped[tx.Hash] = struct{}{}
	}

	clear(txs[len(kept):])

	locked = slices.DeleteFunc(locked, func(h chainhash.Hash) bool {
		_, isDropped := dropped[h]
		return isDropped
	})

	return kept, locked, nil
}

// validateUnminedTxInputs checks that each input of an unmined transaction is still validly
// spent by THIS transaction. Catches two cases:
//  1. Input is spent by a DIFFERENT tx (spending data doesn't match)
//  2. Input is spent by THIS tx, but a counter-conflicting tx is confirmed on the current chain
//     (e.g. ProcessConflicting incorrectly made this tx the winner over a confirmed tx)
//
// Returns true if the transaction is valid for inclusion in block assembly, and
// an error when it could not be decided at all -- which is NOT the same answer.
// "Invalid" drops a transaction from the mining candidate on purpose; "could not
// decide" must not be reported as that, and used to be: the read asked for
// fields.Inputs and bailed on a nil txMeta.Tx, so on the SQL store, which sets
// data.Tx only for fields.Tx (sql.go:1757), EVERY transaction was silently
// dropped, and on the utxoset store every record whose body had aged out was
// too. The parents and their vouts are read from the stored inpoints now, which
// is where an unmined record keeps them.
//
// Every store read here follows the same rule: a not-found is a decision about
// the transaction (a parent that is gone cannot be validly spent, a counter with
// no record is on no block), and any other store failure is returned. The two
// counter-conflict reads matter most, because they used to `continue` on error:
// that is the check which drops a transaction whose counter-conflict is confirmed
// on chain, so skipping it on a transient failure failed OPEN and let exactly that
// transaction into the candidate.
func (b *BlockAssembler) validateUnminedTxInputs(ctx context.Context, txHash chainhash.Hash, bestBlockIDsMap map[uint32]bool, dryRun bool) (bool, error) {
	// The dry run (CheckInputValidation) runs beside the main loop, so its lane lookup waits do not
	// beat the heartbeat that reports the main loop's progress.
	valid, conflicting, err := b.checkUnminedTxInputs(ctx, txHash, bestBlockIDsMap, !dryRun)
	if conflicting && !dryRun {
		b.markAsConflicting(ctx, txHash)
	}

	return valid, err
}

// permanentInputCheck marks an input check that can never be answered for this record, such as
// a record with neither stored inpoints nor a body. A reload leaves such a transaction out of
// the candidate instead of failing, because no retry can decide it. Every other error from the
// check is a store that did not answer this time.
type permanentInputCheck struct{ err error }

func (p permanentInputCheck) Error() string { return p.err.Error() }

func (p permanentInputCheck) Unwrap() error { return p.err }

func isPermanentInputCheck(err error) bool {
	_, ok := err.(permanentInputCheck) //nolint:errorlint // returned unwrapped by checkUnminedTxInputs

	return ok
}

// checkUnminedTxInputs is validateUnminedTxInputs without the write: it reports
// whether the transaction must be marked conflicting instead of marking it, and
// only ever reads the store. loadUnminedTransactions calls it from its workers
// while the unmined iterator is still open, and applies the marks itself once
// the iterator is closed. On the SQL store over SQLite that ordering is
// load-bearing: the iterator holds a read cursor on the transactions table, a
// SetConflicting UPDATE on that table waits for the cursor, and the iterator's
// own next read then waits behind the pending write, so marking from a worker
// wedged the reload for good. beat says whether a wait for a spilled lane row
// beats the heartbeat: the reload's waits do, the dry run's do not.
//
// It returns (valid, conflicting, err); conflicting is true only together with
// valid == false and a nil error.
func (b *BlockAssembler) checkUnminedTxInputs(ctx context.Context, txHash chainhash.Hash, bestBlockIDsMap map[uint32]bool, beat bool) (bool, bool, error) {
	// TxInpoints, not the body: the parent hashes and their vouts are on the
	// identity record, so this neither loads heavy output data nor depends on a
	// body the store may no longer hold. spentOutpointsFromStore fetches the body
	// only for a record that carries no inpoints.
	txMeta, err := b.utxoStore.Get(ctx, &txHash, fields.TxInpoints, fields.Conflicting)
	if err != nil {
		if errors.Is(err, errors.ErrTxNotFound) || errors.Is(err, errors.ErrNotFound) {
			// No record at all: there is nothing to mine, and that is a decision,
			// not a failure to make one.
			return false, false, nil
		}

		return false, false, recordUnread{errors.NewProcessingError("[validateUnminedTxInputs][%s] failed to load tx", txHash.String(), err)}
	}

	if txMeta == nil {
		return false, false, permanentInputCheck{errors.NewProcessingError("[validateUnminedTxInputs][%s] store returned no record and no error", txHash.String())}
	}

	if txMeta.Conflicting {
		return false, false, nil
	}

	inpoints, err := b.spentOutpointsFromStore(ctx, &txHash, txMeta, "validateUnminedTxInputs")
	if err != nil {
		if errors.Is(err, errors.ErrTxNotFound) {
			// The record went away between the two reads: nothing to mine, and
			// that is a decision rather than a failure to make one.
			return false, false, nil
		}

		// A record with neither stored inpoints nor a body is marked permanent where
		// spentOutpoints finds it. Anything else here is the body read failing, which is
		// the store not answering this time, and a retry can decide it.
		return false, false, err
	}

	// Read each parent once for all the outputs this transaction spends from it, keeping the
	// order the parents first appear in.
	type parentVouts struct {
		hash  chainhash.Hash
		vouts []uint32
	}

	parents := make([]parentVouts, 0, len(inpoints))
	parentIdx := make(map[chainhash.Hash]int, len(inpoints))

	for _, inpoint := range inpoints {
		idx, seen := parentIdx[inpoint.Hash]
		if !seen {
			idx = len(parents)
			parentIdx[inpoint.Hash] = idx
			parents = append(parents, parentVouts{hash: inpoint.Hash})
		}

		parents[idx].vouts = append(parents[idx].vouts, inpoint.Index)
	}

	for i := range parents {
		parentHash := &parents[i].hash

		parentMeta, err := b.utxoStore.Get(ctx, parentHash, fields.Utxos)
		if err != nil {
			if errors.Is(err, errors.ErrTxNotFound) || errors.Is(err, errors.ErrNotFound) {
				// The parent is gone. That is the one classified outcome here: an
				// input whose parent no longer exists cannot be validly spent, so
				// this is a decision about the transaction. Logged so a pruned
				// parent of a live unmined transaction (issue 1768) is diagnosable.
				b.logger.Warnf("[validateUnminedTxInputs][%s] input %s:%d parent could not be loaded (%v) — counting as invalid",
					txHash.String(), parentHash.String(), parents[i].vouts[0], err)

				return false, false, nil
			}

			// Anything else is the store failing to answer. Reporting that as
			// "invalid" is the same conflation the inpoint resolution above stopped
			// making, one loop iteration later.
			return false, false, errors.NewProcessingError("[validateUnminedTxInputs][%s] failed to load parent %s", txHash.String(), parentHash.String(), err)
		}

		if parentMeta == nil {
			return false, false, errors.NewProcessingError("[validateUnminedTxInputs][%s] store returned no record and no error for parent %s", txHash.String(), parentHash.String())
		}

		// The vout of the first output this tx spends, or -1 when it spends none of them.
		spentVout := -1

		for _, outputIndex := range parents[i].vouts {
			vout := int(outputIndex)
			if parentMeta.SpendingDatas == nil || vout >= len(parentMeta.SpendingDatas) {
				continue
			}

			spendingData := parentMeta.SpendingDatas[vout]
			if spendingData == nil || spendingData.TxID == nil {
				continue
			}

			if !spendingData.TxID.IsEqual(&txHash) {
				// Case 1: input spent by a different tx
				b.logger.Warnf("[validateUnminedTxInputs][%s] input %s:%d is spent by different tx %s — marking conflicting",
					txHash.String(), parentHash.String(), vout, spendingData.TxID.String())

				return false, true, nil
			}

			if spentVout < 0 {
				spentVout = vout
			}
		}

		if spentVout < 0 {
			continue
		}

		// Case 2: spending data matches, but check if the counter-conflicting tx
		// (the one this tx replaced via ProcessConflicting) is on the current chain.
		// The answer is the same for every output of the parent, so it is checked once.
		counterConfirmed, err := b.counterConflictConfirmed(ctx, txHash, parentHash, spentVout, bestBlockIDsMap, beat)
		if err != nil {
			return false, false, err
		}

		if counterConfirmed {
			return false, true, nil
		}
	}

	return true, false, nil
}

// counterConflictConfirmed reports whether a transaction that contests the
// same parent as txHash (the one txHash replaced via ProcessConflicting) is
// confirmed on the current chain. This catches the scenario where
// ProcessConflicting incorrectly flipped a confirmed transaction to "loser"
// status. It only reads the store, and a store failure is returned rather than
// read as "not confirmed".
func (b *BlockAssembler) counterConflictConfirmed(ctx context.Context, txHash chainhash.Hash, parentHash *chainhash.Hash, vout int, bestBlockIDsMap map[uint32]bool, beat bool) (bool, error) {
	counterTxMeta, err := b.utxoStore.Get(ctx, parentHash, fields.ConflictingChildren)
	if err != nil {
		if errors.Is(err, errors.ErrTxNotFound) || errors.Is(err, errors.ErrNotFound) {
			// No parent record, so no contest recorded against it.
			return false, nil
		}

		// Skipping on a store failure fails OPEN: this check is what drops a
		// transaction whose counter-conflict is confirmed on chain, so a
		// transient error would let exactly that transaction into the
		// candidate. Fail closed by reporting it instead.
		return false, errors.NewProcessingError("[validateUnminedTxInputs][%s] failed to load the contest on parent %s", txHash.String(), parentHash.String(), err)
	}

	if counterTxMeta == nil {
		return false, nil
	}

	// At utxostore_laneMigration lanes no mined write fills block IDs, so the counter is confirmed
	// when a row of the chain in bestBlockIDsMap takes its lane position. An index that cannot
	// answer fails closed, as a failed read does.
	atLanes := b.settings != nil && b.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes

	minedField := fields.BlockIDs
	if atLanes {
		minedField = fields.LanePosition
	}

	// The view is taken at the first rival there is to judge, so a parent with none needs no index.
	var rows *lane.ChainView

	for _, counterChild := range counterTxMeta.ConflictingChildren {
		if counterChild.IsEqual(&txHash) {
			continue
		}

		counterMeta, err := b.utxoStore.Get(ctx, &counterChild, minedField)
		if err != nil {
			if errors.Is(err, errors.ErrTxNotFound) || errors.Is(err, errors.ErrNotFound) {
				// The counter's own record is gone, so it is on no block.
				continue
			}

			// Same fail-open hazard as the read above: this is the lookup that
			// decides whether the counter is confirmed on the current chain.
			return false, errors.NewProcessingError("[validateUnminedTxInputs][%s] failed to load counter-conflicting tx %s", txHash.String(), counterChild.String(), err)
		}

		if counterMeta == nil {
			continue
		}

		if atLanes {
			if rows == nil {
				if rows, err = b.laneViewOfBestChain(txHash, parentHash, bestBlockIDsMap); err != nil {
					return false, err
				}
			}

			var answer lane.Answer
			if beat {
				answer = b.laneLookupWait(ctx, rows, counterMeta.LanePosition)
			} else {
				answer = rows.LookupWait(ctx, counterMeta.LanePosition)
			}

			switch {
			case !lane.Valid(counterMeta.LanePosition):
				return false, errors.NewProcessingError("[validateUnminedTxInputs][%s] counter-conflicting tx %s has no lane position", txHash.String(), counterChild.String())
			case answer.Via == lane.ViaUnread:
				return false, errors.NewProcessingError("[validateUnminedTxInputs][%s] the lane row deciding counter-conflicting tx %s is not loaded", txHash.String(), counterChild.String())
			case answer.Mined:
				b.logger.Warnf("[validateUnminedTxInputs][%s] input %s:%d has counter-conflicting tx %s taken by a lane row of the chain (blockID %d) — marking conflicting",
					txHash.String(), parentHash.String(), vout, counterChild.String(), answer.BlockID)

				return true, nil
			case !rows.FloorValid() && rows.Snapshot().AnchorHeight() > 0:
				// The index folded rows into its floors at a block the chain does not hold, so a folded
				// row of the chain may have taken the position.
				return false, errors.NewProcessingError("[validateUnminedTxInputs][%s] the lane index's floors are not on the chain judged, so it cannot call counter-conflicting tx %s unmined", txHash.String(), counterChild.String())
			case rows.Snapshot().BeforeStart(counterMeta.LanePosition):
				// As the pruner's lane judge: a position below what the index saw of its lane may be mined.
				return false, errors.NewProcessingError("[validateUnminedTxInputs][%s] counter-conflicting tx %s has a lane position below what the lane index holds", txHash.String(), counterChild.String())
			case rows.Snapshot().MainBlocksWithoutRows() > 0:
				// A main-chain block with no rows may be the one that took the position.
				return false, errors.NewProcessingError("[validateUnminedTxInputs][%s] the lane index holds a main-chain block with no rows, so it cannot call counter-conflicting tx %s unmined", txHash.String(), counterChild.String())
			}

			continue
		}

		for _, blockID := range counterMeta.BlockIDs {
			if bestBlockIDsMap[blockID] {
				b.logger.Warnf("[validateUnminedTxInputs][%s] input %s:%d has counter-conflicting tx %s confirmed on chain (blockID %d) — marking conflicting",
					txHash.String(), parentHash.String(), vout, counterChild.String(), blockID)

				return true, nil
			}
		}
	}

	return false, nil
}

func (b *BlockAssembler) markAsConflicting(ctx context.Context, txHash chainhash.Hash) {
	cascadedHashes := b.markConflictingCascade(ctx, txHash)

	// Stash cascade hashes for the post-load DrainQueue call. Safe because
	// loadUnminedTransactions is serialised by unminedTransactionsLoading, and
	// its own marks are stashed by applyDeferredConflictMarks from one goroutine.
	if b.unminedDropHashes != nil {
		for _, h := range cascadedHashes {
			b.unminedDropHashes[h] = struct{}{}
		}
	}
}

// markConflictingCascade is markAsConflicting without the drop-filter stash, so
// it is safe to call from several goroutines at once. It returns every hash it
// marked, txHash first, or nil when the store write failed.
func (b *BlockAssembler) markConflictingCascade(ctx context.Context, txHash chainhash.Hash) []chainhash.Hash {
	_, cascadedHashes, err := utxo.MarkConflictingRecursively(ctx, b.utxoStore, []chainhash.Hash{txHash})

	// a failed cascade may still have flipped some of them
	b.txMetaEvictor.Evict(cascadedHashes)

	if err != nil {
		b.logger.Errorf("[validateUnminedTxInputs][%s] failed to mark as conflicting: %v", txHash.String(), err)
		return nil
	}

	for _, h := range cascadedHashes {
		if removeErr := b.subtreeProcessor.Remove(ctx, h); removeErr != nil {
			b.logger.Warnf("[validateUnminedTxInputs][%s] failed to evict cascaded tx from subtree processor: %v", h.String(), removeErr)
		}
	}

	return cascadedHashes
}

// applyDeferredConflictMarks writes the conflicting marks input validation
// collected during an unmined load and returns every hash those marks covered:
// the roots and their spending descendants. What was marked is also added to
// b.unminedDropHashes for the post-load queue drain.
//
// It runs after the unmined iterator is closed, so no mark is written while
// the SQL store's read cursor is open. The cost of deferring is that the
// workers no longer see a mark an earlier transaction's cascade would have
// written: a descendant of a conflicting transaction can read as not
// conflicting and pass validation. The caller closes that gap by dropping
// every returned hash from what it loads, and from what it unlocks. That is
// tighter than marking inline ever was, since there whether a descendant was
// dropped depended on which worker reached it first.
//
// The marks are written by up to `workers` goroutines, the same concurrency
// the load's workers wrote them with before: each one waits on the store's
// read batchers, so writing them one at a time made a large conflicting set
// several times slower to clear. Two roots that share descendants mark them
// twice, which is idempotent. A root whose mark fails is logged by
// markConflictingCascade and stays out of the load, as it did when it was
// marked inline.
func (b *BlockAssembler) applyDeferredConflictMarks(ctx context.Context, roots []chainhash.Hash, workers int) map[chainhash.Hash]struct{} {
	if len(roots) == 0 {
		return nil
	}

	cascades := make([][]chainhash.Hash, len(roots))
	next := atomic.Int64{}

	var wg sync.WaitGroup

	for w := 0; w < min(workers, len(roots)); w++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for {
				idx := int(next.Add(1) - 1)
				if idx >= len(roots) {
					return
				}

				// Scales with the conflicting set and runs inside reset's
				// post-process step, so it beats like the feed loop does
				// (issue 1447).
				b.heartbeat.BeatIfStarted()

				cascades[idx] = b.markConflictingCascade(ctx, roots[idx])
			}
		}()
	}

	wg.Wait()

	marked := make(map[chainhash.Hash]struct{}, len(roots))

	for idx, root := range roots {
		marked[root] = struct{}{}

		// Only what was actually marked goes to the queue drain, as before.
		for _, h := range cascades[idx] {
			marked[h] = struct{}{}

			if b.unminedDropHashes != nil {
				b.unminedDropHashes[h] = struct{}{}
			}
		}
	}

	return marked
}

// laneViewOfBestChain is the lane index's view of the chain in bestBlockIDsMap, or an error while the
// index cannot judge that chain: it has no tip yet, or it has not loaded block assembly's best block
// on that chain, as while it follows a tip block assembly has already moved to.
func (b *BlockAssembler) laneViewOfBestChain(txHash chainhash.Hash, parentHash *chainhash.Hash, bestBlockIDsMap map[uint32]bool) (*lane.ChainView, error) {
	snap := lanereader.Current().Snapshot()
	if snap == nil {
		return nil, errors.NewProcessingError("[validateUnminedTxInputs][%s] the lane index is not ready to judge the contest on parent %s", txHash.String(), parentHash.String())
	}

	_, bestHeight := b.CurrentBlock()

	if id, loaded := snap.MainBlockAt(bestHeight); !loaded || !bestBlockIDsMap[id] {
		return nil, errors.NewProcessingError("[validateUnminedTxInputs][%s] the lane index has not loaded the best block at height %d to judge the contest on parent %s", txHash.String(), bestHeight, parentHash.String())
	}

	return snap.ViewOfIDs(bestBlockIDsMap), nil
}

// inputCheckIterator opens what the input check lists: the unmined scan, or at
// utxostore_laneMigration lanes the lane window for the chain ids ending at header and height, loaded
// without acting on the running cap. A missing external file fails it, as it fails the scan.
func (b *BlockAssembler) inputCheckIterator(ctx context.Context, header *model.BlockHeader, height uint32, ids map[uint32]bool) (utxo.UnminedTxIterator, error) {
	if b.settings == nil || b.settings.UtxoStore.LaneMigration != settings.LaneMigrationLanes {
		return b.utxoStore.GetUnminedTxIterator()
	}

	rc, err := b.newReloadCap(ctx, header, height)
	if err != nil {
		return nil, err
	}

	if rc != nil {
		rc.acts, rc.dryRun = false, true
	}

	it, err := b.openLaneWindowLoad(ctx, rc, ids, false)
	if err != nil {
		return nil, err
	}

	return it, nil
}

// CheckInputValidation iterates all unmined transactions and checks whether their inputs
// are still validly spent by those transactions, without modifying any state.
// Unlike ResetWithInputValidation, this method is read-only: it does not mark
// any transactions as conflicting. Returns the count of unmined transactions
// found to have invalid inputs, or an error if the check cannot be performed.
// The list is the store's unmined marker scan. At utxostore_laneMigration lanes, where
// no block clears the marker or sets it again, it is the lane window judged by the rows.
func (b *BlockAssembler) CheckInputValidation(ctx context.Context) (int, error) {
	bestBlockHeader, bestBlockHeight := b.CurrentBlock()
	if bestBlockHeader == nil {
		return 0, errors.NewProcessingError("current block header is not initialized", nil)
	}
	atLanes := b.settings != nil && b.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes
	headerCount := uint64(1000)
	if atLanes {
		// the lane window's view needs the whole chain, as the reload's does
		headerCount = uint64(bestBlockHeight) + 1
	}
	bestBlockHeaderIDs, err := b.blockchainClient.GetBlockHeaderIDs(ctx, bestBlockHeader.Hash(), headerCount)
	if err != nil {
		return 0, errors.NewProcessingError(errGettingBestBlockHeaders, err)
	}

	bestBlockHeaderIDsMap := make(map[uint32]bool, len(bestBlockHeaderIDs))
	for _, id := range bestBlockHeaderIDs {
		bestBlockHeaderIDsMap[id] = true
	}

	// Opened before the lane snapshot below is taken: at lanes this waits for the index to hold the tip.
	it, err := b.inputCheckIterator(ctx, bestBlockHeader, bestBlockHeight, bestBlockHeaderIDsMap)
	if err != nil {
		return 0, errors.NewProcessingError(errGettingUnminedTxIterator, err)
	}
	defer it.Close()

	// At utxostore_laneMigration lanes no mined write fills block IDs or clears unmined_since, so a
	// transaction's own mined state comes from the lane rows of the best chain. One the index cannot
	// judge, after waiting for any spilled row it needs, fails the check: validating it could count a
	// mined transaction's pruned parent as invalid.
	var laneSnap *lane.IndexSnapshot
	var laneView *lane.ChainView
	laneReader := lanereader.Current()
	if atLanes {
		laneSnap = laneReader.Snapshot()
		if laneSnap != nil {
			laneView, _ = laneSnap.ViewFrom(*bestBlockHeader.Hash())
		}
	}

	invalidCount := 0
	for {
		batch, err := it.Next(ctx)
		if err != nil {
			return 0, errors.NewProcessingError("error iterating unmined transactions", err)
		}
		if len(batch) == 0 {
			break
		}
		for _, tx := range batch {
			if tx.Skip {
				continue
			}
			alreadyMined := false
			for _, blockID := range tx.BlockIDs {
				if bestBlockHeaderIDsMap[blockID] {
					alreadyMined = true
					break
				}
			}
			if alreadyMined {
				continue
			}
			if atLanes {
				taken, judged := laneReader.JudgeTakenWait(ctx, laneSnap, laneView, tx.LanePosition)
				if !judged {
					return 0, errors.NewProcessingError("[CheckInputValidation] lane index cannot determine whether transaction %s is mined", tx.Hash.String())
				}
				if taken {
					continue
				}
			}
			valid, validateErr := b.validateUnminedTxInputs(ctx, tx.Hash, bestBlockHeaderIDsMap, true)
			if validateErr != nil {
				b.logger.Errorf("[BlockAssembler][%s] could not validate inputs during the dry run: %v", tx.Hash.String(), validateErr)
			}

			if !valid {
				invalidCount++
			}
		}
	}
	return invalidCount, nil
}

// refuseUnpositionedReload fails the unmined reload, naming the record, when lane input is strict
// (settings.UtxoStoreSettings.LaneStrict) and tx has no valid lane position. Every live record has
// one once the historical conversion has finished, so a record without one is a fault: added to the
// pool, it would leave the lane bitmaps of its subtree short, and the mined step would refuse our
// block. Below strict it refuses nothing.
func (b *BlockAssembler) refuseUnpositionedReload(tx *utxo.UnminedTransaction) error {
	if b.settings == nil || !b.settings.UtxoStore.LaneStrict() || lane.Valid(tx.LanePosition) {
		return nil
	}

	lane.CountStrictRefusal(laneService, lane.StrictStoreRead, lane.StrictReasonOwnMissing, 1)

	return errors.NewProcessingError("[loadUnminedTransactions] strict lane input: unmined transaction %s has no valid lane position", tx.Node.Hash.String())
}

// loadUnminedTransactionsWithDiskSort loads unmined transactions with memory
// bounded by blockassembly_unminedTxSortBufferRecords instead of by the size of
// the unmined set. Transactions are buffered as compact records, sorted runs are
// spilled to blockassembly_unminedTxDiskSortPath as buffers fill, and the runs
// are merged straight into the subtree processor. With no sort path the compact
// records are sorted in memory.
//
// isReload has the same meaning as in loadUnminedTransactions: true when this
// is reset's postProcess reload (report-only on a disk tx map error), false
// for the startup load (fail on one).
func (b *BlockAssembler) loadUnminedTransactionsWithDiskSort(ctx context.Context, isReload bool) error {
	byRows := b.settings.UtxoStore.LaneMigration.ReadsRows()

	// Wait for the unmined_since index to be ready; at rows the reload reads the lane window instead
	if indexWaiter, ok := utxo.As[interface {
		WaitForIndexReady(ctx context.Context, indexName string) error
	}](b.utxoStore); byRows {
		prometheusBlockAssemblerUtxoIndexWaitDuration.WithLabelValues("unminedSinceIndex", "skipped").Observe(0)
	} else if ok {
		indexName := "unminedSinceIndex"
		prometheusBlockAssemblerUtxoIndexReady.WithLabelValues(indexName).Set(0)

		start := time.Now()
		err := indexWaiter.WaitForIndexReady(ctx, indexName)

		duration := time.Since(start).Seconds()
		if err != nil {
			b.logger.Warnf("[BlockAssembler] failed to wait for unmined_since index: %v", err)
			prometheusBlockAssemblerUtxoIndexReady.WithLabelValues(indexName).Set(2)
			prometheusBlockAssemblerUtxoIndexWaitDuration.WithLabelValues(indexName, "error").Observe(duration)
		} else {
			prometheusBlockAssemblerUtxoIndexReady.WithLabelValues(indexName).Set(1)
			prometheusBlockAssemblerUtxoIndexWaitDuration.WithLabelValues(indexName, "success").Observe(duration)
		}
	} else {
		b.logger.Warnf("[BlockAssembler] utxo store does not support WaitForIndexReady")
		prometheusBlockAssemblerUtxoIndexWaitDuration.WithLabelValues("unminedSinceIndex", "skipped").Observe(0)
	}

	// Same best-chain coverage as the in-memory path: every header back to
	// genesis, so a tx mined deep in the chain is still recognised as mined.
	bestBlockHeader, bestBlockHeight := b.CurrentBlock()

	bestBlockHeaderIDs, err := b.blockchainClient.GetBlockHeaderIDs(ctx, bestBlockHeader.Hash(), uint64(bestBlockHeight)+1)
	if err != nil {
		return errors.NewProcessingError(errGettingBestBlockHeaders, err)
	}

	bestBlockHeaderIDsMap := make(map[uint32]bool, len(bestBlockHeaderIDs))
	for _, id := range bestBlockHeaderIDs {
		bestBlockHeaderIDsMap[id] = true
	}

	// The running cap (running_cap.go), read before the scan for the tip read above: at rows the
	// window starts from it.
	reloadCap, err := b.newReloadCap(ctx, bestBlockHeader, bestBlockHeight)
	if err != nil {
		return err
	}

	b.logger.Infof("[loadUnminedTransactionsWithDiskSort] requesting unmined tx iterator from UTXO store")
	start := time.Now()
	it, err := b.unminedReloadIterator(ctx, reloadCap, bestBlockHeaderIDsMap)
	duration := time.Since(start).Seconds()
	if err != nil {
		prometheusBlockAssemblerGetUnminedTxIteratorTime.WithLabelValues("false", "error").Observe(duration)
		return errors.NewProcessingError(errGettingUnminedTxIterator, err)
	}
	prometheusBlockAssemblerGetUnminedTxIteratorTime.WithLabelValues("false", "success").Observe(duration)

	// The window's read runs in the background, so a load that stops early stops it.
	if byRows {
		defer func() { _ = it.Close() }()
	}

	return b.loadUnminedSortedWithCap(ctx, it, bestBlockHeaderIDsMap, isReload, reloadCap)
}

// unminedSortDirs returns the configured sort directories, or the OS temp
// directory when none is set: enabling disk sort always bounds memory, as the
// previous Badger implementation did.
func unminedSortDirs(paths []string) []string {
	dirs := make([]string, 0, len(paths))

	for _, p := range paths {
		if p = strings.TrimSpace(p); p != "" {
			dirs = append(dirs, p)
		}
	}

	if len(dirs) == 0 {
		return []string{os.TempDir()}
	}

	return dirs
}

// loadUnminedSorted filters the iterator's transactions like the in-memory
// path, orders them by CreatedAt through an unminedsort.Sorter, and adds them
// to the subtree processor in batches. isReload is as in
// loadUnminedTransactionsWithDiskSort.
func (b *BlockAssembler) loadUnminedSorted(ctx context.Context, it utxo.UnminedTxIterator, bestBlockHeaderIDsMap map[uint32]bool, isReload bool) error {
	// The running cap (running_cap.go): a record over it is judged as it is read. Where the cap acts,
	// one spending a skipped record is found by reading the sorted records before the drain
	// (closeSkippedOver) and left out as they drain; where it only counts, it is counted as they drain.
	header, height := b.CurrentBlock()

	reloadCap, err := b.newReloadCap(ctx, header, height)
	if err != nil {
		return err
	}

	return b.loadUnminedSortedWithCap(ctx, it, bestBlockHeaderIDsMap, isReload, reloadCap)
}

// loadUnminedSortedWithCap is loadUnminedSorted with the running cap already read. At rows it is the
// cap the window it reads (it) starts from.
func (b *BlockAssembler) loadUnminedSortedWithCap(ctx context.Context, it utxo.UnminedTxIterator, bestBlockHeaderIDsMap map[uint32]bool, isReload bool,
	reloadCap *reloadCap) error {
	byRows := b.settings.UtxoStore.LaneMigration.ReadsRows()

	// the inpoints go through the sort in every mode: block assembly keeps each tx's parent links
	// whatever blockassembly_storeTxInpointsForSubtreeMeta says
	sorter, err := unminedsort.New(unminedsort.Options{
		Dirs:          unminedSortDirs(b.settings.BlockAssembly.UnminedTxDiskSortPaths),
		BufferRecords: b.settings.BlockAssembly.UnminedTxSortBufferRecords,
		WithInpoints:  true,
		// At utxostore_laneMigration shadow each tx's lane position goes through the sort into
		// the pool.
		WithPositions: b.settings.UtxoStore.LaneMigration.Stamps(),
	})
	if err != nil {
		return errors.NewProcessingError("error creating unmined transaction sorter", err)
	}

	defer func() {
		if closeErr := sorter.Close(); closeErr != nil {
			b.logger.Warnf("[loadUnminedTransactionsWithDiskSort] error removing sort runs: %v", closeErr)
		}
	}()

	// What the era filter needs, read once: whether an era is set, the tip that dates
	// unmined_since, and the heights of the blocks a transaction is mined in.
	_, _, eraOn := b.subtreeProcessor.TxEra()
	_, tip := b.CurrentBlock()
	blockHeights := map[uint32]uint32{}

	// At lanes the reload target's chain in the lane index, the one the window judges by.
	var targetRows *lane.ChainView
	if window, ok := it.(*laneWindowLoad); ok {
		targetRows = window.parentRows()
	}

	dates := b.newLaneEraDates(tip, targetRows)

	lockedTransactions := make([]chainhash.Hash, 0, 1024)
	markAsMinedOnLongestChain := make([]chainhash.Hash, 0, 1024)

	iteratorStart := time.Now()
	lastLogTime := iteratorStart

	// At utxostore_laneMigration shadow, gathered for the lanes restart dry run; nil at off.
	laneToday := b.newLaneRestartToday(bestBlockHeaderIDsMap, iteratorStart)

	var totalProcessed, skippedCount, alreadyMinedCount int64

	b.logger.Infof("[loadUnminedTransactionsWithDiskSort] scanning unmined transactions (sort dirs %v, buffer %d records)",
		unminedSortDirs(b.settings.BlockAssembly.UnminedTxDiskSortPaths), b.settings.BlockAssembly.UnminedTxSortBufferRecords)

	// Process batches from iterator. Beats per batch for the same reason as
	// loadUnminedTransactions: this also runs inside reset (issue 1447).
	for {
		b.heartbeat.BeatIfStarted()

		batch, err := it.Next(ctx)
		if err != nil {
			return errors.NewProcessingError("error getting unmined transaction", err)
		}

		if len(batch) == 0 {
			break
		}

		for _, unminedTx := range batch {
			totalProcessed++

			if unminedTx.Skip {
				skippedCount++
				continue
			}

			if minedOnReloadTarget(unminedTx, bestBlockHeaderIDsMap, byRows) {
				alreadyMinedCount++
				if unminedTx.UnminedSince > 0 {
					markAsMinedOnLongestChain = append(markAsMinedOnLongestChain, unminedTx.Node.Hash)
				}
				continue
			}

			if !reloadCap.keep(unminedTx.Node.Hash, unminedTx.LanePosition, nil, unminedTx.ParentOverCap) {
				reloadCap.skipRead(unminedTx)

				continue
			}

			// The sort keeps only what block assembly needs, so the height the era filter
			// reads off unmined_since and the block ids is worked out here and sorted with it.
			var validatedHeight uint32
			if eraOn {
				if validatedHeight, err = b.reloadValidatedHeight(ctx, unminedTx, tip, blockHeights, dates); err != nil {
					return err
				}
			}

			if err = sorter.AddAt(int64(unminedTx.CreatedAt), *unminedTx.Node, unminedTx.TxInpoints, validatedHeight, unminedTx.LanePosition); err != nil {
				return errors.NewProcessingError("error buffering unmined transaction %s for sorting", unminedTx.Node.Hash, err)
			}

			if unminedTx.Locked {
				lockedTransactions = append(lockedTransactions, unminedTx.Node.Hash)
			}
		}

		if time.Since(lastLogTime) >= 10*time.Second {
			elapsed := time.Since(iteratorStart)
			b.logger.Infof("[loadUnminedTransactionsWithDiskSort] progress: %d txs processed, %.0f txs/sec, elapsed %s",
				totalProcessed, float64(totalProcessed)/elapsed.Seconds(), elapsed.Truncate(time.Second))
			lastLogTime = time.Now()
		}
	}

	prometheusBlockAssemblerIteratorProcessingTime.WithLabelValues("false").Observe(time.Since(iteratorStart).Seconds())
	prometheusBlockAssemblerIteratorTransactionsTotal.WithLabelValues("false").Add(float64(totalProcessed))
	prometheusBlockAssemblerIteratorTransactionsStats.WithLabelValues("false", "skipped").Add(float64(skippedCount))
	prometheusBlockAssemblerIteratorTransactionsStats.WithLabelValues("false", "already_mined").Add(float64(alreadyMinedCount))
	prometheusBlockAssemblerIteratorTransactionsStats.WithLabelValues("false", "locked").Add(float64(len(lockedTransactions)))
	prometheusBlockAssemblerIteratorTransactionsStats.WithLabelValues("false", "added").Add(float64(sorter.Len()))

	laneToday.noteRead(uint64(totalProcessed)) //nolint:gosec // a count
	laneToday.expect(0)

	// the records over the cap were judged as they were read; they are locked before their descendants
	// are judged, so those come only from the roots that locked
	if err = b.lockReloadRoots(ctx, reloadCap); err != nil {
		return err
	}

	// Every descendant of a skipped record, whatever its CreatedAt, before the drain adds any record:
	// one walk in CreatedAt order adds a child stamped before its parent before it sees the parent.
	closeStart := time.Now()

	closeReads, err := reloadCap.closeSkippedOver(ctx, sorter, b.heartbeat.BeatIfStarted)
	if err != nil {
		return err
	}

	if closeReads > 0 {
		b.logger.Infof("[loadUnminedTransactionsWithDiskSort] found the descendants of the records the running cap skips in %d reads of %d sorted records, %s; %d skipped in all",
			closeReads, sorter.Len(), time.Since(closeStart).Truncate(time.Millisecond), len(reloadCap.skipped))
	}

	// Fix data inconsistencies
	if len(markAsMinedOnLongestChain) > 0 {
		markStart := time.Now()
		if err = b.utxoStore.MarkTransactionsOnLongestChain(ctx, markAsMinedOnLongestChain, true); err != nil {
			return errors.NewProcessingError(errMarkingTxsMined, err)
		}
		prometheusBlockAssemblerMarkTransactionsTime.Observe(time.Since(markStart).Seconds())
		prometheusBlockAssemblerMarkTransactionsCount.Add(float64(len(markAsMinedOnLongestChain)))

		b.logger.Infof("[BlockAssembler] fixed %d transactions with inconsistent unmined_since", len(markAsMinedOnLongestChain))
	}

	b.logger.Infof("[BlockAssembler] sorted %d unmined transactions (total processed: %d, skipped: %d, already mined: %d, locked: %d), adding to subtree processor",
		sorter.Len(), totalProcessed, skippedCount, alreadyMinedCount, len(lockedTransactions))

	batchSize := b.settings.BlockAssembly.UnminedLoadingBatchSize
	if batchSize <= 0 {
		batchSize = 1024 * 1024
	}

	addStart := time.Now()

	err = sorter.Drain(ctx, batchSize, func(batch []*utxo.UnminedTransaction, validatedHeights []uint32) error {
		// One beat per drained batch (issue 1447): a 10M batch adds in about a
		// second (BenchmarkAddNodesDirectly), well inside any stall timeout.
		b.heartbeat.BeatIfStarted()

		// Drain never splits an equal-CreatedAt group across batches, so the
		// parents-first tiebreak sees every member of a group.
		orderEqualCreatedAtRunsParentsFirstWithHeights(batch, validatedHeights)

		// a record spending one the running cap skipped (closeSkippedOver found them all), before the era
		// filter as on the in-memory path, so one the era filter would also keep out is still locked
		batch, validatedHeights = reloadCap.filterDescendants(batch, validatedHeights)

		batch = b.subtreeProcessor.FilterUnminedTxEra(batch, validatedHeights)

		// Checked after the era filter, as the in-memory path is, so a record the template keeps
		// out cannot fail the reload. A failed reload is retried from an empty pool.
		for _, unminedTx := range batch {
			if err := b.refuseUnpositionedReload(unminedTx); err != nil {
				return err
			}
		}

		laneToday.keepSorted(batch)

		var addErr error
		if isReload {
			addErr = b.subtreeProcessor.AddNodesDirectlyReportOnly(batch, true)
		} else {
			addErr = b.subtreeProcessor.AddNodesDirectly(batch, true)
		}

		if addErr != nil {
			return errors.NewProcessingError("error adding unmined transactions batch to subtree processor", addErr)
		}

		prometheusBlockAssemblerAddDirectlyBatchTime.Observe(time.Since(addStart).Seconds())
		prometheusBlockAssemblerAddDirectlyTotal.Add(float64(len(batch)))
		addStart = time.Now()

		return nil
	})
	if err != nil {
		return errors.NewProcessingError("error merging sorted unmined transactions into the subtree processor", err)
	}

	// See the same call in loadUnminedTransactions: the last batch's writes
	// can sit below the disk tx map's flush threshold, unflushed.
	if err = b.subtreeProcessor.FlushDiskTxMapForLoad("loadUnminedTransactionsWithDiskSort", isReload); err != nil {
		return errors.NewProcessingError("error flushing disk tx map after loading unmined transactions", err)
	}

	lockedTransactions = reloadCap.unlockable(lockedTransactions)

	if err = b.finishReloadCap(ctx, reloadCap); err != nil {
		return err
	}

	// Unlock any locked transactions
	if len(lockedTransactions) > 0 {
		if err = b.unlockLoaded(ctx, lockedTransactions); err != nil {
			return errors.NewProcessingError("[BlockAssembler] failed to unlock %d unmined transactions so block assembly cannot start on this attempt; the store error below names the transaction and the record that rejected the unlock: %v", len(lockedTransactions), err)
		}
		b.logger.Infof("[BlockAssembler] unlocked %d previously locked unmined transactions", len(lockedTransactions))
	}

	b.startLaneRestartDryRun(ctx, laneToday)

	return nil
}

// SetSkipWaitForPendingBlocks sets the flag to skip waiting for pending blocks during startup.
// This is primarily used in test environments to prevent blocking on pending blocks.
func (b *BlockAssembler) SetSkipWaitForPendingBlocks(skip bool) {
	b.skipWaitForPendingBlocks = skip
}

// checkConflictRecoveryReady prevents mining against an unresolved recovery.
// Only finished forward intents awaiting caller acknowledgement may remain. An
// intent whose replay failed is refused even when its checklist reads finished:
// the store may contradict the checklist, and the checklist is its only record.
func (b *BlockAssembler) checkConflictRecoveryReady(ctx context.Context, replayFailed map[chainhash.Hash]struct{}) error {
	if b.utxoStore == nil {
		return nil
	}

	intents, err := b.pendingConflictIntents(ctx)
	if err != nil {
		return err
	}
	for _, intent := range intents {
		if _, ok := replayFailed[intent.IntentID()]; ok {
			return errors.NewProcessingError("conflict recovery %s failed to replay; BlockAssembly cannot start", intent.IntentID().String())
		}
		r, err := b.utxoStore.LoadConflictRecovery(ctx, intent.IntentID())
		if err != nil {
			return err
		}
		if intent.Kind != utxo.ConflictIntentForward || r == nil || r.Phase != utxo.ConflictRecoveryFinished {
			return errors.NewProcessingError("conflict recovery %s is unresolved; BlockAssembly cannot start", intent.IntentID().String())
		}
		onChain, err := b.isBlockOnLongestChain(ctx, intent.BlockHash)
		if err != nil {
			return err
		}
		if !onChain {
			return errors.NewProcessingError("conflict recovery %s is stale; BlockAssembly cannot start", intent.IntentID().String())
		}
	}
	return nil
}

// prepareRecoveredConflictUpdates is called after loading unmined transactions
// and before the startup queue drain. Return IDs only after subtree updates succeed.
func (b *BlockAssembler) prepareRecoveredConflictUpdates(ctx context.Context) ([]chainhash.Hash, error) {
	if b.utxoStore == nil {
		return nil, nil
	}

	intents, err := b.pendingConflictIntents(ctx)
	if err != nil {
		return nil, err
	}
	var ids []chainhash.Hash
	for _, intent := range intents {
		if intent.Kind != utxo.ConflictIntentForward {
			continue
		}
		r, err := b.utxoStore.LoadConflictRecovery(ctx, intent.IntentID())
		if err != nil {
			return nil, err
		}
		if r == nil || r.Phase != utxo.ConflictRecoveryFinished {
			continue
		}
		onChain, err := b.isBlockOnLongestChain(ctx, intent.BlockHash)
		if err != nil {
			return nil, err
		}
		if !onChain {
			continue
		}
		// A crash can stop block assembly before it applied the intent's block. The catch-up then
		// applies the block, finds the finished checklist and acknowledges the intent. Completing it
		// here would delete the only record that lets that catch-up accept the applied winners.
		reached, err := b.assemblyReachedBlock(ctx, intent.BlockHash)
		if err != nil {
			return nil, err
		}
		if !reached {
			b.logger.Infof("[prepareRecoveredConflictUpdates] block assembly has not reached block %s; leaving conflict intent %s to the catch-up", intent.BlockHash.String(), intent.IntentID().String())
			continue
		}
		if err = b.subtreeProcessor.MarkRecoveredConflicts(ctx, r.Losers); err != nil {
			return nil, err
		}
		if b.unminedDropHashes == nil {
			b.unminedDropHashes = make(map[chainhash.Hash]struct{})
		}
		for _, h := range r.Losers {
			b.unminedDropHashes[h] = struct{}{}
		}
		ids = append(ids, intent.IntentID())
	}
	return ids, nil
}

// assemblyReachedBlock reports whether block assembly's tip is the given block or a descendant of it.
// A block that the blockchain does not know cannot be an ancestor of the tip.
func (b *BlockAssembler) assemblyReachedBlock(ctx context.Context, blockHash chainhash.Hash) (bool, error) {
	tip, _ := b.CurrentBlock()
	if tip == nil {
		return false, nil
	}

	if tip.Hash().IsEqual(&blockHash) {
		return true, nil
	}

	_, meta, err := b.blockchainClient.GetBlockHeader(ctx, &blockHash)
	if err != nil {
		if errors.Is(err, errors.ErrBlockNotFound) || errors.Is(err, errors.ErrNotFound) {
			return false, nil
		}

		return false, err
	}

	if meta == nil {
		return false, nil
	}

	return b.blockchainClient.CheckBlockIsAncestorOfBlock(ctx, []uint32{meta.ID}, tip.Hash())
}

// currentChainGuard protects transactions confirmed on the current chain during conflict recovery.
// It resolves block IDs so a forward rollback accepts the winners' own block.
func (b *BlockAssembler) currentChainGuard() utxo.CurrentChainGuard {
	return subtreeprocessor.CurrentChainGuard(b.blockchainClient, b.settings)
}

// staleTipGrace is how long block assembly may remain on the same tip behind the blockchain before the gap counts as a stall.
// A healthy node differs for the short delay between a block reaching the Blockchain service and block assembly
// hearing about it.
const staleTipGrace = 10 * time.Second

type staleTipTracker struct {
	mu    sync.Mutex
	tip   chainhash.Hash
	since time.Time
}

// sustained records a gap at the same block assembly tip, even as the chain advances.
func (s *staleTipTracker) sustained(assemblyTip chainhash.Hash, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.since.IsZero() || s.tip != assemblyTip {
		s.tip = assemblyTip
		s.since = now
	}

	return now.Sub(s.since) >= staleTipGrace
}

func (s *staleTipTracker) clear() {
	s.mu.Lock()
	s.since = time.Time{}
	s.mu.Unlock()
}

// check compares the two tips. behind is true when block assembly sits on a different tip that is not ahead
// of the chain. A tip ahead of the chain, for example after the chain tip was invalidated back to its parent,
// is not a stall: a candidate on the chain tip would be refused at submission as stale. sustained is true once
// a behind gap has outlasted staleTipGrace.
func (s *staleTipTracker) check(chainTip *chainhash.Hash, chainHeight uint32, baTip *chainhash.Hash, baHeight uint32, now time.Time) (behind, sustained bool) {
	if chainTip.IsEqual(baTip) || chainHeight < baHeight {
		s.clear()
		return false, false
	}

	return true, s.sustained(*baTip, now)
}
