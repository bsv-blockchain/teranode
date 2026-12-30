// Package subtreeprocessor provides functionality for processing transaction subtrees in Teranode.
//
// The subtreeprocessor implements an efficient system for organizing transactions into
// hierarchical subtrees that can be quickly assembled into blocks. This approach enables:
//   - Efficient transaction storage and retrieval
//   - Dynamic adjustment of subtree sizes based on transaction volume
//   - Parallelized processing of transaction groups
//   - Optimized block candidate generation
//   - Fast response to blockchain reorganizations
//
// The package works closely with the blockassembly service to maintain transaction
// integrity during chain reorganizations and provides mechanisms for transaction
// deduplication and conflict resolution.

package subtreeprocessor

import (
	"bufio"
	"bytes"
	"container/ring"
	"context"
	"encoding/binary"
	"io"
	"math"
	"runtime"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/retry"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/ordishs/gocore"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// splitMapBuckets is the fallback bucket count for SplitTxInpointsMap when
// the BlockAssembly.SplitMapBuckets setting is unset, zero, or out of range.
// Matches the documented setting default in
// settings/blockassembly_settings.go. Production dev-scale-2 profile showed
// 4096 buckets exhibited measurable per-bucket lock contention with 375
// workers; 16K buckets at roughly the same total footprint reduces collision
// probability ~4×. Exported to package-internal callers (tests) so they can
// construct fresh maps without re-deriving the value.
const splitMapBuckets = 16 * 1024

const errAddingNodeToSubtree = "error adding node to subtree"

// splitMapBucketsMax is the inclusive upper bound for
// BlockAssembly.SplitMapBuckets — driven by the uint16 internal
// representation in SplitTxInpointsMap. Settings above this are clamped
// (with a warning log) in NewSubtreeProcessor.
const splitMapBucketsMax = 65535
const maxBatchesPerIteration = 64

type cancelHolder struct {
	f context.CancelFunc
}

// Job represents a mining job with its associated data.
// A Job encapsulates all the information needed for a miner to attempt finding a valid
// proof-of-work solution, including the block template and associated transaction subtrees.
// Each job is uniquely identified to track mining attempts and solutions.

type Job struct {
	ID              *chainhash.Hash        // Unique identifier for the job
	Subtrees        []*subtreepkg.Subtree  // Collection of subtrees for the job
	MiningCandidate *model.MiningCandidate // Mining candidate information
}

// DeletedTx is what is kept of a transaction taken out of the pool's map while a subtree that holds
// it may still be being stored: its parents and its lane positions, the zero value when the pool
// keeps none.
type DeletedTx struct {
	Inpoints  subtreepkg.TxInpoints
	Positions lane.TxPositions
}

// NewSubtreeRequest encapsulates a request to process a new subtree.
// This structure is used to communicate new subtrees between the block assembly service
// and the subtree processor, including an error channel for asynchronous result reporting.

type NewSubtreeRequest struct {
	Subtree           *subtreepkg.Subtree                         // The subtree to process
	ParentTxMap       TxInpointsMap                               // Map of parent transactions
	DeletedTxs        *txmap.SyncedMap[chainhash.Hash, DeletedTx] // Backup map for deleted transactions
	SkipNotification  bool                                        // Whether to skip notification to the network
	ErrChan           chan error                                  // Channel for error reporting
	OnStorageComplete func()                                      // Called when storage completes to trigger cleanup
	Result            chan StoreResult                            // Optional: receives the final outcome of the store, once; the caller makes it buffered (capacity 1)
	Class             StoreClass                                  // Chain (default) or Snapshot; only with a StoreQueue
	AnnounceOnly      bool                                        // Announce an already stored subtree without storing it; only with a StoreQueue
	Release           func()                                      // Called once the request's work has ended; requests still queued when the context ends are not released, and Stop closes their subtrees; nil when nothing is held

	superseded *atomic.Bool // set by reset() when the state this request was built from is retired; see Superseded

	answered func(err error)            // set by a StoreQueue: see Answered
	settled  func(res StoreResult) bool // set by a StoreQueue: see Settled
	failing  func()                     // set by a StoreQueue: see Failing
}

// Done tells the processor the work for this request has ended, so the subtree it held
// mapped for the store can be closed.
func (r NewSubtreeRequest) Done() {
	if r.Release != nil {
		r.Release()
	}
}

// moveBlockRequest represents a request to move a block in the chain.
type moveBlockRequest struct {
	block   *model.Block // The block to move
	errChan chan error   // Channel for error reporting
}

// reorgBlocksRequest represents a request to reorganize blocks in the chain.
type reorgBlocksRequest struct {
	// moveBackBlocks contains blocks that need to be removed from the current chain
	moveBackBlocks []*model.Block

	// moveForwardBlocks contains blocks that need to be added to form the new chain
	moveForwardBlocks []*model.Block

	// tipSeenAt is when the block-announcement pass behind this reorg started; zero when the caller
	// did not say.
	tipSeenAt time.Time

	// errChan receives any error encountered during reorganization
	errChan chan error
}

// resetBlocks encapsulates the data needed for a processor reset operation.
type resetBlocks struct {
	// blockHeader represents the new block header to reset to
	blockHeader *model.BlockHeader

	// moveBackBlocks contains blocks that need to be removed during reset
	moveBackBlocks []*model.Block

	// moveForwardBlocks contains blocks that need to be added during reset
	moveForwardBlocks []*model.Block

	// responseCh receives the reset operation response
	responseCh chan ResetResponse

	// useFastForwardReset indicates whether to use fast-forward reset (coinbase-only UTXO processing) for checkpoint-trusted blocks
	useFastForwardReset bool

	// postProcess is an optional function to execute after the reset
	postProcess func() error
}

// ResetResponse encapsulates the response from a reset operation.
type ResetResponse struct {
	// Err contains any error encountered during the reset operation
	Err error

	// Rotated reports that this reset rotated the tx map, discarding any
	// phantom a storage error left in it before the reset started.
	Rotated bool

	// StorageFailed reports that this reset hit a disk tx map storage error
	// itself: its rotation failed, or after the rotation its reload raised a
	// new reset request or had a map error joined into its failure.
	StorageFailed bool
}

// PrecomputedMiningData holds pre-computed data for mining candidate generation.
// Updated in real-time by the subtree processor's main goroutine.
// Read atomically by GetMiningCandidate without synchronization.
// Derived values (fees, tx count, merkle proof, etc.) are computed by the caller
// from Subtrees, to keep the subtree processor's hot path lightweight.
type PrecomputedMiningData struct {
	// Block identification
	PreviousHeader *model.BlockHeader // Previous block header (use PreviousHeader.Hash() for the hash)

	// Subtrees snapshot for lock-free access
	Subtrees []*subtreepkg.Subtree

	// Metadata
	UpdatedAt time.Time

	// Flag for incomplete subtree case
	IsFromIncomplete bool // True if based on incomplete subtree (no completed subtrees)
}

// RemainderTransactionParams groups parameters for processRemainderTransactionsAndDequeue
// to comply with SonarQube's parameter count recommendations.
type RemainderTransactionParams struct {
	Block             *model.Block
	ChainedSubtrees   []*subtreepkg.Subtree
	CurrentSubtree    *subtreepkg.Subtree
	TransactionMap    *SortedHashSet
	LosingTxHashesMap txmap.TxMap
	// ConflictingHashes is the transient set of every tx hash flagged
	// Conflicting=true by the cascade that triggered this drain (immediate
	// losers + every descendant returned by MarkConflictingRecursively).
	// Scoped to a single drain — the dequeue filter checks self-hash and
	// every TxInpoints.ParentTxHashes entry, then the set is discarded.
	ConflictingHashes map[chainhash.Hash]struct{}
	CurrentTxMap      TxInpointsMap
	SkipDequeue       bool
	SkipNotification  bool
}

// SubtreeProcessor manages the processing of transaction subtrees and block assembly.
// It serves as the core component for organizing transactions into efficient structures
// for block creation. The processor maintains the current blockchain state, manages
// transaction queues, and coordinates with the block assembler to create valid block templates.
//
// Key responsibilities include:
//   - Organizing transactions into hierarchical subtrees
//   - Processing newly arrived transactions
//   - Handling chain reorganizations
//   - Managing transaction conflicts
//   - Optimizing subtree sizes based on transaction volume
//   - Providing transaction sets for block candidates

type SubtreeProcessor struct {
	// settings contains the configuration parameters for the processor
	settings *settings.Settings

	// txEra is the range of validated heights admitted to the template; nil admits all.
	// droppedTxs holds the transactions kept out, so their descendants are kept out too.
	// See tx_era.go.
	txEra        atomic.Pointer[txEra]
	droppedMu    sync.Mutex
	droppedTxs   map[chainhash.Hash]struct{}
	droppedCount atomic.Int64

	// strandedHeld is the held-back transactions a move-back dropped because their parent was not
	// emitted, kept for the reorg that marks them. Guarded by droppedMu.
	strandedHeld []chainhash.Hash

	// The running cap (running_cap.go). laneCap is the newest cap read for a block the pool has sat
	// on, nil at off and before the first read; laneCapRead reads it from the blockchain service, in
	// the background (capReading, capReadWG), for capNextRead, and capGen discards a read that a
	// reorg or reset has overtaken; capMu orders a publish against a reorg's or reset's clear.
	// capRoots is what the last block walk found over the cap, ready once its move committed;
	// capRoots and capRootsReady are processor goroutine only.
	// capDropped holds the hashes the cap dropped, and capPendingLock how many of them are not
	// locked yet, both guarded by droppedMu.
	laneCap         atomic.Pointer[laneCapView]
	laneCapRead     func(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error)
	capNextRead     atomic.Pointer[capReadRequest]
	capReading      atomic.Bool
	capReadWG       sync.WaitGroup
	capMu           sync.Mutex
	capGen          atomic.Uint64
	capRoots        []chainhash.Hash
	capRootsReady   bool
	capDropped      map[chainhash.Hash]capDrop
	capDroppedCount atomic.Int64
	// capReadmitFrom holds the hashes whose dropped children readmitCapDrops should look at since it
	// last ran (noteCapReadmitLocked), with the height of the block that mined one, else 0 to ask the
	// store or the lane index. Guarded by droppedMu.
	capReadmitFrom map[chainhash.Hash]uint32
	// capUnlockPending holds transactions re-admission put back in the pool whose unlock failed, for
	// the next block's re-admission to retry. Guarded by droppedMu.
	capUnlockPending []chainhash.Hash
	// capUndoNext holds, at lanes, transactions a failed lock may have locked that stay in the pool;
	// the next block's re-admission unlocks them (undoCapLock). Guarded by droppedMu.
	capUndoNext []chainhash.Hash
	// capMoveMined is block assembly's last moves at lanes, oldest first, for the cap's judge while the
	// lane index does not hold their rows (capMove).
	capMoveMined atomic.Pointer[[]capMove]

	// capMoveGen is odd while capMoveMined is being replaced, and changes with each replacement, so the
	// cap's judge can tell a record and block it read together from two of different moments.
	capMoveGen atomic.Uint64

	// capCatchUpForgotten is what the running cap forgot for each block a catch-up has moved onto, for
	// its rollback to put back, newest last.
	capCatchUpForgotten []*capForgotten
	// capDropSeq counts the hashes ever added to the dropped set, so the dequeue loop can tell whether
	// a round recorded one (refuseChildrenOfCapDrops)
	capDropSeq atomic.Uint64
	// capLockFailedSeq is one more than capDropSeq when lockPendingCapDrops last failed, zero when it
	// did not, and capLockFailedAt when it failed (nanoseconds since capLockClock), so the dequeue loop retries a
	// failure on a new drop or after capLockRetryAfter (retryPendingCapDrops)
	capLockFailedSeq atomic.Uint64
	capLockFailedAt  atomic.Int64
	// capLockRetryAfter is how long the dequeue loop waits to retry a failed lock with no new drop;
	// zero is capLockRetryInterval. Tests set it.
	capLockRetryAfter time.Duration
	// capRoundSem (capRound) orders an intake hold against a dequeue round's last check and insertion:
	// the round holds it from refuseChildrenOfCapDrops until its transactions are in subtrees, so a
	// hold recorded meanwhile waits, under its request's deadline, and a child the round admitted
	// entered before the hold
	capRoundSem  *semaphore.Weighted
	capRoundOnce sync.Once
	// capRoundHook, when set by a test, runs while a dequeue round holds capRoundMu: once after it
	// takes it, and again, released true, just before it lets it go
	capRoundHook func(released bool)
	// capDrainFilteredHook, when set by a test, runs in a block-movement drain after its filters
	// and before it takes the round lock
	capDrainFilteredHook func()
	capPendingLock       int

	// recentMined holds the transaction sets of the blocks block assembly moved forward onto
	// in the last blockassembly_minedTxSetRetention, so a late hand-off of a transaction one
	// of them mined stays out. See recent_mined_sets.go.
	recentMined recentMinedSets
	// drainingBlockSet is the transaction set of the block whose drain is running, which the
	// drain checks itself, so filterRecentlyMined skips it. Processor goroutine only.
	drainingBlockSet *SortedHashSet

	// currentItemsPerFile specifies the maximum number of items per subtree file
	currentItemsPerFile atomic.Int32

	// blockStartTime tracks when the current block started
	blockStartTime time.Time

	// subtreesInBlock tracks number of subtrees created in current block
	subtreesInBlock int

	// blockMaxSizeResizedInBlock is set while the current block's subtrees are resized for
	// blockmaxsize. Their node counts and per-subtree interval describe the forced size, not
	// the load, so they are kept out of dynamic sizing until the block is finalized. Owned by
	// the processor goroutine.
	blockMaxSizeResizedInBlock bool

	// blockMaxSizeResizes counts blockmaxsize resize attempts, so checkBlockMaxSize can tell
	// whether a check did any work. Owned by the processor goroutine.
	blockMaxSizeResizes uint64

	// blockMaxSizeCheckPending asks the processor loop to run enforceBlockMaxSize on its
	// next iteration, even when the queue is empty. Set after block, reorg and reset
	// handling, after a rechain and after loading unmined txs.
	blockMaxSizeCheckPending atomic.Bool

	// blockMaxSizeStuckLogged is set once enforceBlockMaxSize has logged that the first
	// tx alone exceeds blockmaxsize, to avoid logging on every loop iteration.
	blockMaxSizeStuckLogged bool

	// retiredSubtrees are mmap-backed subtrees replaced by a blockmaxsize resize, a
	// removal, a block's subtree reset or a reorg's move-back. Storage workers or
	// retries may still read them, and a failed block movement puts its input subtrees
	// back, so they are closed when the block or move-back step commits, on reset or on
	// Stop instead of immediately. Owned by the processor goroutine.
	retiredSubtrees []*subtreepkg.Subtree

	// retainedSubtrees, when set, lists subtrees that something outside the processor
	// still reads: cached mining jobs and storage not yet finished. closeRetiredSubtrees
	// keeps them mapped. It runs on the processor goroutine and must be safe to call
	// while the owner changes what it holds.
	retainedSubtrees func() []*subtreepkg.Subtree

	// storagePins holds the subtrees sent to storage from the send until the store's work
	// has ended: the request waits in newSubtreeChan and the storage queue, where a block
	// or reset can retire the subtree, and the worker then serializes it and the completion
	// callback walks its nodes.
	storagePins SubtreePins

	// catchUpRollbackSubtrees are the chained and current subtrees from before a
	// catch-up, which its rollback puts back if any block fails. closeRetiredSubtrees
	// keeps them mapped until the catch-up ends, while it closes each block's
	// replaced subtrees at that block's commit. Owned by the processor goroutine.
	catchUpRollbackSubtrees []*subtreepkg.Subtree

	// blockIntervals tracks recent intervals per subtree in previous blocks
	blockIntervals []time.Duration

	// maxBlockSamples is the number of block samples to keep for averaging
	maxBlockSamples int

	// subtreeNodeCounts tracks the actual node count in recent subtrees using a ring buffer
	// With ~10 min blocks, 18 samples = ~3 hours of history for good stability
	subtreeNodeCounts     *ring.Ring
	subtreeNodeCountsSize int // Size of the ring buffer

	// getSubtreesChan handles requests to retrieve current subtrees
	getSubtreesChan chan chan []*subtreepkg.Subtree

	// getIncompleteSubtreeDataChan handles on-demand requests for incomplete subtree mining data
	getIncompleteSubtreeDataChan chan chan *PrecomputedMiningData

	// getSubtreeHashesChan handles requests to retrieve current subtree hashes
	getSubtreeHashesChan chan chan []chainhash.Hash

	// getTransactionHashesChan handles requests to retrieve transaction hashes
	getTransactionHashesChan chan chan []chainhash.Hash

	// moveForwardBlockChan receives requests to process new blocks
	moveForwardBlockChan chan moveBlockRequest

	// reorgBlockChan handles blockchain reorganization requests
	reorgBlockChan chan reorgBlocksRequest

	// progressHook, when set, is called at each step of a MoveForwardBlock or
	// Reorg round trip that proves the work is still advancing. See
	// SetProgressHook. Atomic because it is installed by the owner after
	// construction and read from the processor goroutine.
	progressHook atomic.Pointer[func()]

	// fastPathOutcome, when set, is told each time a fork reorg's in-place fast path applies or
	// declines, with the decline reason. Nil in production. Tests set it on their own processor:
	// tests that run in parallel cannot tell their reorgs apart on the package-level counters.
	fastPathOutcome atomic.Pointer[func(applied bool, reason string)]

	// resetCh handles requests to reset the processor state
	resetCh chan *resetBlocks

	// reconcileCoinbasesCh handles requests to create canonical coinbase UTXOs
	// for a set of gap blocks, without touching any other in-memory state
	reconcileCoinbasesCh chan reconcileCoinbasesMsg

	// removeTxCh receives transactions to be removed
	removeTxCh chan chainhash.Hash

	// lengthCh receives requests for the current length of the processor
	lengthCh chan chan int

	// templateEmptyCh receives NothingToReload's requests
	templateEmptyCh chan chan bool

	// checkSubtreeProcessorCh is used to check the subtree processor state
	checkSubtreeProcessorCh chan chan error

	// newSubtreeChan receives notifications about new subtrees
	newSubtreeChan chan NewSubtreeRequest

	// supersedeFlag is shared by the store requests made since the last reset; see supersedeStoreRequests
	supersedeFlag atomic.Pointer[atomic.Bool]

	// chainedSubtrees stores the ordered list of completed subtrees
	// chainedSubtreesMu protects chainedSubtrees from races between Stop() and retireChainedSubtrees()
	chainedSubtrees   []*subtreepkg.Subtree
	chainedSubtreesMu sync.Mutex

	// chainedSubtreeCount tracks the number of chained subtrees atomically
	chainedSubtreeCount atomic.Int32

	// chainedSubtreesTotalSize tracks the total size in bytes of chained subtrees atomically
	// This allows safe concurrent access without channel-based synchronization
	chainedSubtreesTotalSize atomic.Uint64

	// currentSubtree represents the subtree currently being built
	// Uses atomic.Pointer for safe concurrent access from external callers (e.g., gRPC handlers)
	currentSubtree atomic.Pointer[subtreepkg.Subtree]

	// currentBlockHeader stores the current block header being processed (atomic for thread-safe access)
	currentBlockHeader atomic.Pointer[model.BlockHeader]

	// txCount tracks the total number of transactions processed
	txCount atomic.Uint64
	// heldTransferMu keeps heldBase from reading while a transaction moves between
	// the pool and the running cap's dropped set.
	heldTransferMu sync.RWMutex
	// heldTransferHook runs at a transfer's overlapping count in tests only.
	heldTransferHook func()
	// heldReadHook runs while heldBase holds the transfer lock in tests only.
	heldReadHook func()
	// readmitPlaceHook runs after re-admission places each transaction, in tests only.
	readmitPlaceHook func()

	// unminedLoading counts the loads and reloads of the unmined transactions in progress. While it
	// is positive the held count reads at least the in-memory limit; see SetUnminedLoading.
	unminedLoading atomic.Int32

	// queue manages the transaction processing queue
	queue *LockFreeQueue

	// currentTxMap tracks transactions currently held in the subtree processor
	currentTxMap TxInpointsMap

	// deletedTxs stores transaction parent info for recently deleted transactions
	// This provides a backup/fallback for Server when transactions are deleted during async storage
	deletedTxs *txmap.SyncedMap[chainhash.Hash, DeletedTx]

	// laneKeeper receives the lane bitmaps of each subtree the processor chains, at
	// utxostore_laneMigration shadow (lane_bitmaps.go). Nil at off: no position is recorded.
	laneKeeper LaneBitmapsKeeper

	// laneFill holds the lane positions recorded for the members of the open subtree.
	laneFill laneFill

	// laneSpare holds the emptied per-lane lists of the last sealed record, for the next record.
	laneSpare *[lane.MaxLane + 1][]uint64

	// laneUnbuilt holds the chained subtrees whose lane bitmaps could not be built from the pool.
	laneUnbuilt map[chainhash.Hash]struct{}

	// removeMap tracks transactions marked for removal
	removeMap txmap.TxMap

	// reverseCascadedConflictingSet is populated by reorgBlocks during its
	// moveBack loop: every tx whose Conflicting flag ReverseProcessConflicting
	// flipped to true (demoted txs + their unmined descendants) is added
	// here. The subsequent moveForward calls' processConflictingTransactions
	// surfaces this set as the per-block conflictingSet when the filter
	// short-circuits ProcessConflicting, so the in-memory rebuild evicts the
	// reverse-cascade losers from the next mining candidate.
	// Reset at the start of every reorgBlocks call. Not safe for concurrent
	// reorgs — reorgBlocks runs serialised on stp.reorgBlockChan.
	reverseCascadedConflictingSet map[chainhash.Hash]struct{}

	// parallelReorgDrain is set while a fork reorg or a catch-up runs: its queue drains then run on every
	// core when no conflict is in play (dequeueDuringReorg). Only the processor goroutine touches it.
	parallelReorgDrain bool

	// reorgDrainFailed is set when a parallel drain of dequeueDuringReorg failed, with what it took off
	// the queue in no subtree; a catch-up then requests a reset. Only the processor goroutine touches it.
	reorgDrainFailed bool

	// blockchainClient provides access to blockchain data
	blockchainClient blockchain.ClientI

	// pendingInvalidations collects blocks whose conflict resolution asked to
	// demote a transaction confirmed on that block's own ancestry. Such a block
	// is an ancestor double spend and should never have been accepted; the
	// demotion is refused so UTXO state stays consistent with the honest chain,
	// and the block hash is parked here for BlockAssembler to invalidate AFTER
	// block movement completes. Invalidating inline would re-enter the
	// blockchain service while this processor still holds movement state.
	pendingInvalidationsMu sync.Mutex
	pendingInvalidations   []chainhash.Hash

	// prepared is the transaction map being built for a block that is still being
	// validated (PrepareBlock), for moveForwardBlock to take once the block is added.
	preparedMu sync.Mutex
	prepared   *preparedTxMap

	// preparedFork holds the sets of the blocks that would win a one-back fork reorg (a
	// competitor of the tip, and the competitor with its child), guarded by preparedMu
	preparedFork []*forkPrepared
	// forkBinding has an entry for each block hash with a bind of another subtree list running: the
	// candidate to bind next, or nil. Guarded by preparedMu.
	forkBinding map[chainhash.Hash]*forkHint
	// forkGen counts the competitors that started in the slot, so a bind that ends after another
	// competitor replaced it does not take it back. Guarded by preparedMu.
	forkGen uint64
	// forkBindCancel ends the binds running for the slot as it is: called when another competitor
	// replaces the slot or the slot is let go, nil when no bind holds a context. Guarded by preparedMu.
	forkBindCtx    context.Context
	forkBindCancel context.CancelFunc

	// retiredFork holds discarded sets until a later GC sample includes their allocation.
	retiredFork []*retiredForkSet
	// retiredForkSeq orders retirements across the reorg's take and admission; guarded by preparedMu.
	retiredForkSeq uint64
	// forkReserved is what the fork builds past their memory gate are about to allocate, and
	// reorgReserved what the reorg past its gate is: each gate charges the other's, as both sample the
	// same heap. Guarded by preparedMu.
	forkReserved  uint64
	reorgReserved uint64

	// subtreeStore provides persistent storage for subtrees
	subtreeStore blob.Store

	// utxoStore manages UTXO set storage
	utxoStore utxostore.Store

	// logger handles logging operations
	logger ulogger.Logger

	// stats tracks operational statistics
	stats *gocore.Stat

	// currentRunningState tracks the processor's operational state
	currentRunningState atomic.Value

	// announcementTicker periodically triggers currentSubtree announcements
	announcementTicker *time.Ticker

	cancelPtr atomic.Pointer[cancelHolder]

	// processorCtx holds the processor goroutine's lifecycle context, stored so
	// that paths sending on newSubtreeChan from outside the Start() select loop
	// (e.g. processCompleteSubtree) can abort the send when the processor is
	// shutting down instead of blocking forever on a stalled or exited listener.
	// nil until Start() runs; processorContext() falls back to context.Background().
	processorCtx atomic.Pointer[context.Context]

	// stopOnce ensures Stop() is only executed once
	stopOnce sync.Once

	// startOnce ensures the processing goroutine is only started once
	startOnce sync.Once

	// stopped indicates the worker goroutine has exited. Set on EVERY exit
	// path - clean context cancellation, panic recovery, and fall-through -
	// by the deferred close in Start, so it answers "is there still a
	// consumer" and not merely "was shutdown requested". ConsumerExited
	// exposes it for exactly that question.
	stopped atomic.Bool

	// stopWaitTimeout bounds how long Stop waits for the goroutine to exit;
	// zero means defaultStopWaitTimeout. Tests shorten it.
	stopWaitTimeout time.Duration

	// precomputedMiningData holds pre-computed data for mining candidate generation.
	// Updated by the main goroutine, read atomically by GetMiningCandidate.
	precomputedMiningData atomic.Pointer[PrecomputedMiningData]

	// drainingAfterBlock is set while handleMoveForwardRequest runs the work
	// it deferred past its response (see deferredBlockDrain). The processing
	// goroutine is busy for that time, so requests that would wait on it,
	// such as GetIncompleteSubtreeMiningData, answer at once instead.
	drainingAfterBlock atomic.Bool

	// afterBlockMiningData is the incomplete-subtree copy taken just before
	// handleMoveForwardRequest responds, served by
	// GetIncompleteSubtreeMiningData while drainingAfterBlock is set (nil
	// when there was nothing to copy).
	afterBlockMiningData atomic.Pointer[afterBlockSnapshot]

	// drainResetRequested is set when the work deferred past a
	// MoveForwardBlock response fails; see TakeDrainResetRequested.
	drainResetRequested atomic.Bool

	// pendingReorgDrain is the queue drain a fork reorg that took the in-place fast path left for after
	// its response (reorg_deferred_drain.go). reorgBlocks sets it when the reorg succeeded; the dispatcher
	// runs and clears it. Only the processor goroutine touches it.
	pendingReorgDrain *deferredBlockDrain

	// mmapDir, when non-empty, enables mmap-backed subtree Nodes.
	mmapDir string

	// txMapDirs, when non-empty, enables disk-backed DiskTxMap across these directories.
	txMapDirs []string

	// storedSet, when set, makes every mining template stop at the first chained subtree whose
	// root is not in it (blockassembly_storedPrefixTemplate). Nil publishes the whole chain.
	storedSet *StoredSet

	// storeQueue, when set, takes every store request instead of newSubtreeChan, so that no send
	// blocks the processor (blockassembly_storedPrefixTemplate). Nil keeps the blocking send.
	storeQueue *StoreQueue

	// storedCut is the last result of GetPrecomputedMiningData's cut.
	storedCut atomic.Pointer[storedCut]

	// prefixWatch is the state of maintainStoredPrefix. Owned by the processor goroutine.
	prefixWatch storedPrefixWatch

	// txMetaEvictor publishes txmeta DELETEs for txs this processor's conflict
	// processing marks conflicting. Nil when the txmeta topic is not configured.
	txMetaEvictor *TxMetaEvictor

	// diskTxMap is the ACTIVE disk-backed tx map (non-nil when txMapDirs is set).
	// It is the half currently installed as currentTxMap, and therefore the one
	// UpdateSubtreeIndex bookkeeping must address.
	diskTxMap *DiskTxMap

	// subtreeIndexesPredicted is set while AddNodesDirectly appends txs whose
	// DiskTxMap entries already carry their subtree index.
	subtreeIndexesPredicted atomic.Bool

	// reorgForwardTxMapSubtrees lists the subtrees behind each moveForward block's transaction map.
	// It is non-nil only while reorgBlocks moves its forward blocks, so no other block move records
	// anything. Only the processor goroutine touches it.
	reorgForwardTxMapSubtrees []chainhash.Hash

	// reorgTipSeenAt is when the block-announcement pass behind the running Reorg request started,
	// zero when the request did not say. The processor loop sets it around reorgBlocks
	// and only the processor goroutine reads it.
	reorgTipSeenAt time.Time

	// reorgPendingD1 is the transactions a fork reorg moved back that the fast path flagged mined and
	// has not put in the installed subtrees yet: the ones only the lost block had and the pending set
	// did not. reset() sweeps them next to the installed subtrees, and clears it once it has. Only the
	// processor goroutine touches it.
	reorgPendingD1 []chainhash.Hash

	// diskTxMapShadow is the inactive half of the double-buffered disk-backed
	// currentTxMap, mirroring currentTxMapShadow for the in-memory path. It is
	// always empty while inactive: resetSubtreeState swaps it in, and the commit
	// point (clearCurrentTxMapShadow) empties the half that was just retired.
	//
	// The double buffer is load-bearing, not an optimisation. moveForwardBlock
	// captures currentTxMap, calls resetSubtreeState, and only afterwards reads
	// the captured map in processRemainderTxHashes. Clearing the active map in
	// place at reset time — as this path used to do — empties the very object
	// the caller captured, so every lookup misses and moveForwardBlock fails with
	// "error getting node txInpoints from currentTxMap".
	diskTxMapShadow *DiskTxMap

	// diskTxMapAnchor is the disk map a reorg step displaced at its
	// resetSubtreeState and still reads its remainder from. Keeping it here,
	// rather than in diskTxMapRetired, keeps it in the flush and error checks
	// before the step's commit. On a fork reorg it is released at that commit,
	// so each step's source map is closed once the step has moved its entries
	// out. A catch-up pins it for the whole catch-up (catchUpRollbackPinned),
	// because its rollback puts that map back after any later block fails.
	diskTxMapAnchor *DiskTxMap

	// catchUpRollbackPinned is set while reorgBlocks' forward-only catch-up
	// branch runs. Its rollback puts back the tx map and subtrees from before
	// the catch-up, so until it ends the anchor map is kept past each block's
	// commit, and catchUpRollbackSubtrees keeps those subtrees mapped. Only
	// mutated by the single Start() goroutine.
	catchUpRollbackPinned bool

	// diskTxMapRetired holds disk maps displaced by the fresh-allocation path
	// (multi-block reorgs, where disableCurrentTxMapPool forbids the swap because
	// a captured map must stay unchanged for a failed step or catch-up to put back).
	// Unlike in-memory maps these own log directories, so they cannot simply
	// be dropped for the GC — reorgBlocks closes them once the reorg commits or
	// rolls back and the surviving map is known.
	diskTxMapRetired []*DiskTxMap

	// diskTxMapResetRequested is set by requestReset when a post-commit disk
	// tx map storage error is observed: the write is already applied (its
	// caller cannot roll back), but the index may now claim entries whose
	// inpoints never reached disk (a "phantom"), so the map is no longer
	// trustworthy. BlockAssembler polls TakeResetRequested and, on true,
	// requests a full reset, which reloads from the UTXO store - the source
	// of truth - curing the phantom. Take-once (via TakeResetRequested) and
	// idempotent while set, so a run of post-commit errors queues at most one
	// reset rather than storming.
	diskTxMapResetRequested atomic.Bool

	// lastResetStorageFailed and lastResetRotated record the storage outcome
	// of the reset running now, for runReset to return with it (see reset).
	lastResetStorageFailed atomic.Bool
	lastResetRotated       atomic.Bool

	// failedForkReorgNeedsReset is set when a fork reorg (any reorgBlocks call
	// other than the forward-only catch-up) fails or panics, and cleared only
	// by a reset that gets past its tx map rotation. While it is set, Reorg and
	// MoveForwardBlock are refused with a ResetRequiredError. A failed fork
	// reorg leaves the subtrees and tx map of its last completed step, which
	// already hold the moved-back transactions. On a failure, though not on a
	// panic, the header is put back to the losing tip. A reorg or move-forward run on a failed reorg's
	// state is unsafe (on the old whole-reorg rollback it dropped the moved-back
	// transactions from block assembly without marking them unmined), so only
	// a reset may run on it, and no mining data is served
	// from it (a candidate on the losing tip would mine its transactions
	// twice). The forward-only catch-up branch never sets it: its rollback is
	// complete and block assembly does not reset after it.
	failedForkReorgNeedsReset atomic.Bool

	// currentTxMapShadow is the inactive half of a double-buffered currentTxMap
	// used to avoid per-block 4096-shard SyncedMap allocations in
	// resetSubtreeState. nil when diskTxMap is in use — that path double-buffers
	// with diskTxMapShadow instead.
	currentTxMapShadow *SplitTxInpointsMap

	// splitMapBuckets is the bucket count used for the in-memory
	// SplitTxInpointsMap, plumbed from BlockAssembly.SplitMapBuckets at
	// constructor time. Retained so the fresh-allocation fallback path
	// (used during multi-block reorgs, see disableCurrentTxMapPool) can
	// build new maps of the same shape.
	splitMapBuckets uint16

	// disableCurrentTxMapPool disables the double-buffer swap pattern for
	// currentTxMap, falling back to per-call fresh allocation. Used by
	// reorgBlocks for the duration of a multi-block reorg, so that a map a
	// step captured stays unchanged after the next step's reset: a failed
	// step puts back the map it read from, and a failed catch-up the map from
	// before the catch-up. Only mutated by the single Start()
	// goroutine; no synchronisation required.
	disableCurrentTxMapPool bool

	// disableSubtreeIndexShortcut forces locateTxInSubtrees to skip the
	// currentTxMap.SubtreeIndex shortcut and always fall back to the linear
	// scan, even when diskTxMap is active. Test-only: lets benchmarks and
	// tests compare the shortcut against the fallback on the same DiskTxMap
	// backend, isolating the algorithmic difference from backend cost. Only
	// mutated before removeTxsFromSubtrees/removeTxFromSubtrees run; no
	// synchronisation required.
	disableSubtreeIndexShortcut bool

	// clock is the source of wall time for codepaths that need a deterministic
	// substitute in tests (validFromMillis calculations). Replaced in tests.
	clock clock

	// phases times the phases of the fork reorg or reset that is running, and is nil otherwise
	// (see phaseTimer). Processor goroutine only.
	phases *phaseTimer

	// lastDequeueMillis holds the wall-clock Unix milliseconds of the most
	// recent pass through the default: dequeue branch of the Start() select
	// loop (stored at the top of that branch, before any dequeue work
	// happens). It advances once per loop iteration regardless of whether
	// the queue was empty, so LastDequeueTime() reports how long the single
	// consumer has been away from that branch - the signal that was missing
	// during the incident recorded at dequeueDuringBlockMovement's docstring
	// (35+ minutes at 558 GB RSS with queue depth alone giving no warning).
	// Seeded in NewSubtreeProcessor and again in Start() so it never reads as
	// the zero time, which would misreport "stalled since the epoch". The
	// constructor seed matters because BlockAssembly.Init starts the metrics
	// updater, and BlockAssembly.Start brings the gRPC ingest path up, both
	// before BlockAssembler.Start reaches stp.Start(ctx) -
	// loadUnminedTransactions runs in between and can take minutes, during
	// which the queue is already being filled.
	lastDequeueMillis atomic.Int64

	// consumerStarted records whether Start has launched the consumer. It is
	// set by Start itself, immediately before the goroutine is spawned, so a
	// true reading means "the consumer exists" rather than "the select loop has
	// executed" - which is the distinction that matters here, because the
	// dequeue timestamp is re-seeded in the same breath and so already reads
	// fresh from that moment on.
	//
	// It exists so the stall signal can tell "the consumer is wedged" from "the
	// consumer does not exist yet": BlockAssembly.Init starts the metrics
	// updater and BlockAssembly.Start brings gRPC ingest up, both before
	// BlockAssembler.Start reaches stp.Start(ctx), with loadUnminedTransactions
	// in between. On a busy node that reload takes minutes while AddTx is
	// already enqueueing, so a non-empty queue and a stale dequeue timestamp is
	// the ordinary startup path, not a fault. Without this the signal reports
	// every restart as an unbounded-growth incident.
	consumerStarted atomic.Bool

	// deferredMarkOff holds the transactions a reorg left unmarked because the lane index could not
	// judge them, until block assembly takes them for its recheck (TakeDeferredMarkOffs).
	deferredMarkOffMu sync.Mutex
	deferredMarkOff   []chainhash.Hash
}

type State uint32

// create state strings for the processor
var (
	// StateStarting indicates the processor is starting up
	StateStarting State = 0

	// StateRunning indicates the processor is actively processing
	StateRunning State = 1

	// StateDequeue indicates the processor is dequeuing transactions
	StateDequeue State = 2

	// StateGetSubtrees indicates the processor is retrieving subtrees
	StateGetSubtrees State = 3

	// StateGetSubtreeHashes indicates the processor is retrieving subtree hashes
	StateGetSubtreeHashes State = 4

	// StateGetTransactionHashes indicates the processor is retrieving transaction hashes
	StateGetTransactionHashes State = 5

	// StateReorg indicates the processor is reorganizing blocks
	StateReorg State = 6

	// StateMoveForwardBlock indicates the processor is moving forward a block
	StateMoveForwardBlock State = 7

	// StateResetBlocks indicates the processor is resetting blocks
	StateResetBlocks State = 8

	// StateRemoveTx indicates the processor is removing transactions
	StateRemoveTx State = 9

	// StateCheckSubtreeProcessor indicates the processor is checking its state
	StateCheckSubtreeProcessor State = 11

	// StateReconcileCoinbases indicates the processor is creating canonical
	// coinbase UTXOs to repair a detected coinbase divergence
	StateReconcileCoinbases State = 12
)

var StateStrings = map[State]string{
	StateStarting:              "starting",
	StateRunning:               "running",
	StateDequeue:               "dequeue",
	StateGetSubtrees:           "getSubtrees",
	StateGetSubtreeHashes:      "getSubtreeHashes",
	StateGetTransactionHashes:  "getTransactionHashes",
	StateReorg:                 "reorg",
	StateMoveForwardBlock:      "moveForwardBlock",
	StateResetBlocks:           "resetBlocks",
	StateRemoveTx:              "removeTx",
	StateCheckSubtreeProcessor: "checkSubtreeProcessor",
	StateReconcileCoinbases:    "reconcileCoinbases",
}

var (
	// ExpectedNumberOfSubtrees defines the expected number of subtrees in a block.
	// This is calculated based on a subtree being created approximately every second,
	// and is used for initial capacity allocation to optimize memory usage.
	ExpectedNumberOfSubtrees = 1024

	// resetSweepChunkSize is how many assembly transactions reset marks as not on
	// the longest chain in one store call. A variable so tests can force several.
	resetSweepChunkSize = 1_000_000
)

// NewSubtreeProcessor creates and initializes a new SubtreeProcessor instance.
//
// Parameters:
//   - ctx: Context for cancellation
//   - logger: Logger instance for recording operations
//   - tSettings: Teranode settings configuration
//   - subtreeStore: Storage for subtrees
//   - utxoStore: Storage for UTXOs
//   - newSubtreeChan: Channel for new subtree notifications
//   - options: Optional configuration functions
//
// Returns:
//   - *SubtreeProcessor: Initialized subtree processor
//   - error: Any error encountered during initialization
func NewSubtreeProcessor(_ context.Context, logger ulogger.Logger, tSettings *settings.Settings, subtreeStore blob.Store,
	blockchainClient blockchain.ClientI, utxoStore utxostore.Store, newSubtreeChan chan NewSubtreeRequest, options ...Options) (*SubtreeProcessor, error) {
	initPrometheusMetrics()

	// Validate subtree announcement interval
	if tSettings.BlockAssembly.SubtreeAnnouncementInterval <= 0 {
		return nil, errors.NewInvalidArgumentError("SubtreeAnnouncementInterval must be greater than 0", nil)
	}

	initialItemsPerFile := tSettings.BlockAssembly.InitialMerkleItemsPerSubtree

	firstSubtree, err := subtreepkg.NewTreeByLeafCount(initialItemsPerFile)
	if err != nil {
		return nil, errors.NewInvalidArgumentError("error creating first subtree", err)
	}

	// We add a placeholder for the coinbase tx because we know this is the first subtree in the chain
	if err = firstSubtree.AddCoinbaseNode(); err != nil {
		return nil, errors.NewInvalidArgumentError("error adding coinbase placeholder to first subtree", err)
	}

	maxQueueItems := normalizeMaxQueueItems(logger, tSettings.BlockAssembly.MaxQueueItems, tSettings.BlockAssembly.SendBatchSize)
	maxTransactionsInMemory := normalizeMaxTransactionsInMemory(logger, tSettings.BlockAssembly.MaxTransactionsInMemory, tSettings.BlockAssembly.SendBatchSize)
	queue := NewLockFreeQueueWithLimit(maxQueueItems)

	// Calculate subtree sample size based on expected block time
	// With ~10 min blocks, 18 samples = ~3 hours of history
	// This provides good stability without excessive memory usage
	// - Long enough to smooth out temporary fluctuations
	// - Short enough to adapt to genuine load changes (e.g., day/night cycles)
	// - Small memory footprint (18 * sizeof(int) = 144 bytes)
	const subtreeSampleSize = 18

	// Validate and clamp the SplitMapBuckets setting. Out-of-range values
	// (zero/negative or larger than uint16) would otherwise wrap silently
	// when cast to uint16.
	splitBucketsCfg := tSettings.BlockAssembly.SplitMapBuckets

	warnMinedSetRetentionOff(logger, tSettings)

	var splitBuckets uint16

	switch {
	case splitBucketsCfg <= 0:
		splitBuckets = splitMapBuckets
	case splitBucketsCfg > splitMapBucketsMax:
		logger.Warnf("BlockAssembly.SplitMapBuckets=%d exceeds max %d; clamping to %d", splitBucketsCfg, splitMapBucketsMax, splitMapBucketsMax)
		splitBuckets = splitMapBucketsMax
	default:
		splitBuckets = uint16(splitBucketsCfg)
	}

	stp := &SubtreeProcessor{
		settings:                     tSettings,
		blockStartTime:               time.Time{},
		subtreesInBlock:              0,
		blockIntervals:               make([]time.Duration, 0, 10),
		maxBlockSamples:              10,
		subtreeNodeCounts:            ring.New(subtreeSampleSize),
		subtreeNodeCountsSize:        subtreeSampleSize,
		getSubtreesChan:              make(chan chan []*subtreepkg.Subtree),
		getIncompleteSubtreeDataChan: make(chan chan *PrecomputedMiningData),
		getSubtreeHashesChan:         make(chan chan []chainhash.Hash),
		getTransactionHashesChan:     make(chan chan []chainhash.Hash),
		moveForwardBlockChan:         make(chan moveBlockRequest),
		reorgBlockChan:               make(chan reorgBlocksRequest),
		resetCh:                      make(chan *resetBlocks),
		reconcileCoinbasesCh:         make(chan reconcileCoinbasesMsg),
		removeTxCh:                   make(chan chainhash.Hash, 100),
		lengthCh:                     make(chan chan int),
		templateEmptyCh:              make(chan chan bool),
		checkSubtreeProcessorCh:      make(chan chan error),
		newSubtreeChan:               newSubtreeChan,
		chainedSubtrees:              make([]*subtreepkg.Subtree, 0, ExpectedNumberOfSubtrees),
		chainedSubtreeCount:          atomic.Int32{},
		queue:                        queue,
		currentTxMap:                 NewSplitTxInpointsMap(splitBuckets),
		splitMapBuckets:              splitBuckets,
		deletedTxs:                   txmap.NewSyncedMap[chainhash.Hash, DeletedTx](),
		removeMap:                    txmap.NewSplitSwissMap(256, 16),
		blockchainClient:             blockchainClient,
		subtreeStore:                 subtreeStore,
		utxoStore:                    utxoStore,
		logger:                       logger,
		stats:                        gocore.NewStat("subtreeProcessor").NewStat("Add", false),
		currentRunningState:          atomic.Value{},
		announcementTicker:           time.NewTicker(tSettings.BlockAssembly.SubtreeAnnouncementInterval),
		clock:                        realClock{},
	}
	stp.currentSubtree.Store(firstSubtree)
	stp.setCurrentRunningState(StateStarting)
	stp.currentItemsPerFile.Store(int32(initialItemsPerFile))

	// need to make sure first coinbase tx is counted when we start
	stp.setTxCountFromSubtrees()

	if blockchainClient != nil {
		stp.laneCapRead = blockchainClient.LaneCap
	}

	for _, opts := range options {
		opts(stp)
	}

	// lane bitmaps are built only at utxostore_laneMigration shadow
	if !stp.keepsLanePositions() {
		stp.laneKeeper = nil
	}

	stp.lastDequeueMillis.Store(stp.clock.Now().UnixMilli())

	// If mmap dir is configured, recreate first subtree with mmap backing
	if stp.mmapDir != "" {
		mmapSubtree, mmapErr := subtreepkg.NewTreeByLeafCountMmap(initialItemsPerFile, stp.mmapDir)
		if mmapErr != nil {
			logger.Warnf("mmap subtree creation failed, using heap: %v", mmapErr)
		} else {
			if coinbaseErr := mmapSubtree.AddCoinbaseNode(); coinbaseErr != nil {
				mmapSubtree.Close()
				logger.Warnf("mmap subtree coinbase failed, using heap: %v", coinbaseErr)
			} else {
				firstSubtree.Close()
				firstSubtree = mmapSubtree
				stp.currentSubtree.Store(firstSubtree)
			}
		}
	}

	// If tx map dirs are configured, replace currentTxMap with DiskTxMap.
	//
	// Both halves of the double buffer are allocated up front. If the shadow
	// cannot be created we fall back to the in-memory map rather than running
	// disk-backed with a single buffer: that configuration cannot satisfy
	// moveForwardBlock's "captured map stays readable until commit" contract,
	// and fails on the first block that carries non-coinbase transactions.
	if len(stp.txMapDirs) > 0 {
		// Left by a previous run that exited without closing its maps.
		removed, sweepErr := removeStaleDiskTxMapDirs(stp.txMapDirs)
		if len(removed) > 0 {
			logger.Infof("[SubtreeProcessor] removed %d stale disk tx map dirs left by a previous run: %v", len(removed), removed)
		}

		if sweepErr != nil {
			logger.Warnf("[SubtreeProcessor] error removing stale disk tx map dirs, their disk space stays in use: %v", sweepErr)
		}

		diskMap, diskErr := stp.newDiskTxMap("ba-txmap")
		if diskErr != nil {
			logger.Warnf("DiskTxMap creation failed, using in-memory map: %v", diskErr)
		} else {
			shadowMap, shadowErr := stp.newDiskTxMap("ba-txmap-shadow")
			if shadowErr != nil {
				_ = diskMap.Close()
				logger.Warnf("DiskTxMap shadow creation failed, using in-memory map: %v", shadowErr)
			} else {
				stp.currentTxMap = diskMap
				stp.diskTxMap = diskMap
				stp.diskTxMapShadow = shadowMap
				reportDiskMapStats(stp.diskTxMapStats())
			}
		}
	}

	// Pre-allocate the shadow half of the double-buffered currentTxMap so that
	// resetSubtreeState can swap pointers instead of allocating a fresh
	// 4096-shard SyncedMap structure on every block. Only the in-memory path
	// needs it: the disk path double-buffers with diskTxMapShadow, allocated
	// above alongside diskTxMap. This is also the fallback when either disk
	// half could not be created, which leaves diskTxMap nil.
	if stp.diskTxMap == nil {
		stp.currentTxMapShadow = NewSplitTxInpointsMap(splitBuckets)
	}

	// The in-memory limit counts what the queue holds, what has reached a subtree, and what the running
	// cap keeps dropped (heldBase).
	queue.setHeldLimit(maxTransactionsInMemory, stp.heldBase)

	// Goroutine does not start automatically - Start(ctx) must be called explicitly
	// This ensures proper initialization order and avoids race conditions during loadUnminedTransactions

	return stp, nil
}

// Start starts the main processing goroutine for the SubtreeProcessor.
// This should be called after loading unmined transactions at startup to avoid race conditions.
// For reset/reorg scenarios, the goroutine is already running and this is a no-op.
//
// Parameters:
//   - ctx: Context for controlling the processor lifecycle
func (stp *SubtreeProcessor) Start(ctx context.Context) {
	stp.startOnce.Do(func() {
		logger := stp.logger

		// Create a child context with cancel for managing the processor lifecycle
		processorCtx, cancel := context.WithCancel(ctx)
		stp.cancelPtr.Store(&cancelHolder{f: cancel})

		// Publish the lifecycle context so newSubtreeChan sends outside this
		// goroutine's select loop can honour cancellation (see processorContext).
		ctxToStore := processorCtx
		stp.processorCtx.Store(&ctxToStore)

		stp.setCurrentRunningState(StateRunning)

		// Re-seed lastDequeueMillis before the loop starts. The constructor
		// already seeded it, but that value may be minutes stale by now
		// (loadUnminedTransactions runs between the two), and staleness
		// accrued before the consumer existed must not be attributed to it.
		//
		// These two stores must stay in this order. A reader that sees
		// consumerStarted true must be guaranteed to see the re-seeded
		// timestamp, or it pairs a pre-Start timestamp with a post-Start flag
		// and reports a routine restart as a wedged consumer. Go's atomics are
		// sequentially consistent, so the guarantee holds as long as the seed
		// is stored first here and the flag is read first there - see the
		// matching note in BlockAssembly.sampleBlockAssemblerMetrics.
		stp.lastDequeueMillis.Store(stp.clock.Now().UnixMilli())
		stp.consumerStarted.Store(true)

		go func() {
			// Recover from panics (e.g., send on closed channel during shutdown).
			// Cancel the lifecycle context on EVERY exit path - clean ctx-done,
			// panic recovery, fall-through - so callers blocked on
			// processorContext().Done() (the entry-point shutdown-wedge guards
			// below) unblock fast. Without the cancel, a panicked exit left
			// stopped=true but processorContext() still live, so subsequent
			// Reorg/MoveForwardBlock/Reset/CheckSubtreeProcessor calls would
			// block forever on the request send despite the dispatcher being
			// dead. cancel() is idempotent with the one in Stop().
			defer func() {
				stp.stopped.Store(true) // Must be set on any exit so Stop() does not hang
				cancel()
				if r := recover(); r != nil {
					logger.Warnf("[SubtreeProcessor] goroutine recovered from panic: %v", r)
				}
			}()

			// The stored-prefix upkeep runs on a timer of its own; with no stored set the channel
			// is nil and the case never fires.
			var storedPrefixTick <-chan time.Time

			if stp.storedSet != nil {
				ticker := time.NewTicker(stp.prefixWatch.tickEvery)
				defer ticker.Stop()

				storedPrefixTick = ticker.C
			}

			// Phase 1: Dequeue multiple batches
			dequeueBatches := make([]*TxBatch, 0, maxBatchesPerIteration)

			for {
				select {
				case <-processorCtx.Done():
					logger.Infof("[SubtreeProcessor] context cancelled, stopping processor")
					stp.announcementTicker.Stop()
					stp.stopped.Store(true)
					return

				case getSubtreesChan := <-stp.getSubtreesChan:
					stp.setCurrentRunningState(StateGetSubtrees)

					logger.Debugf("[SubtreeProcessor] get current subtrees")

					chainedCount := stp.chainedSubtreeCount.Load()
					completeSubtrees := make([]*subtreepkg.Subtree, 0, chainedCount)
					completeSubtrees = append(completeSubtrees, stp.chainedSubtrees...)

					stp.ensureLaneBitmaps(completeSubtrees)

					// incomplete subtrees ?
					if chainedCount == 0 && stp.currentSubtree.Load().Length() > 1 {
						incompleteSubtree, err := stp.createIncompleteSubtreeCopy()
						if err != nil {
							logger.Errorf("[SubtreeProcessor] error creating incomplete subtree: %s", err.Error())
							getSubtreesChan <- nil

							stp.setCurrentRunningState(StateRunning)

							continue
						}

						completeSubtrees = append(completeSubtrees, incompleteSubtree)

						// store (and announce) new incomplete subtree to other miners
						send := NewSubtreeRequest{
							Subtree:     incompleteSubtree,
							ParentTxMap: stp.currentTxMap,
							superseded:  stp.supersedeToken(),
							DeletedTxs:  stp.deletedTxs,
							ErrChan:     make(chan error),
							Class:       StoreClassSnapshot,
							OnStorageComplete: func() {
								stp.cleanupDeletedTxs(incompleteSubtree)
							},
						}

						// Send announcement, respecting context cancellation
						if stp.sendNewSubtree(processorCtx, send) != nil {
							// Context cancelled while trying to send
							return
						}

						// Wait for a response to ensure proper synchronization.
						// This prevents race conditions when mining initial blocks and running coinbase splitter together.
						// Without this wait, getMiningCandidate creates subtrees in the background while
						// submitMiningSolution tries to setDAH on subtrees that might not yet exist.
						select {
						case <-send.ErrChan:
							// Announcement completed, reset timer
							stp.resetAnnouncementTicker()
						case <-processorCtx.Done():
							// Context cancelled while waiting for response
							return
						}
					}

					getSubtreesChan <- completeSubtrees

					logger.Debugf("[SubtreeProcessor] get current subtrees DONE")

					stp.setCurrentRunningState(StateRunning)

				case getSubtreeHashesChan := <-stp.getSubtreeHashesChan:
					stp.setCurrentRunningState(StateGetSubtreeHashes)
					logger.Debugf("[SubtreeProcessor] get current subtree hashes")
					subtreeHashes := make([]chainhash.Hash, 0, stp.chainedSubtreeCount.Load()+1)

					for _, subtree := range stp.chainedSubtrees {
						subtreeHashes = append(subtreeHashes, *subtree.RootHash())
					}

					if stp.currentSubtree.Load().Length() > 0 {
						subtreeHashes = append(subtreeHashes, *stp.currentSubtree.Load().RootHash())
					}

					getSubtreeHashesChan <- subtreeHashes
					logger.Debugf("[SubtreeProcessor] get current subtree hashes DONE")
					stp.setCurrentRunningState(StateRunning)

				case responseChan := <-stp.getIncompleteSubtreeDataChan:
					// On-demand snapshot of incomplete subtree for mining (only when requested)
					data, cancelled := stp.incompleteSubtreeMiningData(processorCtx)
					if cancelled {
						return
					}

					responseChan <- data

				case getTransactionHashesChan := <-stp.getTransactionHashesChan:
					stp.setCurrentRunningState(StateGetTransactionHashes)
					logger.Debugf("[SubtreeProcessor] get current transaction hashes")
					transactionHashes := make([]chainhash.Hash, 0, stp.currentTxMap.Length()+1)
					for _, subtree := range stp.chainedSubtrees {
						for _, node := range subtree.Nodes {
							transactionHashes = append(transactionHashes, node.Hash)
						}
					}
					if stp.currentSubtree.Load().Length() > 0 {
						for _, node := range stp.currentSubtree.Load().Nodes {
							transactionHashes = append(transactionHashes, node.Hash)
						}
					}

					getTransactionHashesChan <- transactionHashes

					logger.Debugf("[SubtreeProcessor] get current transaction hashes DONE")
					stp.setCurrentRunningState(StateRunning)

				case reorgReq := <-stp.reorgBlockChan:
					reorgSucceeded := false

					reorgReq.errChan <- stp.runHandlerWithRecover("reorgBlocks", func() error {
						stp.setCurrentRunningState(StateReorg)
						logger.Infof("[SubtreeProcessor] reorgReq subtree processor: %d, %d", len(reorgReq.moveBackBlocks), len(reorgReq.moveForwardBlocks))

						stp.reorgTipSeenAt = reorgReq.tipSeenAt
						reorgErr := stp.reorgBlocks(processorCtx, reorgReq.moveBackBlocks, reorgReq.moveForwardBlocks)
						stp.reorgTipSeenAt = time.Time{}
						if reorgErr == nil {
							// run on the next loop iteration so the caller is not held up by a resize
							stp.blockMaxSizeCheckPending.Store(true)

							// set before the response goes out, as for a block's deferred drain
							stp.announceDeferredReorgDrain()

							reorgSucceeded = true
						}

						logger.Infof("[SubtreeProcessor] reorgReq subtree processor DONE: %d, %d", len(reorgReq.moveBackBlocks), len(reorgReq.moveForwardBlocks))
						return reorgErr
					})

					if reorgSucceeded {
						stp.runDeferredReorgDrain(processorCtx)
						stp.applyRunningCap(processorCtx)
					}

					stp.setCurrentRunningState(StateRunning)

				case moveForwardReq := <-stp.moveForwardBlockChan:
					stp.handleMoveForwardRequest(processorCtx, moveForwardReq)

				case resetBlocksMsg := <-stp.resetCh:
					resp := stp.runReset(resetBlocksMsg)
					if resp.Err == nil {
						// run on the next loop iteration so the caller is not held up by a resize
						stp.blockMaxSizeCheckPending.Store(true)
					}

					if resetBlocksMsg.responseCh != nil {
						resetBlocksMsg.responseCh <- resp
					}

					stp.setCurrentRunningState(StateRunning)

				case reconcileMsg := <-stp.reconcileCoinbasesCh:
					// Panic-safe like the reset/checkSubtreeProcessor handlers above -
					// without runHandlerWithRecover, a panic here would kill the processor
					// goroutine (recovered only by the top-level goroutine recover, which
					// just logs and exits) and leave the caller of ReconcileCoinbases
					// blocked forever on responseCh.
					reconcileErr := stp.runHandlerWithRecover("reconcileCoinbases", func() error {
						stp.setCurrentRunningState(StateReconcileCoinbases)
						return stp.reconcileCoinbases(reconcileMsg.ctx, reconcileMsg.gapBlocks)
					})

					reconcileMsg.responseCh <- reconcileErr

					stp.setCurrentRunningState(StateRunning)

				case removeTxHash := <-stp.removeTxCh:
					// remove the given transaction from the subtrees.
					// Inline panic recovery (rather than runHandlerWithRecover) because
					// there is no errChan response - the case body logs failures itself,
					// and using the shared helper would double-log on panic (helper logs
					// panic + stack, case body then logs the wrapped error).
					func() {
						defer func() {
							if r := recover(); r != nil {
								stp.logger.Errorf("[SubtreeProcessor][removeTxFromSubtrees] panic recovered: %v\n%s", r, debug.Stack())
							}
						}()
						stp.setCurrentRunningState(StateRemoveTx)
						if err := stp.removeTxFromSubtrees(processorCtx, removeTxHash); err != nil {
							stp.logger.Errorf("[SubtreeProcessor] error removing tx from subtrees: %s", err.Error())
						}

						stp.drainAndLogDiskTxMapErr("removeTx")
					}()

					stp.setCurrentRunningState(StateRunning)

				case lengthCh := <-stp.lengthCh:
					// return the length of the current subtree
					lengthCh <- stp.currentSubtree.Load().Length()

				case emptyCh := <-stp.templateEmptyCh:
					// Answered between dequeue iterations, so no dequeued batch is half placed.
					current := stp.currentSubtree.Load()
					emptyCh <- len(stp.chainedSubtrees) == 0 && (current == nil || current.Length() <= 1) && stp.droppedCount.Load() == 0

				case errCh := <-stp.checkSubtreeProcessorCh:
					errCh <- stp.runHandlerWithRecover("checkSubtreeProcessor", func() error {
						stp.setCurrentRunningState(StateCheckSubtreeProcessor)

						// checkSubtreeProcessor is a read-only diagnostic (CheckBlockAssembly
						// RPC): it never mutates committed state, so - unlike moveForwardBlock/
						// reorgBlocks - there is no desync risk in reporting a pending map
						// error as this call's own failure.
						if err := stp.checkSubtreeProcessor(); err != nil {
							return err
						}

						return stp.diskTxMapErr()
					})

					stp.setCurrentRunningState(StateRunning)

				case <-storedPrefixTick:
					stp.maintainStoredPrefix(time.Now())

				case <-stp.announcementTicker.C:
					// Periodically announce the current subtree if it has transactions.
					// Skip if the subtree is nearly full: a complete subtree is imminent and
					// a partial here would just duplicate the announcement that follows.
					currentSt := stp.currentSubtree.Load()
					if currentSt.Length() > 1 && !nearlyFullSubtree(currentSt) {
						logger.Debugf("[SubtreeProcessor] periodic announcement of current subtree with %d transactions", currentSt.Length()-1)

						incompleteSubtree, err := stp.createIncompleteSubtreeCopy()
						if err != nil {
							logger.Errorf("[SubtreeProcessor] error creating incomplete subtree for periodic announcement: %s", err.Error())
							continue
						}

						send := NewSubtreeRequest{
							Subtree:     incompleteSubtree,
							ParentTxMap: stp.currentTxMap,
							superseded:  stp.supersedeToken(),
							DeletedTxs:  stp.deletedTxs,
							ErrChan:     make(chan error),
							Class:       StoreClassSnapshot,
							OnStorageComplete: func() {
								stp.cleanupDeletedTxs(incompleteSubtree)
							},
						}

						// Send announcement, but respect context cancellation
						if stp.sendNewSubtree(processorCtx, send) != nil {
							// Context cancelled while trying to send
							return
						}

						// Wait for response, also respecting context cancellation
						select {
						case <-send.ErrChan:
							// Announcement completed
						case <-processorCtx.Done():
							// Context cancelled while waiting for response
							return
						}
					}

				default:
					// Record that the consumer passed through this branch
					// before doing any dequeue work, so a slow or wedged
					// step further down still counts as "the consumer was
					// just here" for this iteration's timestamp. One atomic
					// store per iteration; see LastDequeueTime's docstring.
					stp.lastDequeueMillis.Store(stp.clock.Now().UnixMilli())

					stp.setCurrentRunningState(StateDequeue)

					// the Load keeps the idle path to a read; Swap only runs when a check was requested
					if stp.blockMaxSizeCheckPending.Load() && stp.blockMaxSizeCheckPending.Swap(false) {
						stp.checkBlockMaxSize(processorCtx)
					}

					// Phase 1: Dequeue multiple batches
					// Reset without reallocating. Clear first: a slot left past the new length keeps its old
					// *TxBatch, and each batch links to the next, so one stale slot pins every batch queued since.
					clear(dequeueBatches)
					dequeueBatches = dequeueBatches[:0]

					// Calculate validFromMillis based on DoubleSpendWindow
					validFromMillis := int64(0)
					if stp.settings.BlockAssembly.DoubleSpendWindow > 0 {
						validFromMillis = stp.clock.Now().Add(-stp.settings.BlockAssembly.DoubleSpendWindow).UnixMilli()
					}

					for batchNum := 0; batchNum < maxBatchesPerIteration; batchNum++ {
						batch, found := stp.queue.dequeueBatch(validFromMillis)
						if !found {
							break
						}

						dequeueBatches = append(dequeueBatches, batch)
					}

					// Items taken off the queue stay counted as held until the subtree count
					// below includes them. See LockFreeQueue.heldTotal.
					dequeuedItems := int64(0)
					for _, batch := range dequeueBatches {
						dequeuedItems += int64(len(batch.nodes))
					}

					// A transaction a recently applied block mined is dropped first, so the era
					// filter below never records it as kept out.
					stp.pruneMinedSets()
					stp.filterRecentlyMined(dequeueBatches, nil)

					// Before the parallel filter: descendants are found in queue order. After
					// the count above, which settles what the queue handed out, kept or not.
					capDropSeq := stp.capDropSeq.Load()
					stp.filterTxEra(dequeueBatches)

					// The running cap's arrivals kept out above are locked at once, and the pool is
					// walked for a fork-mined one's descendants. Then the round's own children of what
					// was dropped are kept out too, before any of the round joins a subtree. A block's
					// deferred drain locks its own in applyRunningCap, right after it.
					stp.retryPendingCapDrops(processorCtx)

					unlockCapRound := stp.lockCapRound()
					stp.refuseChildrenOfCapDrops(dequeueBatches, capDropSeq)

					if len(dequeueBatches) == 0 {
						unlockCapRound()
						stp.setCurrentRunningState(StateRunning)
						// Sleep briefly to avoid busy-wait when queue is empty.
						// This prevents excessive CPU usage from goroutine scheduling overhead.
						time.Sleep(stp.settings.BlockAssembly.IdleSleepDuration)
						continue
					}

					var (
						err         error
						nrProcessed = 0
					)

					// Cache these — they are read on every single iteration
					removeMap := stp.removeMap
					mapLength := removeMap.Length()
					currentTxMap := stp.currentTxMap
					currentItemsPerFile := int(stp.currentItemsPerFile.Load())
					addedCount := uint64(0)
					currentSubtree := stp.currentSubtree.Load()

					// Check if we need to create a new subtree
					if currentSubtree == nil {
						newSubtree, err := subtreepkg.NewTreeByLeafCount(currentItemsPerFile)
						if err != nil {
							stp.logger.Errorf("[SubtreeProcessor] error creating new subtree: %s", err)
							// If we can't create a subtree, we can't process this node.
							// We should probably retry or abort, but here we skip to avoid crash.
							stp.queue.settle(dequeuedItems)
							unlockCapRound()

							continue
						}
						stp.currentSubtree.Store(newSubtree)
						currentSubtree = newSubtree

						// This is the first subtree for this block - we need a coinbase placeholder
						if err = currentSubtree.AddCoinbaseNode(); err != nil {
							stp.logger.Errorf("[SubtreeProcessor] error adding coinbase placeholder: %s", err)
							stp.queue.settle(dequeuedItems)
							unlockCapRound()

							continue
						}
						addedCount++
					}

					// A full open subtree would reject every node of this drain. Normally the node
					// that fills it rotates it, below.
					if err = stp.rotateFullOpenSubtree(stp.processorContext(), false); err != nil {
						stp.logger.Errorf("[SubtreeProcessor] error rotating a full open subtree: %s", err)
						stp.queue.settle(dequeuedItems)
						unlockCapRound()

						continue
					}

					currentSubtree = stp.currentSubtree.Load()
					capSize := subtreeLeafCount(currentSubtree)

					// Phase 2: Filter batches in parallel goroutines
					// Each goroutine marks rejected nodes by zeroing their Hash.
					// The maps (removeMap, currentTxMap) are thread-safe.
					var zeroHash chainhash.Hash
					var filterWg sync.WaitGroup

					for _, batch := range dequeueBatches {
						filterWg.Add(1)
						go func(b *TxBatch) {
							defer filterWg.Done()

							for i := range b.nodes {
								// Cache local variables to reduce bounds checking and improve CPU cache locality
								hash := b.nodes[i].Hash
								inpoints := b.txInpoints[i]

								// The tx's lane positions, kept with its inpoints at utxostore_laneMigration shadow and lanes
								var positions lane.TxPositions
								if b.positions != nil {
									positions = b.positions[i]
								}

								// Fast reject path first (most common in practice)
								if mapLength > 0 && removeMap.Exists(hash) {
									_ = removeMap.Delete(hash)
									b.nodes[i].Hash = zeroHash // Mark as rejected
									continue
								}

								// Check for duplicates and insert into txMap
								if _, wasSet := currentTxMap.SetIfNotExistsAt(hash, inpoints, positions); !wasSet {
									b.nodes[i].Hash = zeroHash // Mark as duplicate
									continue
								}
								// Node is valid, keep its Hash intact
							}
						}(batch)
					}

					filterWg.Wait()

					// Phase 3: Bulk insert valid nodes into subtrees (single-threaded)
					// Only nodes with non-zero Hash passed the filters
					nrAddedInBatch := 0
					for _, batch := range dequeueBatches {
						// a batch's positions, when it carries one per node, are recorded for the
						// open subtree's lane bitmaps (lane_bitmaps.go)
						recordPositions := stp.laneKeeper != nil
						positioned := recordPositions && len(batch.positions) == len(batch.nodes)

						for i, node := range batch.nodes {
							// Skip rejected/duplicate nodes (marked with zero hash)
							if node.Hash == zeroHash {
								continue
							}

							// Add to current subtree
							if err = currentSubtree.AddSubtreeNodeWithoutLock(node); err != nil {
								stp.logger.Errorf("addNode failed: error adding node to subtree: %s", err)
							} else {
								nrAddedInBatch++
								addedCount++
								nrProcessed++

								if recordPositions {
									var position uint64
									if positioned {
										position = batch.positions[i].Own
									}

									stp.recordLanePosition(currentSubtree, position)
								}
							}

							// Check if subtree is complete
							if len(currentSubtree.Nodes) >= capSize {
								if err = stp.processCompleteSubtree(false); err != nil {
									stp.logger.Errorf("processCompleteSubtree failed: %s", err)
								}

								// Reset cap size for new subtree - reload after processCompleteSubtree creates a new one
								currentSubtree = stp.currentSubtree.Load()
								capSize = subtreeLeafCount(currentSubtree)
							}
						}

						prometheusSubtreeProcessorDequeuedTxs.Add(float64(nrAddedInBatch))
					}

					if addedCount > 0 {
						stp.txCount.Add(addedCount)
					}

					stp.queue.settle(dequeuedItems)
					unlockCapRound()

					// only after subtrees grew; the idle loop must stay free of subtree access.
					// Before the drain below, which also reports a resize's tx map errors.
					if nrProcessed > 0 {
						stp.checkBlockMaxSize(processorCtx)
					}

					// No caller waits on dequeued txs: report tx map storage errors
					// from this pass in the log, as other failures here are.
					stp.drainAndLogDiskTxMapErr("dequeue")

					// Yield after processing batches to allow other goroutines to run
					if nrProcessed > 0 {
						runtime.Gosched() // let sibling hyper-thread breathe while we go around again
					}

					stp.setCurrentRunningState(StateRunning)
				}
			}
		}()
	})
}

// setCurrentRunningState updates the current operational state of the processor.
//
// Parameters:
//   - state: New state to set
func (stp *SubtreeProcessor) setCurrentRunningState(state State) {
	stp.currentRunningState.Store(state)
	prometheusSubtreeProcessorCurrentState.Set(float64(state))
}

// nearlyFullSubtreeThresholdPct is the fill percentage at or above which the periodic
// announcement skips emitting a partial subtree, because a complete subtree is imminent.
const nearlyFullSubtreeThresholdPct = 90

// nearlyFullSubtree reports whether the subtree is at or above the threshold fill ratio,
// indicating that natural completion is imminent and a partial announcement would just
// duplicate the full one that is about to follow.
func nearlyFullSubtree(st *subtreepkg.Subtree) bool {
	if st == nil {
		return false
	}

	capacity := st.Size()
	if capacity <= 0 {
		return false
	}

	return st.Length()*100 >= capacity*nearlyFullSubtreeThresholdPct
}

// resetAnnouncementTicker safely resets the announcement ticker by draining any pending ticks
// before resetting. This prevents an immediate tick if one was already queued.
//
// Note: This method should only be called from the main processing goroutine to avoid race conditions.
func (stp *SubtreeProcessor) resetAnnouncementTicker() {
	// Drain any pending tick to avoid immediate firing after reset
	select {
	case <-stp.announcementTicker.C:
		// Tick was pending, drained it
	default:
		// No pending tick
	}
	stp.announcementTicker.Reset(stp.settings.BlockAssembly.SubtreeAnnouncementInterval)
}

// incompleteSubtreeMiningData snapshots the open subtree for a mining
// candidate when there is no complete subtree to offer, storing (and
// announcing) the copy so it exists in the blob store when callers read it by
// hash, e.g. checkTransactionsInMiningCandidate. It returns nil when there is
// nothing to snapshot, and cancelled when ctx ended while the store waited.
// It runs on the processing goroutine.
func (stp *SubtreeProcessor) incompleteSubtreeMiningData(ctx context.Context) (data *PrecomputedMiningData, cancelled bool) {
	// A request sent before a fork reorg failed reaches here only after the
	// failure, on this goroutine, so this check sees the flag the reorg set.
	if stp.failedForkReorgNeedsReset.Load() {
		return nil, false
	}

	data = stp.incompleteSubtreeSnapshot()
	if data == nil {
		return nil, false
	}

	if !stp.storeIncompleteSnapshot(ctx, data.Subtrees[0], stp.currentTxMap) {
		// a failed or retrying write is no cancellation: the caller stops the processor on one
		return nil, ctx.Err() != nil
	}

	stp.resetAnnouncementTicker()

	return data, false
}

// incompleteSubtreeSnapshot copies the open subtree into mining data without
// storing it, or returns nil when there is a complete subtree to offer instead
// or nothing to snapshot. It runs on the processing goroutine.
func (stp *SubtreeProcessor) incompleteSubtreeSnapshot() *PrecomputedMiningData {
	currentSt := stp.currentSubtree.Load()
	if stp.chainedSubtreeCount.Load() > 0 || currentSt == nil || currentSt.Length() <= 1 {
		return nil
	}

	incompleteSubtree, err := stp.createIncompleteSubtreeCopy()
	if err != nil {
		stp.logger.Errorf("[SubtreeProcessor] error creating incomplete subtree snapshot: %s", err.Error())
		return nil
	}

	return &PrecomputedMiningData{
		PreviousHeader:   stp.currentBlockHeader.Load(),
		Subtrees:         []*subtreepkg.Subtree{incompleteSubtree},
		UpdatedAt:        time.Now(),
		IsFromIncomplete: true,
	}
}

// storeIncompleteSnapshot stores (and announces) an incomplete subtree copy
// and waits for the store, reporting false when ctx ended first. ErrChan is
// buffered so the storage worker never blocks answering a caller that has
// already given up.
func (stp *SubtreeProcessor) storeIncompleteSnapshot(ctx context.Context, incompleteSubtree *subtreepkg.Subtree, parentTxMap TxInpointsMap) bool {
	send := NewSubtreeRequest{
		Subtree:     incompleteSubtree,
		ParentTxMap: parentTxMap,
		superseded:  stp.supersedeToken(),
		ErrChan:     make(chan error, 1),
		Class:       StoreClassSnapshot,
	}

	if stp.storeQueue != nil {
		send.Result = make(chan StoreResult, 1)
	}

	if stp.sendNewSubtree(ctx, send) != nil {
		return false
	}

	select {
	case <-send.ErrChan:
		return stp.snapshotStored(send.Result)
	case <-ctx.Done():
		return false
	}
}

// snapshotStored says whether a snapshot's store left its subtree in the store. ErrChan is answered
// with nil whatever happened to the write, so with a store queue the answer is the typed result,
// read after ErrChan: a write that failed is retried and has no result yet, and is not stored. Without
// a queue ErrChan is all there is.
func (stp *SubtreeProcessor) snapshotStored(result chan StoreResult) bool {
	if stp.storeQueue == nil {
		return true
	}

	select {
	case r := <-result:
		return r.SubtreeStored && r.Err == nil && !r.Cancelled
	default:
		return false
	}
}

// afterBlockSnapshot is the open subtree as a block left it, copied just
// before handleMoveForwardRequest responds and served while the deferred
// drain runs. It is stored (and announced) only when a caller first asks for
// it, as an on-demand snapshot is, so a block that nobody asks a candidate
// for costs no store write. See storeOnce for timed-out and failed stores.
type afterBlockSnapshot struct {
	data        *PrecomputedMiningData
	parentTxMap TxInpointsMap // captured on the processing goroutine

	mu            sync.Mutex // guards pending, pendingResult and stored
	pending       chan error // ErrChan of the store request in flight, if any
	pendingResult chan StoreResult
	stored        bool
}

// storeOnce stores (and announces) the snapshot unless it already is,
// reporting whether it is stored. A store that a caller stopped waiting for
// stays in flight: the next caller waits on that request rather than sending
// the subtree again. A store that failed is sent again by the next caller.
func (a *afterBlockSnapshot) storeOnce(ctx context.Context, stp *SubtreeProcessor) bool {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.stored {
		return true
	}

	// A caller that waited out its deadline on the lock sends nothing.
	if ctx.Err() != nil {
		return false
	}

	if a.pending == nil && a.pendingResult == nil {
		send := NewSubtreeRequest{
			Subtree:     a.data.Subtrees[0],
			ParentTxMap: a.parentTxMap,
			ErrChan:     make(chan error, 1), // the worker never blocks on a caller that gave up
			Class:       StoreClassSnapshot,
		}

		if stp.storeQueue != nil {
			send.Result = make(chan StoreResult, 1)
		}

		if stp.sendNewSubtree(ctx, send) != nil {
			return false
		}

		a.pending, a.pendingResult = send.ErrChan, send.Result
	}

	if a.pending != nil {
		select {
		case err := <-a.pending:
			a.pending = nil

			if err != nil {
				a.pendingResult = nil

				stp.logger.Warnf("[SubtreeProcessor] error storing the after-block incomplete subtree snapshot: %v", err)

				return false
			}

			if stp.storeQueue == nil {
				a.stored = true

				return true
			}
		case <-ctx.Done():
			return false
		}
	}

	// With a store queue ErrChan says only that the first attempt ended. A write that failed is
	// retried, and the typed result is posted when the retries end: keep waiting for that request
	// rather than sending another for every caller of an outage.
	select {
	case r := <-a.pendingResult:
		a.pendingResult = nil

		if !r.SubtreeStored || r.Err != nil || r.Cancelled {
			stp.logger.Warnf("[SubtreeProcessor] the after-block incomplete subtree snapshot was not stored")

			return false
		}

		a.stored = true

		return true
	case <-ctx.Done():
		return false
	}
}

// createIncompleteSubtreeCopy creates a copy of the current subtree for announcement purposes.
// It creates a new subtree with the same configuration and copies all nodes (except coinbase placeholder)
// from the current subtree.
//
// The new subtree is sized to match the source subtree's capacity, not the current
// currentItemsPerFile setting. adjustSubtreeSize can shrink currentItemsPerFile
// between blocks while the in-flight currentSubtree retains its larger original
// capacity; sizing the copy off currentItemsPerFile in that window would overflow.
//
// Returns:
//   - *subtreepkg.Subtree: The incomplete subtree copy, or nil if creation failed
//   - error: Any error encountered during subtree creation or node copying
func (stp *SubtreeProcessor) createIncompleteSubtreeCopy() (*subtreepkg.Subtree, error) {
	currentSt := stp.currentSubtree.Load()
	if currentSt == nil {
		return nil, errors.NewProcessingError("createIncompleteSubtreeCopy: no current subtree")
	}

	capacity := currentSt.Size()
	if capacity <= 0 {
		// Fall back to the configured size if the current subtree somehow reports
		// no capacity; NewTreeByLeafCount will reject zero/negative values.
		capacity = int(stp.currentItemsPerFile.Load())
	}

	incompleteSubtree, err := subtreepkg.NewTreeByLeafCount(capacity)
	if err != nil {
		return nil, err
	}

	// Add coinbase placeholder
	if err = incompleteSubtree.AddCoinbaseNode(); err != nil {
		return nil, err
	}

	// Copy all nodes from current subtree (skipping the coinbase placeholder at index 0)
	for _, node := range currentSt.Nodes[1:] {
		if err = incompleteSubtree.AddSubtreeNodeWithoutLock(node); err != nil {
			return nil, err
		}
	}

	// Copy fees
	incompleteSubtree.Fees = currentSt.Fees

	// a mining candidate can list the copy, so its lane bitmaps are kept now
	stp.keepIncompleteLaneBitmaps(currentSt, incompleteSubtree)

	return incompleteSubtree, nil
}

// cleanupDeletedTxs performs actual deletion from currentTxMap for transactions
// that were previously soft-deleted. Called after subtree storage completes.
// Only deletes if the transaction is still marked as deleted (not re-added).
//
// This function is called via the OnStorageComplete callback to safely remove
// transactions that were marked for deletion while the subtree was being stored.
//
// Parameters:
//   - subtree: The subtree whose soft-deleted transactions should be cleaned up
func (stp *SubtreeProcessor) cleanupDeletedTxs(subtree *subtreepkg.Subtree) {
	if stp.deletedTxs == nil {
		return
	}
	for _, node := range subtree.Nodes {
		if !node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			// Remove from deletedTxs backup map (transaction data no longer needed after storage)
			stp.deletedTxs.Delete(node.Hash)
		}
	}
}

// GetCurrentRunningState returns the current operational state of the processor.
//
// Returns:
//   - string: Current state description
func (stp *SubtreeProcessor) GetCurrentRunningState() State {
	return stp.currentRunningState.Load().(State)
}

// GetCurrentLength returns the length of the current subtree
//
// Returns:
//   - int: Length of the current subtree
func (stp *SubtreeProcessor) GetCurrentLength() int {
	lengthCh := make(chan int)

	stp.lengthCh <- lengthCh

	return <-lengthCh
}

// Reset resets the processor to a clean state,  removing all subtrees and transactions
// This will be called from the block assembler in a channel select, making sure no other operations are happening
// Note - the queue will still be ingesting transactions
// Parameters:
//   - blockHeader: New block header to reset to
//   - moveBackBlocks: Blocks to move down in the chain
//   - moveForwardBlocks: Blocks to move up in the chain
//   - useFastForwardReset: Whether to use fast-forward reset (coinbase-only UTXO processing) for checkpoint-trusted blocks
//
// Returns:
//   - ResetResponse: Response containing any errors encountered
func (stp *SubtreeProcessor) Reset(blockHeader *model.BlockHeader, moveBackBlocks []*model.Block, moveForwardBlocks []*model.Block, useFastForwardReset bool, postProcess func() error) ResetResponse {
	ctx := stp.processorContext()

	responseCh := make(chan ResetResponse, 1)
	req := &resetBlocks{
		blockHeader:         blockHeader,
		moveBackBlocks:      moveBackBlocks,
		moveForwardBlocks:   moveForwardBlocks,
		responseCh:          responseCh,
		useFastForwardReset: useFastForwardReset,
		postProcess:         postProcess,
	}

	select {
	case stp.resetCh <- req:
	case <-ctx.Done():
		return ResetResponse{Err: errors.NewProcessingError("[SubtreeProcessor] Reset aborted: processor stopped before request delivered", ctx.Err())}
	}

	select {
	case resp := <-responseCh:
		return resp
	case <-ctx.Done():
		return ResetResponse{Err: errors.NewProcessingError("[SubtreeProcessor] Reset aborted: processor stopped while waiting for response", ctx.Err())}
	}
}

// runReset runs one reset request and returns its response, carrying the
// storage outcome of that reset (never of an earlier one).
func (stp *SubtreeProcessor) runReset(msg *resetBlocks) ResetResponse {
	stp.lastResetStorageFailed.Store(false)
	stp.lastResetRotated.Store(false)

	err := stp.runHandlerWithRecover("reset", func() error {
		stp.setCurrentRunningState(StateResetBlocks)
		return stp.reset(msg.blockHeader, msg.moveBackBlocks, msg.moveForwardBlocks, msg.useFastForwardReset, msg.postProcess)
	})

	return ResetResponse{
		Err:           err,
		Rotated:       stp.lastResetRotated.Load(),
		StorageFailed: stp.lastResetStorageFailed.Load(),
	}
}

func (stp *SubtreeProcessor) reset(blockHeader *model.BlockHeader, moveBackBlocks []*model.Block, moveForwardBlocks []*model.Block,
	useFastForwardReset bool, postProcess func() error) (err error) {
	_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(context.Background(), "reset",
		tracing.WithParentStat(stp.stats),
		tracing.WithHistogram(prometheusSubtreeProcessorReset),
		tracing.WithLogMessage(stp.logger, "[SubtreeProcessor][reset] Resetting subtree processor with %d moveBackBlocks and %d moveForwardBlocks", len(moveBackBlocks), len(moveForwardBlocks)),
	)

	defer deferFn()

	stp.SetUnminedLoading(true)
	defer stp.SetUnminedLoading(false)

	// reset has no rollback: it commits to a new state (clearing currentTxMap
	// below, then reloading) unconditionally, unlike moveForwardBlock/
	// reorgBlocks which can still swap back before their own commit point. A
	// disk tx map error here can only be reported, never used to fail back to
	// a "nothing changed" state that does not exist - so on success it is
	// logged and counted, and only joined into an existing failure.
	//
	// lastResetStorageFailed records whether this reset itself hit a disk tx
	// map storage error, so BlockAssembler can tell whether a
	// storage-triggered reset cured the map without consuming the reset
	// request (only its heartbeat does that). Only what happens after the
	// rotation counts: the rotation clears any earlier error and request, so
	// a map error joined into the failure, or a request still pending, when
	// reset returns was this reset's own. Before the rotation both are left
	// over from before the reset, and a request stays pending for the
	// heartbeat (diskTxMapErr raises one for a map error joined into a
	// pre-rotation failure, whose phantom the rotation never cured).
	stp.lastResetStorageFailed.Store(false)
	stp.lastResetRotated.Store(false)

	defer func() {
		joined := stp.reportOrJoinDiskTxMapErr("reset", &err)

		if stp.lastResetRotated.Load() && (joined || stp.diskTxMapResetRequested.Load()) {
			stp.lastResetStorageFailed.Store(true)
		}
	}()

	ctx := context.Background()

	// Times each phase: a failed fork reorg ends in a reset, so its cost is part of the reorg's
	// (issue 2269).
	defer stp.startPhases("reset", &err)()

	stp.phases.count("pending", max(int(stp.TxCount())-1, 0)) //nolint:gosec // a count, far below MaxInt

	// Read the moveBack blocks' conflicting nodes and check them against the
	// moveForward blocks before anything below changes the UTXO store, so a
	// subtree read failure aborts the reset with nothing applied. See
	// findReMinedInMoveForward and checkMoveForwardSubtreesOpen.
	if len(moveBackBlocks) > 0 {
		if err = stp.checkMoveForwardSubtreesOpen(ctx, moveForwardBlocks); err != nil {
			return errors.NewProcessingError("[SubtreeProcessor][reset] moveForward subtree cannot be opened", err)
		}
	}

	moveBackConflicting, err := stp.collectMoveBackConflictingNodes(ctx, moveBackBlocks)
	if err != nil {
		return errors.NewProcessingError("[SubtreeProcessor][reset] error getting conflicting nodes of moveBack blocks", err)
	}

	reMined, err := stp.findReMinedInMoveForward(ctx, moveForwardBlocks, slices.Concat(moveBackConflicting...))
	if err != nil {
		return errors.NewProcessingError("[SubtreeProcessor][reset] error checking conflicting nodes against moveForward blocks", err)
	}

	stp.phases.done("upfront_reads")

	// Mark all currently-in-assembly transactions as NOT on longest chain before clearing state.
	//
	// Some assembly transactions may have unmined_since=NULL in the UTXO store if a competing
	// fork's BlockValidation processed them (its setTxMined clears unmined_since, i.e. "mined").
	// Without this step, loadUnminedTransactions() — which uses the unmined_since index
	// (WHERE unmined_since IS NOT NULL) — will not find them, and they will be silently dropped
	// from block assembly after the reset.
	//
	// reorgBlocks() marks only the transactions it moved back (issue 2051), so this sweep no
	// longer mirrors it. It stays as the catch-all: reset is rare, and it is where such a gap
	// drops transactions from block assembly. For transactions that already have
	// unmined_since set, it is a no-op on the sql and aerospike stores; the utxoset store
	// restarts their clock.
	//
	// Block assembly can hold billions of transactions, so they go to the store a
	// bounded chunk at a time: one list of them all is 32 bytes a transaction.
	//
	// At utxostore_laneMigration lanes the sweep does not run: it exists so the reload, which reads by
	// unmined_since, finds transactions a mined write cleared it on, and at lanes nothing clears it.
	// Its mark off, unjudged against the chain, would take markOwed from a creating record that may be mined.
	if stp.settings == nil || stp.settings.UtxoStore.LaneMigration != settings.LaneMigrationLanes {
		currentSubtree := stp.currentSubtree.Load()

		nodeCount := len(currentSubtree.Nodes)
		for _, st := range stp.chainedSubtrees {
			nodeCount += len(st.Nodes)
		}

		var (
			chunk  = make([]chainhash.Hash, 0, min(nodeCount, resetSweepChunkSize))
			marked int
		)

		markChunk := func() error {
			if len(chunk) == 0 {
				return nil
			}

			if err := stp.markNotOnLongestChain(ctx, nil, nil, chunk); err != nil {
				return errors.NewProcessingError("[SubtreeProcessor][reset] error marking assembly txs as not on longest chain before reset, %d marked before it", marked, err)
			}

			marked += len(chunk)
			chunk = chunk[:0]

			return nil
		}

		sweep := func(nodes []subtreepkg.Node) error {
			for _, node := range nodes {
				if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
					continue
				}

				chunk = append(chunk, node.Hash)

				if len(chunk) == resetSweepChunkSize {
					if err := markChunk(); err != nil {
						return err
					}
				}
			}

			return nil
		}

		for _, st := range stp.chainedSubtrees {
			if err := sweep(st.Nodes); err != nil {
				return err
			}
		}

		if err := sweep(currentSubtree.Nodes); err != nil {
			return err
		}

		// A failed in-place fork reorg (reorgInPlace) flagged the lost block's transactions mined and has
		// not put them in the subtrees above yet.
		for _, hash := range stp.reorgPendingD1 {
			chunk = append(chunk, hash)

			if len(chunk) == resetSweepChunkSize {
				if err := markChunk(); err != nil {
					return err
				}
			}
		}

		if err := markChunk(); err != nil {
			return err
		}

		if marked > 0 {
			stp.logger.Infof("[SubtreeProcessor][reset] marked %d assembly txs as not on longest chain before clearing state", marked)
		}
	}

	stp.reorgPendingD1 = nil

	stp.phases.done("mark_assembly")

	// Clear current tx map before touching chainedSubtrees/currentSubtree
	// below: retiring and replacing them is itself irreversible (the
	// mmap-backed ones are closed/unmapped once retired), so checking
	// here first means a failed rotation leaves STP fully intact - still on
	// the old header, subtrees and map - rather than committed to an empty
	// template with a stale, still-populated map. markNotOnLongestChain above
	// only reads the pre-reset subtrees into a hash list for an external UTXO
	// store call; it does not touch currentTxMap, chainedSubtrees or
	// currentSubtree, so reordering around it changes nothing it depends on.
	//
	// Best-effort, like resetSubtreeState's Clear of the incoming half:
	// verify rather than assume, so a failed rotation that leaves the map
	// still populated fails reset outright instead of silently reloading on
	// top of stale entries (SetIfNotExists would report them as "already
	// exists" and drop the corresponding fresh reload data).
	stp.supersedeStoreRequests()
	stp.currentTxMap.Clear()

	if diskMap, ok := stp.currentTxMap.(*DiskTxMap); ok {
		stp.reportDiskTxMapCloseWarn(diskMap, "reset_clear")
	}

	if remaining := stp.currentTxMap.Length(); remaining != 0 {
		// Distinct from the generic disk_tx_map_errors_total{where=...}
		// post-commit path: this is reset's own rotation failing, which dead-
		// ends the usual escalation - reset returns an error here, so the
		// deferred reportOrJoinDiskTxMapErr("reset") only joins any pending
		// map error into it (err != nil) rather than requesting a reset, and
		// resetWithOptions only logs the returned error. Counted separately
		// so this specific, otherwise-silent dead end is visible; it also marks
		// the reset as storage-failed, so a storage-triggered reset ending
		// here leaves block assembly degraded (BlockAssembler.onResetDone).
		prometheusSubtreeProcessorDiskTxMapErrors.WithLabelValues("reset_rotation_failed").Inc()
		stp.lastResetStorageFailed.Store(true)
		stp.logger.Errorf("[SubtreeProcessor][reset] tx map rotation failed, still holds %d entries after clear; refusing to reload on top of stale state", remaining)

		return errors.NewProcessingError("[SubtreeProcessor][reset] tx map still holds %d entries after clear, refusing to reload on top of stale state", remaining)
	}

	// A successful rotation commits the reset. It may move back any block and reload from the
	// UTXO store, so no kept block set is known to still hold mined transactions only.
	stp.clearMinedSets()

	// The cap read for the old tip goes, and the reload publishes the new one; a re-admission note
	// for a block moved back is no longer trusted. Only here, once the reset is committed: one that
	// fails before the rotation keeps its old tip and pool, for which both still hold.
	stp.clearLaneCap(0)
	stp.distrustMinedCapNotes(moveBackBlocks)

	// The rotation above is itself the cure for any disk tx map error already
	// pending, or already requesting a reset, before this point (a stale error
	// from before reset started):
	// every disk now has a fresh generation of log files, so nothing recorded
	// against the discarded one is still true of the map's current content.
	// Drain it log-only - it belongs to a generation that no longer exists,
	// not to this reset - and clear any pending reset request: re-requesting
	// here would request a reset FROM WITHIN a reset that just ran, looping
	// forever on a persistent fault the rotation itself cannot fix. The
	// reload immediately below can still create its own
	// phantom against the fresh generation; AddDirectlyReportOnly/
	// AddNodesDirectlyReportOnly/FlushDiskTxMapForLoad(isReload=true) each
	// request a reset for that independently, and are deliberately left
	// untouched by this drain.
	if staleErr := stp.takeDiskTxMapErrs(); staleErr != nil {
		stp.logDiskTxMapErr("reset_rotation_stale", staleErr)
	}

	stp.diskTxMapResetRequested.Store(false)
	stp.lastResetRotated.Store(true)

	// The map is empty and the subtrees go next, so nothing a failed fork
	// reorg left behind can reach a later reorg or move-forward.
	stp.failedForkReorgNeedsReset.Store(false)

	// Retired, not closed: a failed block movement may have put these subtrees
	// back while they were still retired, so a direct close here would leave a
	// closed subtree on the list for the next closeRetiredSubtrees to close again.
	stp.retireChainedSubtrees()
	stp.retireSubtrees(stp.currentSubtree.Load())

	// reset never reaches finalizeBlockProcessing, which ends a resized block otherwise
	stp.blockMaxSizeResizedInBlock = false

	itemsPerFile := int(stp.currentItemsPerFile.Load())

	newSubtree, _ := stp.newSubtree(itemsPerFile)
	stp.currentSubtree.Store(newSubtree)

	// The precomputed mining data may still point at the old subtrees; those stay
	// mapped until the refresh below or the next block's finalizeBlockProcessing.
	stp.closeRetiredSubtrees()
	if err := stp.currentSubtree.Load().AddCoinbaseNode(); err != nil {
		return errors.NewProcessingError("[SubtreeProcessor][Reset] error adding coinbase placeholder to new current subtree", err)
	}

	// clear remove map to prevent memory leak - entries for transactions that were
	// never dequeued would otherwise accumulate indefinitely across resets. Cleared in
	// place: GetRemoveMapLength reads the field from other goroutines.
	stp.removeMap.Clear()

	// reset tx count
	stp.setTxCountFromSubtrees()

	stp.phases.done("clear_and_retire")

	// the processed conflicting hashes map keeps track of all the conflicting hashes we've already processed
	// this is to avoid processing the same conflicting hash multiple times if it appears in multiple blocks
	// the map is only used during the reset process and is not stored in the SubtreeProcessor struct
	processedConflictingHashesMap := make(map[chainhash.Hash]struct{})

	// Every per-block step below reports progress, for the same reason Reorg
	// does: the owner's main loop is blocked on this call for its whole length,
	// and a reset can move hundreds of blocks (issue 1447). The serial loops beat
	// at the top of each block; the concurrent ones beat as each block finishes.
	//
	// These use plain reportProgress, not reportProgressUnlessDone like Reorg,
	// because reset runs on context.Background() and has no cancellation to gate
	// on. A beat that lands after shutdown is still safe: the installed hook is
	// BeatIfStarted, which cannot re-arm a heartbeat that Disable has cleared.
	for i, block := range moveBackBlocks {
		stp.reportProgress()

		// delete / unspend all transactions spending the coinbase tx
		if err := stp.removeCoinbaseUtxos(ctx, block); err != nil {
			// no need to error out if the key doesn't exist anyway
			if !errors.Is(err, errors.ErrTxNotFound) {
				// Identify the block, not its coinbase. removeCoinbaseUtxos
				// reports a nil coinbase as a processing error, and formatting
				// that failure with block.CoinbaseTx.String() would panic on
				// the very nil it just reported -- turning the guard into a
				// panic one frame further out. moveBackBlock already describes
				// the block here for the same reason.
				return errors.NewProcessingError("[SubtreeProcessor][Reset] error deleting coinbase utxos for %s", block.String(), err)
			}
		}

		conflictingHashes := moveBackConflicting[i]

		if len(conflictingHashes) > 0 {
			// A reset must undo the same UTXO swaps as an incremental reorg. Its
			// in-memory pool has already been cleared, so only the store and cache
			// need updating here; postProcess reloads the surviving transactions.
			reverseInputs := make([]chainhash.Hash, 0, len(conflictingHashes))
			for _, hash := range conflictingHashes {
				// A winner present on both branches stays canonical: neither
				// reverse nor forward needs to apply its already-completed swap.
				if _, inForward := reMined[hash]; !inForward {
					reverseInputs = append(reverseInputs, hash)
				}
			}

			if block.Height == 0 {
				_, blockMeta, metaErr := stp.blockchainClient.GetBlockHeader(ctx, block.Hash())
				if metaErr != nil {
					return errors.NewProcessingError("[Reset] error getting moveBack block height", metaErr)
				}
				block.Height = blockMeta.Height
			}

			// A reset is the path for reorgs as deep as the UTXO retention, so the pruner may
			// already have deleted a winner here, while the subtree's conflicting list is kept
			// for ever. A deleted winner has nothing left to reverse, and passing it on would
			// fail this reset, and every retry of it, on its missing record.
			reverseInputs, err = stp.dropPrunedHashes(ctx, reverseInputs)
			if err != nil {
				return errors.NewProcessingError("[Reset] error checking moved-back block conflicts exist", err)
			}

			cascaded, touched, reverseErr := utxostore.ReverseProcessConflicting(ctx, stp.utxoStore, block.Height, *block.Hash(), reverseInputs, stp.currentChainGuard())
			stp.txMetaEvictor.Evict(cascaded)
			if reverseErr != nil {
				return errors.NewProcessingError("[Reset] error reversing moved-back block conflicts", reverseErr)
			}

			for _, hash := range conflictingHashes {
				processedConflictingHashesMap[hash] = struct{}{}
			}
			for _, hash := range touched {
				processedConflictingHashesMap[hash] = struct{}{}
			}
		}
	}

	// Clear processed_at for all moveBack blocks concurrently — these blocks are
	// being "un-processed" during the reset so their timestamps must be removed.
	if len(moveBackBlocks) > 0 {
		g, gCtx := errgroup.WithContext(ctx)
		for _, block := range moveBackBlocks {
			g.Go(func() error {
				if err := stp.blockchainClient.SetBlockProcessedAt(gCtx, block.Header.Hash(), true); err != nil {
					stp.logger.Warnf("[SubtreeProcessor][Reset] error clearing block processed_at for %s: %v", block.String(), err)
				}
				stp.reportProgress()
				return nil // non-critical, don't fail reset
			})
		}
		_ = g.Wait()
	}

	stp.phases.done("move_back")

	// fast-forward reset: coinbase-only UTXO processing for checkpoint-trusted blocks
	if useFastForwardReset {
		coinbaseTxsAdded := sync.Map{}

		g, gCtx := errgroup.WithContext(context.Background())

		for _, block := range moveForwardBlocks {
			g.Go(func() error {
				if err := stp.processCoinbaseUtxos(gCtx, block); err != nil {
					return err
				}

				coinbaseTxsAdded.Store(block.Hash().String(), block)
				stp.reportProgress()

				return nil
			})
		}

		unwindCoinbases := func() {
			coinbaseTxsAdded.Range(func(key, value interface{}) bool {
				// remove all the coinbase transactions we added
				block := value.(*model.Block)
				if delErr := stp.removeCoinbaseUtxos(context.Background(), block); delErr != nil {
					// Same reason as the moveBack loop above: describe the
					// block, so a nil-coinbase failure cannot panic the
					// unwind that is already handling a failure.
					stp.logger.Errorf("[SubtreeProcessor][Reset] error deleting coinbase utxos for %s: %v", block.String(), delErr)
				}

				return true
			})
		}

		if err := g.Wait(); err != nil {
			unwindCoinbases()

			return errors.NewProcessingError("[SubtreeProcessor][Reset] error processing coinbase utxos", err)
		}

		// The coinbases exist now, so the txs deleted when these blocks were moved back can be
		// recreated. They go in block order, after every coinbase: the goroutines above ran
		// concurrently and a tx of one block may spend another block's coinbase.
		for _, block := range moveForwardBlocks {
			if _, err := stp.restoreReorgDeletedTxs(context.Background(), block); err != nil {
				unwindCoinbases()

				return errors.NewProcessingError("[SubtreeProcessor][Reset] error restoring txs deleted when the block was moved back", err)
			}
		}

		// Mark processed_at for all blocks. For intermediate blocks use a lightweight
		// direct SetBlockProcessedAt call to avoid running adjustSubtreeSize and
		// updatePrecomputedMiningData on stale stats repeatedly during fast-forward.
		// Only the final block gets full finalizeBlockProcessing. This is intentional
		// and safe in the fast-forward path (callers gate it on checkpoint-trusted
		// blocks): per-block precomputed-mining-data is irrelevant while catching up,
		// only the resulting tip needs the full refresh. Do not "fix" by finalizing
		// every block — that reintroduces the per-block cost this path avoids.
		for i, block := range moveForwardBlocks {
			stp.reportProgress()

			if i < len(moveForwardBlocks)-1 {
				if err := stp.blockchainClient.SetBlockProcessedAt(ctx, block.Header.Hash()); err != nil {
					stp.logger.Warnf("[SubtreeProcessor][Reset] error setting block processed_at for %s: %v", block.String(), err)
				}
			} else {
				stp.finalizeBlockProcessing(ctx, block)
			}
		}
	} else {
		for _, block := range moveForwardBlocks {
			stp.reportProgress()

			// A block has potentially some conflicting transactions that need to be processed when we move forward the block
			conflictingNodes, err := stp.getConflictingNodes(ctx, block)
			if err != nil {
				return errors.NewProcessingError("[moveForwardBlock][%s] error getting conflicting nodes", block.String(), err)
			}

			if len(conflictingNodes) > 0 {
				// Skip hashes already handled by an earlier moveBack pass
				// that ran ReverseProcessConflicting. See the symmetric
				// filter in processConflictingTransactions for the full
				// rationale — re-running ProcessConflicting on the same
				// hashes double-applies the UTXO swap.
				filteredConflictingNodes := conflictingNodes[:0:0]
				for _, h := range conflictingNodes {
					if _, alreadyProcessed := processedConflictingHashesMap[h]; !alreadyProcessed {
						filteredConflictingNodes = append(filteredConflictingNodes, h)
					}
				}

				if len(filteredConflictingNodes) == 0 {
					stp.logger.Debugf("[moveForwardBlock][%s] reset path: skipping ProcessConflicting — all %d conflicting nodes already handled by earlier moveBack reverse", block.String(), len(conflictingNodes))
				} else {
					conflictingNodes = filteredConflictingNodes

					if block.Height == 0 {
						// get the block height from the blockchain client
						_, blockHeaderMeta, err := stp.blockchainClient.GetBlockHeader(ctx, block.Hash())
						if err != nil {
							return errors.NewProcessingError("[moveForwardBlock][%s] error getting block header meta", block.String(), err)
						}

						block.Height = blockHeaderMeta.Height
					}

					// The Reset path replays moveForwardBlocks and discards the entire
					// queue at the end (see the validUntilMillis drain after
					// postProcess). Any in-flight tx whose parent gets cascaded here
					// is dropped by that drain regardless of cascade discovery, so
					// the per-block transient set is not needed here.
					losingTxHashesMap, allMarkedConflicting, err := utxostore.ProcessConflicting(ctx, stp.utxoStore, block.Height, *block.Hash(), conflictingNodes, processedConflictingHashesMap,
						AncestryGuard(stp.blockchainClient, stp.settings), stp.refusalHandler(block), utxostore.WithDeferredConflictCompletion(), utxostore.WithRecoveryChainGuard(stp.currentChainGuard()), stp.confirmedLoserHandler(block),
						utxostore.WithConflictEvictor(stp.txMetaEvictor.Evict))

					// the store now says these are conflicting; subtree validation's txmeta cache must
					// forget them. On error this is what the failed run may have flipped.
					stp.txMetaEvictor.Evict(allMarkedConflicting)

					if err != nil {
						return errors.NewProcessingError("[moveForwardBlock][%s] error processing conflicting transactions in Reset()", block.String(), err)
					}

					if losingTxHashesMap.Length() > 0 {
						// mark all the losing txs in the subtrees in the blocks they were mined into as conflicting
						if err = stp.markConflictingTxsInSubtrees(ctx, losingTxHashesMap); err != nil {
							return errors.NewProcessingError("[moveForwardBlock][%s] error marking conflicting transactions", block.String(), err)
						}
					}
				}
			}

			if err = stp.applyCoinbaseUtxos(context.Background(), block, false, true); err != nil {
				return errors.NewProcessingError("[SubtreeProcessor][Reset] error processing coinbase utxos", err)
			}
		}

		// Mark processed_at for all blocks. For intermediate blocks use a lightweight
		// direct SetBlockProcessedAt call to avoid running adjustSubtreeSize and
		// updatePrecomputedMiningData on stale stats repeatedly while moving forward.
		// Only the final block gets full finalizeBlockProcessing. This applies to all
		// resets regardless of checkpoint trust: per-block precomputed-mining-data is
		// irrelevant mid-reset, only the resulting tip needs the full refresh. Do not
		// "fix" by finalizing every block — that reintroduces the per-block cost.
		for i, block := range moveForwardBlocks {
			stp.reportProgress()

			if i < len(moveForwardBlocks)-1 {
				if err := stp.blockchainClient.SetBlockProcessedAt(ctx, block.Header.Hash()); err != nil {
					stp.logger.Warnf("[SubtreeProcessor][Reset] error setting block processed_at for %s: %v", block.String(), err)
				}
			} else {
				stp.finalizeBlockProcessing(ctx, block)
			}
		}
	}

	stp.phases.done("move_forward")

	// persist the current state — only needed when there are NO moveForward blocks
	// (moveForward blocks are now finalized individually in the loop above)
	if len(moveForwardBlocks) == 0 && len(moveBackBlocks) > 0 {
		// we only moved back, finalize with the parent of the last block we moved back
		block, err := stp.blockchainClient.GetBlock(ctx, moveBackBlocks[len(moveBackBlocks)-1].Header.HashPrevBlock)
		if err != nil {
			return errors.NewProcessingError("[SubtreeProcessor][Reset] error getting parent block of last block we moved back", err)
		}
		stp.finalizeBlockProcessing(ctx, block)
	} else if len(moveForwardBlocks) == 0 && len(moveBackBlocks) == 0 {
		// no-op reset: block assembly is already at the target block, but chainedSubtrees
		// and currentSubtree were just cleared above. Refresh precomputedMiningData so it
		// no longer references the old subtrees, then close the ones it was holding.
		stp.currentBlockHeader.Store(blockHeader)
		stp.updatePrecomputedMiningData()
		stp.closeRetiredSubtrees()
	}

	if postProcess != nil {
		stp.logger.Infof("[SubtreeProcessor][Reset] PostProcessing block headers function called")
		if err := postProcess(); err != nil {
			return errors.NewProcessingError("[SubtreeProcessor][Reset] error in postProcess function", err)
		}
	}

	stp.phases.done("post_process")

	// dequeue all batches enqueued up to the time anchor below. Batches
	// arriving concurrently after this anchor (e.g. fresh producer
	// enqueues during the reset) are intentionally left in the queue.
	stp.logger.Warnf("[SubtreeProcessor][Reset] Dequeueing all transactions")

	validUntilMillis := stp.clock.Now().UnixMilli()

	for {
		batch, found := stp.queue.dequeueBatchUntil(validUntilMillis)
		if !found {
			break
		}

		// dropped, so nothing will count it
		stp.queue.settle(int64(len(batch.nodes)))
	}

	stp.phases.done("queue_discard")

	// Both reset branches complete the finished forward intents of every moveForward block. An
	// earlier failed acknowledgement can leave one pending, even on the fast-forward branch.
	moveForwardHashes := make([]chainhash.Hash, len(moveForwardBlocks))
	for i, block := range moveForwardBlocks {
		moveForwardHashes[i] = *block.Hash()
	}

	// The reset has committed, so a failed acknowledgement is only reported. The intents stay
	// pending, and the next startup replays and acknowledges them. Requesting a reset from here
	// would loop while the store keeps failing.
	if ackErr := utxostore.CompleteConflictIntentsForBlocks(ctx, stp.utxoStore, moveForwardHashes); ackErr != nil {
		stp.logger.Errorf("[SubtreeProcessor][Reset] conflict WAL acknowledgement failed after commit; the intents stay pending: %v", ackErr)
	}

	// The reset reversed the conflict resolution of the blocks it moved back, as reorgBlocks does, so a
	// forward checklist that one of them still holds, after a failed acknowledgement, no longer
	// describes the store. Retire it, so the next startup does not roll back an operation that the
	// reverse has already undone.
	moveBackHashes := make([]chainhash.Hash, len(moveBackBlocks))
	for i, block := range moveBackBlocks {
		moveBackHashes[i] = *block.Hash()
	}

	if retireErr := utxostore.RetireConflictIntentsForBlocks(ctx, stp.utxoStore, moveBackHashes); retireErr != nil {
		stp.logger.Errorf("[SubtreeProcessor][Reset] could not retire the forward conflict checklists of the moved-back blocks: %v", retireErr)
	}

	stp.phases.done("conflict_intents")

	return nil
}

func (stp *SubtreeProcessor) getConflictingNodes(ctx context.Context, block *model.Block) ([]chainhash.Hash, error) {
	_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "getConflictingNodes",
		tracing.WithParentStat(stp.stats),
		tracing.WithDebugLogMessage(stp.logger, "[SubtreeProcessor][getConflictingNodes][%s] getting conflicting nodes", block.String()),
	)
	defer deferFn()

	conflictingNodes := make([]chainhash.Hash, 0, 1024)
	conflictingNodesMu := sync.Mutex{}

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(stp.logger, g, stp.settings.BlockAssembly.MoveBackBlockConcurrency)

	// get the conflicting transactions from the block subtrees
	for _, subtreeHash := range block.Subtrees {
		subtreeHash := subtreeHash

		g.Go(func() error {
			// get the conflicting transactions from the subtree
			subtreeReader, err := stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtree)
			if err != nil {
				subtreeReader, err = stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
				if err != nil {
					return errors.NewProcessingError("[moveForwardBlock][%s] error getting subtree %s from store", block.String(), subtreeHash.String(), err)
				}
			}

			defer func() {
				_ = subtreeReader.Close()
			}()

			subtreeConflictingNodes, err := subtreepkg.DeserializeSubtreeConflictingFromReader(subtreeReader)
			if err != nil {
				return errors.NewProcessingError("[moveForwardBlock][%s] error deserializing subtree conflicting nodes", block.String(), err)
			}

			if len(subtreeConflictingNodes) > 0 {
				conflictingNodesMu.Lock()
				conflictingNodes = append(conflictingNodes, subtreeConflictingNodes...)
				conflictingNodesMu.Unlock()
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, errors.NewProcessingError("[moveForwardBlock][%s] error getting conflicting nodes", block.String(), err)
	}

	return conflictingNodes, nil
}

// GetCurrentBlockHeader returns the current block header being processed.
// This method is safe for concurrent access.
//
// Returns:
//   - *model.BlockHeader: Current block header
func (stp *SubtreeProcessor) GetCurrentBlockHeader() *model.BlockHeader {
	return stp.currentBlockHeader.Load()
}

// SetCurrentBlockHeader sets the current block header being processed.
// This method is safe for concurrent access.
//
// Parameters:
//   - blockHeader: New block header to set
func (stp *SubtreeProcessor) SetCurrentBlockHeader(blockHeader *model.BlockHeader) {
	stp.currentBlockHeader.Store(blockHeader)
}

// GetCurrentSubtree returns the subtree currently being built.
// This method is safe for concurrent access.
//
// Returns:
//   - *util.Subtree: Current subtree
func (stp *SubtreeProcessor) GetCurrentSubtree() *subtreepkg.Subtree {
	return stp.currentSubtree.Load()
}

// GetCurrentSubtreeSize returns the maximum size of the current subtree.
//
// Returns:
//   - int: Maximum size of the current subtree
func (stp *SubtreeProcessor) GetCurrentSubtreeSize() int {
	return int(stp.currentItemsPerFile.Load())
}

// GetCurrentTxMap returns the map of transactions currently held in the subtree processor.
//
// Returns:
//   - *util.SyncedMap[chainhash.Hash, []chainhash.Hash]: Map of transactions
func (stp *SubtreeProcessor) GetCurrentTxMap() TxInpointsMap {
	return stp.currentTxMap
}

// GetRemoveMap returns the map of transactions marked for removal.
// This map is used to track transactions that should be excluded from processing.
//
// Returns:
//   - *txmap.SwissMap: Map of transactions to be removed
func (stp *SubtreeProcessor) GetRemoveMap() txmap.TxMap {
	return stp.removeMap
}

// GetRemoveMapLength returns the length of the remove map.
//
// Returns:
//   - int: Length of the remove map
func (stp *SubtreeProcessor) GetRemoveMapLength() int {
	return stp.removeMap.Length()
}

// findReMinedConcurrency caps how many moveForward subtrees findReMinedInMoveForward
// reads at once. The scan streams each subtree through a small buffer, so memory
// is not the constraint; this bounds the burst of subtree-store reads during a
// reorg, which competes with block fetches for the same storage bandwidth.
const findReMinedConcurrency = 32

// subtreeHeaderLen and subtreeNodeLen describe the go-subtree serialisation
// (Subtree.Serialize): root hash, fees, size in bytes and node count, then per
// node its hash, fee and size in bytes.
const (
	subtreeHeaderLen = chainhash.HashSize + 8 + 8 + 8
	subtreeNodeLen   = chainhash.HashSize + 8 + 8
)

// collectMoveBackConflictingNodes returns the conflicting nodes of each moveBack
// block, in block order. It reads only the conflicting section of each subtree.
func (stp *SubtreeProcessor) collectMoveBackConflictingNodes(ctx context.Context, moveBackBlocks []*model.Block) ([][]chainhash.Hash, error) {
	perBlock := make([][]chainhash.Hash, len(moveBackBlocks))

	for i, block := range moveBackBlocks {
		// On a pure rewind every subtree read of a reset or reorg happens here,
		// before the moveBack loop that otherwise beats once per block.
		stp.reportProgressUnlessDone(ctx)

		conflicting, err := stp.getConflictingNodes(ctx, block)
		if err != nil {
			return nil, errors.NewProcessingError("[collectMoveBackConflictingNodes][%s] error getting conflicting nodes", block.String(), err)
		}

		perBlock[i] = conflicting
	}

	return perBlock, nil
}

// checkMoveForwardSubtreesOpen fails if any subtree of any moveForward block
// cannot be opened for reading, as the subtree file or else the subtree-to-check
// file, the same fallback moveForwardBlock reads with. Reorg and Reset run it
// before their moveBack loop changes the UTXO store. findReMinedInMoveForward
// reads nothing when there are no candidates, so without this check a missing or
// unreadable moveForward subtree would first be found by the moveForward step,
// after the moved-back blocks' coinbases and child spends were already deleted.
//
// It opens each file and closes it without reading. A file that opens but whose
// content is corrupt or truncated, or a read that fails only later, still fails
// in the moveForward step, after the move-back.
func (stp *SubtreeProcessor) checkMoveForwardSubtreesOpen(ctx context.Context, moveForwardBlocks []*model.Block) error {
	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(stp.logger, g, min(stp.settings.BlockAssembly.MoveBackBlockConcurrency, findReMinedConcurrency))

	for _, block := range moveForwardBlocks {
		if block == nil {
			continue
		}

		for _, subtreeHash := range block.Subtrees {
			if subtreeHash == nil {
				continue
			}

			g.Go(func() error {
				reader, err := stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtree)
				if err != nil {
					if reader, err = stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck); err != nil {
						return errors.NewServiceError("[checkMoveForwardSubtreesOpen][%s] error opening subtree %s", block.String(), subtreeHash.String(), err)
					}
				}

				_ = reader.Close()

				return nil
			})
		}
	}

	return g.Wait()
}

// findReMinedInMoveForward returns the subset of candidates that appear in any
// subtree of any moveForward block. Reorg and Reset use it to decide which
// entries in a moveBack block's subtree.ConflictingNodes are re-mined on the
// new chain and therefore should not be reversed (their canonical-spender
// state carries across).
//
// Callers must run it before their moveBack loop changes the UTXO store. A
// subtree read failure here then aborts the reorg or reset with nothing
// applied; failing after some blocks' ReverseProcessConflicting has run would
// leave the store half reversed, and the retry would reverse those blocks a
// second time.
//
// The candidates are the moveBack blocks' conflicting nodes, which are almost
// always empty and otherwise small. The moveForward blocks can hold billions
// of txs, so this only tests membership against the candidates: each subtree
// is streamed node by node without being deserialised, and the scan stops as
// soon as every candidate has been found. With no candidates it does no store
// reads at all.
//
// Returns an empty (non-nil) map when nothing matches so callers can do a
// single existence check without nil-guarding. Subtree-load errors are
// surfaced so the reorg fails loudly instead of silently skipping legitimate
// carry-over txs.
func (stp *SubtreeProcessor) findReMinedInMoveForward(ctx context.Context, moveForwardBlocks []*model.Block, candidates []chainhash.Hash) (map[chainhash.Hash]struct{}, error) {
	found := make(map[chainhash.Hash]struct{})

	if len(candidates) == 0 || len(moveForwardBlocks) == 0 {
		return found, nil
	}

	wanted := make(map[chainhash.Hash]struct{}, len(candidates))
	for _, h := range candidates {
		if h.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			continue
		}

		wanted[h] = struct{}{}
	}

	if len(wanted) == 0 {
		return found, nil
	}

	var (
		foundMu  sync.Mutex
		allFound atomic.Bool
	)

	// record adds a matched candidate and reports whether every candidate has
	// now been found.
	record := func(hash chainhash.Hash) bool {
		foundMu.Lock()
		defer foundMu.Unlock()

		found[hash] = struct{}{}

		if len(found) == len(wanted) {
			allFound.Store(true)
			return true
		}

		return false
	}

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(stp.logger, g, min(stp.settings.BlockAssembly.MoveBackBlockConcurrency, findReMinedConcurrency))

scan:
	for _, block := range moveForwardBlocks {
		if block == nil {
			continue
		}

		for _, subtreeHash := range block.Subtrees {
			if subtreeHash == nil {
				continue
			}

			if allFound.Load() || gCtx.Err() != nil {
				break scan
			}

			g.Go(func() error {
				if allFound.Load() {
					return nil
				}

				subtreeReader, err := stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtree)
				if err != nil {
					subtreeReader, err = stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
					if err != nil {
						return errors.NewServiceError("[findReMinedInMoveForward][%s] error getting subtree %s", block.String(), subtreeHash.String(), err)
					}
				}

				defer func() {
					_ = subtreeReader.Close()
				}()

				if err = scanSubtreeNodeHashes(gCtx, subtreeReader, func(hash chainhash.Hash) bool {
					if _, ok := wanted[hash]; !ok {
						return !allFound.Load()
					}

					return !record(hash)
				}); err != nil {
					return errors.NewProcessingError("[findReMinedInMoveForward][%s] error reading subtree %s", block.String(), subtreeHash.String(), err)
				}

				return nil
			})
		}
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	// The scan loop also stops when the caller's context is cancelled, which
	// g.Wait does not report if no worker was running at the time.
	if err := ctx.Err(); err != nil {
		return nil, errors.NewProcessingError("[findReMinedInMoveForward] cancelled", err)
	}

	return found, nil
}

// scanSubtreeNodeHashes streams the node hashes of a serialised subtree to fn
// without deserialising it, so a multi-million-node subtree costs one small
// buffer instead of a Nodes slice. It stops early when fn returns false, and
// checks ctx between batches of nodes.
func scanSubtreeNodeHashes(ctx context.Context, reader io.Reader, fn func(chainhash.Hash) bool) error {
	const ctxCheckInterval = 1 << 16

	buf := bufio.NewReaderSize(reader, 256*1024)

	header := make([]byte, subtreeHeaderLen)
	if _, err := io.ReadFull(buf, header); err != nil {
		return errors.NewProcessingError("unable to read subtree header", err)
	}

	numLeaves := binary.LittleEndian.Uint64(header[subtreeHeaderLen-8:])
	if numLeaves > math.MaxInt64/subtreeNodeLen {
		return errors.NewProcessingError("subtree node count %d is out of range", numLeaves)
	}

	node := make([]byte, subtreeNodeLen)

	var hash chainhash.Hash

	for i := uint64(0); i < numLeaves; i++ {
		if i%ctxCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}

		if _, err := io.ReadFull(buf, node); err != nil {
			return errors.NewProcessingError("unable to read subtree node %d of %d", i, numLeaves, err)
		}

		copy(hash[:], node[:chainhash.HashSize])

		if !fn(hash) {
			return nil
		}
	}

	// A full scan also checks the conflicting-node trailer, the way
	// DeserializeFromReader and moveForwardBlock's CreateTransactionMap do, so a
	// subtree that moveForwardBlock would reject fails here instead, before any
	// store change. A scan that stopped early above never reaches the trailer.
	var count [8]byte
	if _, err := io.ReadFull(buf, count[:]); err != nil {
		return errors.NewProcessingError("unable to read number of conflicting nodes", err)
	}

	numConflicting := binary.LittleEndian.Uint64(count[:])
	if numConflicting > numLeaves {
		return errors.NewProcessingError("subtree trailer claims %d conflicting nodes, exceeds leaf count %d", numConflicting, numLeaves, subtreepkg.ErrConflictingCountExceedsLeaves)
	}

	// numConflicting <= numLeaves <= MaxInt64/subtreeNodeLen, so this cannot overflow.
	conflictingBytes := int(numConflicting) * chainhash.HashSize //nolint:gosec // bounded above
	if n, err := buf.Discard(conflictingBytes); err != nil {
		return errors.NewProcessingError("unable to read conflicting nodes, got %d of %d bytes", n, conflictingBytes, err)
	}

	return nil
}

// cloneReverseCascadedSet returns a copy of the current reorgBlocks-scoped
// reverse-cascade conflicting set. processConflictingTransactions calls this
// when its filter short-circuits ProcessConflicting so the per-block
// conflictingSet still carries the cascade — without it the rebuilt
// chainedSubtrees would re-admit losers that moveBack's
// ReverseProcessConflicting just flipped to Conflicting=true. Returns nil
// outside an active reorg.
func (stp *SubtreeProcessor) cloneReverseCascadedSet() map[chainhash.Hash]struct{} {
	if len(stp.reverseCascadedConflictingSet) == 0 {
		return nil
	}

	out := make(map[chainhash.Hash]struct{}, len(stp.reverseCascadedConflictingSet))
	for h := range stp.reverseCascadedConflictingSet {
		out[h] = struct{}{}
	}

	return out
}

// GetChainedSubtrees returns all completed subtrees in the chain.
//
// Returns:
//   - []*util.Subtree: Array of chained subtrees
func (stp *SubtreeProcessor) GetChainedSubtrees() []*subtreepkg.Subtree {
	// When processor is not running or has stopped, direct access is safe (no concurrent writers)
	if stp.GetCurrentRunningState() == StateStarting || stp.stopped.Load() {
		return stp.chainedSubtrees
	}
	// Processor running - use channel-based sync to avoid race
	response := make(chan []*subtreepkg.Subtree)
	stp.getSubtreesChan <- response
	return <-response
}

func (stp *SubtreeProcessor) GetSubtreeHashes(ctx context.Context) []chainhash.Hash {
	// response is buffered size 1 so that even if this function returns
	// early (because ctx cancelled before the main loop responded), the
	// main loop's send at line 707 — `getSubtreeHashesChan <- subtreeHashes`
	// in Start.func1 — never blocks. Combined with the ctx-aware select
	// on the request send below, this eliminates the goroutine leak that
	// previously kept ~one parked goroutine per GetBlockAssemblyState RPC
	// every time the SubtreeProcessor main loop was busy (e.g. inside
	// moveForwardBlock).
	response := make(chan []chainhash.Hash, 1)

	select {
	case stp.getSubtreeHashesChan <- response:
	case <-ctx.Done():
		return nil
	}

	select {
	case r := <-response:
		return r
	case <-ctx.Done():
		// Main loop will still write into the buffered response channel
		// when it gets there; the buffer absorbs the write so the main
		// loop doesn't block. Nothing leaks.
		return nil
	}
}

func (stp *SubtreeProcessor) GetTransactionHashes(ctx context.Context) []chainhash.Hash {
	response := make(chan []chainhash.Hash, 1)

	select {
	case stp.getTransactionHashesChan <- response:
	case <-ctx.Done():
		return nil
	}

	select {
	case r := <-response:
		return r
	case <-ctx.Done():
		return nil
	}
}

// GetUtxoStore returns the UTXO store instance.
//
// Returns:
//   - utxostore.Store: UTXO store instance
func (stp *SubtreeProcessor) GetUtxoStore() utxostore.Store {
	return stp.utxoStore
}

// SetCurrentItemsPerFile updates the maximum items per subtree file.
//
// Parameters:
//   - v: New maximum items value
func (stp *SubtreeProcessor) SetCurrentItemsPerFile(v int) {
	stp.currentItemsPerFile.Store(int32(v))
}

// SetCurrentSubtree sets the current subtree (primarily for testing/benchmarks).
//
// Parameters:
//   - subtree: The subtree to set as current
func (stp *SubtreeProcessor) SetCurrentSubtree(subtree *subtreepkg.Subtree) {
	stp.currentSubtree.Store(subtree)
}

// SetChainedSubtrees sets the chained subtrees slice (primarily for testing/benchmarks).
//
// Parameters:
//   - subtrees: The slice of chained subtrees
func (stp *SubtreeProcessor) SetChainedSubtrees(subtrees []*subtreepkg.Subtree) {
	stp.chainedSubtrees = subtrees
}

// ProcessRemainderTransactionsAndDequeue is an exported wrapper for processRemainderTransactionsAndDequeue
// (primarily for testing/benchmarks).
//
// Parameters:
//   - ctx: Context for the operation
//   - params: Parameters for remainder transaction processing
//
// Returns:
//   - error: Any error encountered during processing
func (stp *SubtreeProcessor) ProcessRemainderTransactionsAndDequeue(ctx context.Context, params *RemainderTransactionParams) error {
	return stp.processRemainderTransactionsAndDequeue(ctx, params)
}

// NothingToReload reports whether a reload of the template would change nothing: it holds no
// transaction besides the coinbase, and none is recorded as kept out (a transaction dropped
// under the previous rules can be admitted under the new ones) or held (a held one can be
// untagged, and only a reload checks it against the new rules). It is answered on the
// processor's goroutine between dequeue iterations, so a batch admitted under the previous
// transaction rules is either in the template already or still queued, where the current
// rules decide it. A processor that is not running answers false, so the caller reloads.
func (stp *SubtreeProcessor) NothingToReload() bool {
	p := stp.processorCtx.Load()
	if p == nil {
		return false
	}

	ctx := *p
	emptyCh := make(chan bool, 1)

	select {
	case stp.templateEmptyCh <- emptyCh:
	case <-ctx.Done():
		return false
	}

	select {
	case empty := <-emptyCh:
		return empty
	case <-ctx.Done():
		return false
	}
}

// TxCount returns the total number of transactions processed.
//
// Returns:
//   - uint64: Total transaction count
func (stp *SubtreeProcessor) TxCount() uint64 {
	return stp.txCount.Load()
}

// QueueLength returns the number of transactions currently queued, not the
// number of batches - see LockFreeQueue.length for why that distinction
// matters.
//
// For items added through the bounded reservation path (AddBatchBounded), this
// counts reserved-or-published items: while a failed reservation is being rolled
// back the value can transiently read slightly higher than the number of
// dequeuable items, but it never reads lower than the published-outstanding
// count — the directional guarantee the state-transition drain snapshot relies
// on. The unbounded AddBatch path now reserves before publishing too, so it
// upholds that same guarantee; it additionally bypasses the cap entirely and is
// not used by the ingest handlers.
//
// Returns:
//   - int64: Current queue length, in transactions
func (stp *SubtreeProcessor) QueueLength() int64 {
	return stp.queue.length()
}

// LastDequeueTime returns the wall-clock time of the most recent pass through
// the Start() goroutine's default: dequeue branch - i.e. the last moment the
// single consumer was available to drain the queue. It advances on every
// iteration of that branch, whether or not a batch was actually dequeued, so
// a growing gap between this value and now while QueueLength() is non-zero
// means every other case in the select (reorg, move-forward-block, reset,
// get*, etc.) has been preventing dequeue - not that ingest has merely
// slowed down. Callers should compare against QueueLength() together: a deep
// but actively-draining queue is normal and self-correcting, whereas a
// non-empty queue with a stale LastDequeueTime is not.
//
// Returns:
//   - time.Time: the last time the dequeue branch ran
func (stp *SubtreeProcessor) LastDequeueTime() time.Time {
	return time.UnixMilli(stp.lastDequeueMillis.Load())
}

// ConsumerStarted reports whether Start has begun running the consumer
// goroutine. A stale LastDequeueTime only means the consumer is wedged once
// this is true; before then it means the consumer has not been started yet,
// which is the ordinary state for the minutes BlockAssembler.Start spends in
// loadUnminedTransactions with gRPC ingest already accepting transactions.
//
// Like LastDequeueTime this is a plain atomic load, so it stays answerable
// while the consumer's select loop is blocked.
//
// Returns:
//   - bool: true once the consumer goroutine has been started
func (stp *SubtreeProcessor) ConsumerStarted() bool {
	return stp.consumerStarted.Load()
}

// ConsumerExited reports whether the consumer goroutine has exited. It is the
// third lifecycle answer the stall signal needs, alongside ConsumerStarted:
// a stale LastDequeueTime means the consumer is wedged only if there is still
// a consumer. If it has exited the queue will never drain again, and telling
// an operator to go and find which select branch is occupying the loop sends
// them after the one thing that is not happening.
//
// The goroutine's deferred close stores this on every exit path, panic
// recovery included, so a consumer killed by a panic in the dequeue branch -
// which runHandlerWithRecover does not cover - is reported as exited rather
// than as wedged. During an ordinary shutdown it also reads true, which is
// honest; the stall threshold is long enough that a clean shutdown finishes
// well before an incident could open.
//
// Like the other lifecycle reads this is a plain atomic load, so it stays
// answerable whatever the consumer is doing.
//
// Returns:
//   - bool: true once the consumer goroutine has exited
func (stp *SubtreeProcessor) ConsumerExited() bool {
	return stp.stopped.Load()
}

// QueueMaxItems returns the enforced (normalized) ingest-queue item cap, or a
// value <= 0 when the queue is unbounded. It is the cap the reservation path
// actually enforces, reported in the queue-full shed message.
//
// Returns:
//   - int64: The enforced item cap (<= 0 when unbounded)
func (stp *SubtreeProcessor) QueueMaxItems() int64 {
	return stp.queue.MaxItems()
}

// MaxTransactionsInMemory returns the enforced (normalized) limit on transactions
// held in memory, queued plus already in subtrees, or a value <= 0 when there is
// no limit. It is reported in the shed message.
//
// Returns:
//   - int64: The enforced limit (<= 0 when unlimited)
func (stp *SubtreeProcessor) MaxTransactionsInMemory() int64 {
	return stp.queue.maxHeld
}

// QueueHeadAge returns how long the oldest batch still in the ingest queue has
// been waiting. It is a diagnostic gauge for dispatcher-stall visibility and is
// safe to call from a monitoring goroutine; it returns 0 when the queue is empty.
//
// Returns:
//   - time.Duration: Age of the oldest queued batch, or 0 if the queue is empty
func (stp *SubtreeProcessor) QueueHeadAge() time.Duration {
	// Use the queue's injectable clock, the same source publish stamps batches
	// with, so the age is a difference of two readings of one clock rather than a
	// mix of the fake clock and wall time — deterministic under a fake clock and
	// consistent with every other queue time comparison.
	ageMillis := stp.queue.headAgeMillis(stp.queue.clock.Now().UnixMilli())
	return time.Duration(ageMillis) * time.Millisecond
}

// SubtreeCount returns the total number of subtrees.
// This method is primarily used for prometheus statistics.
//
// Returns:
//   - int: Total number of subtrees
func (stp *SubtreeProcessor) SubtreeCount() int {
	// not using len(chainSubtrees) to avoid Race condition
	// should we be using locks around all chainSubtree operations instead?
	// the subtree count isn't mission-critical - it's just for statistics
	return int(stp.chainedSubtreeCount.Load()) + 1
}

// GetChainedSubtreesTotalSize returns the total size in bytes of all chained subtrees.
// This uses atomic access and is safe to call from any context without channel-based
// synchronization, avoiding potential deadlocks in scenarios where the worker is blocked.
//
// Returns:
//   - uint64: Total size in bytes of all chained subtrees
func (stp *SubtreeProcessor) GetChainedSubtreesTotalSize() uint64 {
	return stp.chainedSubtreesTotalSize.Load()
}

// adjustSubtreeSize calculates and sets a new subtree size based on recent block statistics
// to maintain approximately one subtree per second. The size will always be a power of 2
// and not smaller than 1024.
func (stp *SubtreeProcessor) adjustSubtreeSize() {
	if !stp.settings.BlockAssembly.UseDynamicSubtreeSize {
		return
	}

	currentSize := int(stp.currentItemsPerFile.Load())

	// First check if we have actual subtree utilization data
	// Count non-nil values in the ring
	count := 0
	totalNodes := 0
	stp.subtreeNodeCounts.Do(func(v interface{}) {
		if v != nil {
			count++
			totalNodes += v.(int)
		}
	})

	if count > 0 {
		avgNodesPerSubtree := float64(totalNodes) / float64(count)

		// Calculate utilization percentage
		utilization := avgNodesPerSubtree / float64(currentSize)

		stp.logger.Debugf("[adjustSubtreeSize] avgNodesPerSubtree=%.1f, currentSize=%d, utilization=%.2f%%\n",
			avgNodesPerSubtree, currentSize, utilization*100)

		// If subtrees are less than 10% full, we should decrease size
		// If subtrees are more than 80% full, we should increase size
		if utilization < 0.1 {
			// Subtrees are mostly empty, decrease size
			newSize := int(float64(currentSize) * 0.5)
			stp.logger.Debugf("[adjustSubtreeSize] Low utilization (%.2f%%), decreasing size from %d to %d\n",
				utilization*100, currentSize, newSize)

			// Round to power of 2
			newSize = int(math.Pow(2, math.Ceil(math.Log2(float64(newSize)))))

			// Apply minimum size constraint
			minSubtreeSize := stp.settings.BlockAssembly.MinimumMerkleItemsPerSubtree
			if newSize < minSubtreeSize {
				newSize = minSubtreeSize
			}

			if newSize != currentSize {
				stp.logger.Debugf("[adjustSubtreeSize] setting new size from %d to %d (low utilization)\n", currentSize, newSize)
				stp.currentItemsPerFile.Store(int32(newSize))
				prometheusSubtreeProcessorDynamicSubtreeSize.Set(float64(newSize))
			}

			// Reset counters for next adjustment
			// Clear the ring buffer
			stp.subtreeNodeCounts = ring.New(stp.subtreeNodeCountsSize)
			stp.blockIntervals = make([]time.Duration, 0)
			return
		} else if utilization > 0.8 {
			// Subtrees are nearly full, might need to increase size
			// But only if we're also creating them too fast AND we have significant volume

			// Don't increase size if average nodes per subtree is small (< 50)
			// This prevents size creep with low transaction volumes
			if avgNodesPerSubtree < 50 {
				stp.logger.Debugf("[adjustSubtreeSize] High utilization (%.2f%%) but low volume (%.1f nodes/subtree), keeping size at %d\n",
					utilization*100, avgNodesPerSubtree, currentSize)
				// Reset counters but don't change size
				stp.blockIntervals = make([]time.Duration, 0)
				return
			}

			stp.logger.Debugf("[adjustSubtreeSize] High utilization (%.2f%%), checking timing...\n", utilization*100)
		} else {
			// Utilization is reasonable (10-80%), keep current size
			stp.logger.Debugf("[adjustSubtreeSize] Utilization is reasonable (%.2f%%), keeping size at %d\n",
				utilization*100, currentSize)
			// Reset counters but don't change size
			stp.blockIntervals = make([]time.Duration, 0)
			return
		}
	}

	// Calculate average interval between subtrees in this block
	if len(stp.blockIntervals) == 0 {
		return
	}

	// Filter out any intervals that are too small (likely spurious) or negative
	validIntervals := make([]time.Duration, 0)

	for _, interval := range stp.blockIntervals {
		if interval > time.Millisecond && interval < time.Hour {
			validIntervals = append(validIntervals, interval)
		}
	}

	if len(validIntervals) == 0 {
		return
	}

	// Calculate average interval
	var sum time.Duration
	for _, interval := range validIntervals {
		sum += interval
	}

	avgInterval := sum / time.Duration(len(validIntervals))

	stp.logger.Debugf("[adjustSubtreeSize] avgInterval=%v, validIntervals=%v\n", avgInterval, validIntervals)

	// Calculate ratio of target to actual interval
	// If we're creating subtrees faster than target, ratio > 1 and size should increase
	targetInterval := time.Second
	ratio := float64(targetInterval) / float64(avgInterval)

	stp.logger.Debugf("[adjustSubtreeSize] ratio=%v, currentSize=%d, newSize before rounding=%d\n",
		ratio, currentSize, int(float64(currentSize)*ratio))

	// Calculate new size based on ratio
	newSize := int(float64(currentSize) * ratio)

	// Round to next power of 2
	newSize = int(math.Pow(2, math.Ceil(math.Log2(float64(newSize)))))
	stp.logger.Debugf("[adjustSubtreeSize] newSize after rounding=%d\n", newSize)

	// Cap the increase to 2x per block to avoid wild swings
	if newSize > currentSize*2 {
		newSize = currentSize * 2
		stp.logger.Debugf("[adjustSubtreeSize] newSize capped at 2x=%d\n", newSize)
	}

	// never go over maximum size
	maxSubtreeSize := stp.settings.BlockAssembly.MaximumMerkleItemsPerSubtree
	if newSize > maxSubtreeSize {
		newSize = maxSubtreeSize
		stp.logger.Debugf("[adjustSubtreeSize] newSize capped at maxSubtreeSize=%d\n", newSize)
	}

	// Never go below minimum size
	minSubtreeSize := stp.settings.BlockAssembly.MinimumMerkleItemsPerSubtree
	if newSize < minSubtreeSize {
		newSize = minSubtreeSize
	}

	// Final check: if we have utilization data, don't increase size beyond what's needed
	// This prevents size increases when transaction volume is low
	maxNodes := 0
	hasData := false
	stp.subtreeNodeCounts.Do(func(v interface{}) {
		if v != nil {
			hasData = true
			if nodeCount := v.(int); nodeCount > maxNodes {
				maxNodes = nodeCount
			}
		}
	})

	if hasData && newSize > currentSize {
		// Only increase if we've actually seen subtrees that would benefit
		// Add some buffer (2x max seen) but round to power of 2
		neededSize := int(math.Pow(2, math.Ceil(math.Log2(float64(maxNodes*2)))))
		if neededSize < newSize {
			stp.logger.Debugf("[adjustSubtreeSize] Limiting size increase based on actual usage: max nodes seen=%d, limiting to %d instead of %d\n",
				maxNodes, neededSize, newSize)
			newSize = neededSize
		}
	}

	if newSize != currentSize {
		stp.logger.Debugf("[adjustSubtreeSize] setting new size from %d to %d\n", currentSize, newSize)
		stp.currentItemsPerFile.Store(int32(newSize))
	}

	prometheusSubtreeProcessorDynamicSubtreeSize.Set(float64(newSize))

	// Reset intervals for next block
	stp.blockIntervals = make([]time.Duration, 0)
}

// InitCurrentBlockHeader sets the initial block header.
// The currentBlockHeader access is thread-safe.
func (stp *SubtreeProcessor) InitCurrentBlockHeader(blockHeader *model.BlockHeader) {
	stp.logger.Infof("[SubtreeProcessor] initializing current block header to %s", blockHeader.String())

	stp.currentBlockHeader.Store(blockHeader)
	stp.blockStartTime = time.Now()
	stp.subtreesInBlock = 0
}

// addNode adds a new transaction node to the current subtree.
//
// Parameters:
//   - node: Transaction node to add
//   - skipNotification: Whether to skip notification of new subtrees
//
// Returns:
//   - error: Any error encountered during addition
func (stp *SubtreeProcessor) addNode(node subtreepkg.Node, parents *subtreepkg.TxInpoints, skipNotification bool) (err error) {
	_, err = stp.placeNodeAt(node, parents, lane.TxPositions{}, skipNotification)

	return err
}

// addNodeAt is addNode keeping the tx's lane positions (util/lane) with its parents; the zero
// value keeps none.
func (stp *SubtreeProcessor) addNodeAt(node subtreepkg.Node, parents *subtreepkg.TxInpoints, positions lane.TxPositions, skipNotification bool) (err error) {
	_, err = stp.placeNodeAt(node, parents, positions, skipNotification)

	return err
}

// placeNode adds a new transaction node to the current subtree and reports whether it placed
// the node. A duplicate already in currentTxMap is skipped without error and reports false, so
// a caller that counts what it placed does not count it again.
//
// Parameters:
//   - node: Transaction node to add
//   - parents: Parent references for the node, or nil when currentTxMap already holds them
//   - skipNotification: Whether to skip notification of new subtrees
//
// Returns:
//   - bool: True if the node was added to a subtree
//   - error: Any error encountered during addition
func (stp *SubtreeProcessor) placeNode(node subtreepkg.Node, parents *subtreepkg.TxInpoints, skipNotification bool) (placed bool, err error) {
	return stp.placeNodeAt(node, parents, lane.TxPositions{}, skipNotification)
}

// placeNodeAt is placeNode keeping the tx's lane positions (util/lane) with its parents in
// currentTxMap; the zero value keeps none. Positions are ignored when parents is nil: the map
// already holds the tx, with whatever positions it was given.
func (stp *SubtreeProcessor) placeNodeAt(node subtreepkg.Node, parents *subtreepkg.TxInpoints, positions lane.TxPositions, skipNotification bool) (placed bool, err error) {
	// parents can only be set to nil, when they are already in the map
	if parents == nil {
		var held bool

		if split, ok := stp.currentTxMap.(*SplitTxInpointsMap); ok {
			held = split.Exists(node.Hash) // no need to decode the inpoints to know
		} else {
			_, held = stp.currentTxMap.Get(node.Hash)
		}

		if !held {
			return false, errors.NewProcessingError("error adding node to subtree: txInpoints not found in currentTxMap for %s", node.Hash.String())
		}
	} else {
		// SetIfNotExists returns (value, wasSet) where wasSet is true if the key was newly inserted
		if _, wasSet := stp.currentTxMap.SetIfNotExistsAt(node.Hash, parents, positions); !wasSet {
			// Key already existed, this is a duplicate
			stp.logger.Debugf("[addNode] duplicate transaction ignored %s", node.Hash.String())

			return false, nil
		}
	}

	if stp.currentSubtree.Load() == nil {
		itemsPerFile := int(stp.currentItemsPerFile.Load())

		newSubtree, err := stp.newSubtree(itemsPerFile)
		if err != nil {
			return false, err
		}
		stp.currentSubtree.Store(newSubtree)

		// This is the first subtree for this block - we need a coinbase placeholder
		if err = stp.currentSubtree.Load().AddCoinbaseNode(); err != nil {
			return false, err
		}

		stp.txCount.Add(1)
	}

	if err = stp.rotateFullOpenSubtree(stp.processorContext(), skipNotification); err != nil {
		if parents != nil {
			// the tx was inserted above and no subtree holds it
			stp.currentTxMap.Delete(node.Hash)
		}

		return false, err
	}

	if err = stp.currentSubtree.Load().AddSubtreeNode(node); err != nil {
		return false, errors.NewProcessingError(errAddingNodeToSubtree, err)
	}

	if stp.laneKeeper != nil {
		position := positions.Own

		// a tx re-added from the map (parents nil) keeps the position the map holds for it
		if parents == nil {
			position, _ = stp.poolLanePosition(node.Hash)
		}

		stp.recordLanePosition(stp.currentSubtree.Load(), position)
	}

	if isFullSubtree(stp.currentSubtree.Load()) {
		if err = stp.processCompleteSubtree(skipNotification); err != nil {
			return true, err
		}
	}

	return true, nil
}

// addNodePreValidated adds a node that's already been validated and inserted into currentTxMap.
// This skips the map check/insertion that addNode performs, avoiding redundant operations.
// Use this after parallelGetAndSetIfNotExists has already inserted the node into currentTxMap.
//
// Parameters:
//   - node: The node to add to the subtree
//   - position: The node's lane position the copy into currentTxMap carried, 0 for none
//   - skipNotification: Whether to skip notification of new subtrees
//
// Returns:
//   - error: Any error encountered during addition
func (stp *SubtreeProcessor) addNodePreValidated(node subtreepkg.Node, position uint64, skipNotification bool) (err error) {
	if stp.currentSubtree.Load() == nil {
		itemsPerFile := int(stp.currentItemsPerFile.Load())

		newSubtree, err := stp.newSubtree(itemsPerFile)
		if err != nil {
			return err
		}
		stp.currentSubtree.Store(newSubtree)

		// This is the first subtree for this block - we need a coinbase placeholder
		if err = stp.currentSubtree.Load().AddCoinbaseNode(); err != nil {
			return err
		}

		stp.txCount.Add(1)
	}

	if err = stp.rotateFullOpenSubtree(stp.processorContext(), skipNotification); err != nil {
		// the caller inserted the tx and no subtree holds it, as in placeNodeAt
		stp.currentTxMap.Delete(node.Hash)

		return err
	}

	if err = stp.currentSubtree.Load().AddSubtreeNode(node); err != nil {
		return errors.NewProcessingError(errAddingNodeToSubtree, err)
	}

	stp.recordLanePosition(stp.currentSubtree.Load(), position)

	if isFullSubtree(stp.currentSubtree.Load()) {
		if err = stp.processCompleteSubtree(skipNotification); err != nil {
			return err
		}
	}

	return nil
}

// processorContext returns the processor's lifecycle context, or
// context.Background() if Start() has not yet run (e.g. AddDirectly is used to
// seed transactions before the processor goroutine is started). The fallback
// preserves the historical blocking-send behaviour in that pre-Start case.
func (stp *SubtreeProcessor) processorContext() context.Context {
	if p := stp.processorCtx.Load(); p != nil {
		return *p
	}

	return context.Background()
}

// pinForStorage keeps st mapped until the returned function runs, which the storage worker
// does through NewSubtreeRequest.Done and the sender does itself when the send fails.
func (stp *SubtreeProcessor) pinForStorage(st *subtreepkg.Subtree) func() {
	hold := stp.storagePins.NewHold()
	hold.Pin(st)

	return hold.Release
}

// sendNewSubtree delivers req on newSubtreeChan while honouring ctx
// cancellation, so a stalled, backpressured, or shut-down listener cannot wedge
// the single subtree-processor goroutine. Returns ctx.Err() if cancelled before
// the send completes, nil on success. Mirrors the context-aware sends in the
// Start() select loop and reorgBlocks.
func (stp *SubtreeProcessor) sendNewSubtree(ctx context.Context, req NewSubtreeRequest) error {
	return stp.sendNewSubtreeUntil(ctx, req, nil)
}

// errSendDeadline is returned by sendNewSubtreeUntil when expired fires before the request was sent.
var errSendDeadline = errors.NewProcessingError("store request not sent before the deadline")

// sendNewSubtreeUntil is sendNewSubtree that also gives up when expired fires (a nil expired never
// does). The store queue never blocks, so only the channel send can wait for it.
func (stp *SubtreeProcessor) sendNewSubtreeUntil(ctx context.Context, req NewSubtreeRequest, expired <-chan time.Time) error {
	if stp.storeQueue != nil {
		stp.storeQueue.Push(req)

		return nil
	}

	select {
	case stp.newSubtreeChan <- req:
		return nil
	case <-expired:
		return errSendDeadline
	case <-ctx.Done():
		return ctx.Err()
	}
}

// rotateFullOpenSubtree chains the open subtree and opens a new one when the open subtree cannot
// take another node. A subtree is normally rotated right after the node that filled it; one
// installed full, without that rotation, would reject every node added behind it. The test is the
// node count against the leaf count (isFullSubtree). A nil open
// subtree, or one with room, is left alone. The rotation keeps the order of the nodes and the
// coinbase placeholder first in the block's first subtree: the full subtree is chained as it is,
// and the new one is empty. ctx bounds the send of the chained subtree.
func (stp *SubtreeProcessor) rotateFullOpenSubtree(ctx context.Context, skipNotification bool) error {
	open := stp.currentSubtree.Load()
	if open == nil || !isFullSubtree(open) {
		return nil
	}

	stp.logger.Warnf("[SubtreeProcessor] rotating a full open subtree before adding to it, length %d, root %s", open.Length(), open.RootHash().String())

	return stp.processCompleteSubtreeCtx(ctx, skipNotification)
}

func (stp *SubtreeProcessor) processCompleteSubtree(skipNotification bool) (err error) {
	return stp.processCompleteSubtreeCtx(stp.processorContext(), skipNotification)
}

// processCompleteSubtreeCtx is processCompleteSubtree with the context that bounds the send to
// newSubtreeChan. The wait for the storage result below stays on the processor's context.
func (stp *SubtreeProcessor) processCompleteSubtreeCtx(sendCtx context.Context, skipNotification bool) (err error) {
	currentSubtree := stp.currentSubtree.Load()

	_, _, deferFn := tracing.Tracer("blockassembly").Start(context.Background(), "storeSubtree",
		tracing.WithParentStat(stp.stats),
		tracing.WithHistogram(prometheusBlockAssemblySubtreeCompleteHist),
		tracing.WithDebugLogMessage(stp.logger, "[SubtreeProcessor][processCompleteSubtree][%s] processing complete subtree", currentSubtree.RootHash().String()),
	)
	defer deferFn()

	oldSubtree := currentSubtree
	oldSubtreeHash := oldSubtree.RootHash()

	// Create the new subtree, with the same leaf count as the previous one, before anything is chained:
	// a failure here must leave no partial state, or a retry would chain the same subtree twice.
	newSubtree, err := stp.newSubtree(subtreeLeafCount(oldSubtree))
	if err != nil {
		return errors.NewProcessingError("[%s] error creating new subtree", oldSubtreeHash.String(), err)
	}

	if !skipNotification {
		stp.logger.Debugf("[%s] append subtree", currentSubtree.RootHash().String())
	}

	// Track the actual number of nodes in this subtree
	// We don't exclude coinbase because:
	// 1. Only the first subtree in a block has a coinbase
	// 2. The coinbase is still a transaction that takes space
	// 3. For sizing decisions, we care about total throughput
	actualNodeCount := len(currentSubtree.Nodes)
	if actualNodeCount > 0 && !stp.blockMaxSizeResizedInBlock {
		// Add to ring buffer (overwrites oldest value automatically)
		stp.subtreeNodeCounts.Value = actualNodeCount
		stp.subtreeNodeCounts = stp.subtreeNodeCounts.Next()
	}

	// at utxostore_laneMigration shadow the subtree's lane bitmaps are kept before it is chained,
	// so a mining candidate that lists it has them (lane_bitmaps.go)
	stp.sealLaneBitmaps(currentSubtree)

	// Add the subtree to the chain
	chainedIdx := len(stp.chainedSubtrees)
	stp.chainedSubtrees = append(stp.chainedSubtrees, currentSubtree)
	stp.chainedSubtreeCount.Add(1)
	stp.chainedSubtreesTotalSize.Add(currentSubtree.SizeInBytes)

	// Update SubtreeIndex for all txs in this subtree so removeTxFromSubtrees can do O(1) lookup.
	// Store chainedIdx+1 so that 0 (zero value) means "unassigned" and is safe across serialization.
	// AddNodesDirectly already wrote the index with each entry. A failure is
	// recorded on the map and reported when the enclosing operation finishes.
	if stp.diskTxMap != nil && !stp.subtreeIndexesPredicted.Load() {
		stp.diskTxMap.recordErr(stp.diskTxMap.UpdateSubtreeIndexBatch(currentSubtree.Nodes, int16(chainedIdx+1)))
	}

	stp.subtreesInBlock++ // Track number of subtrees in current block

	stp.currentSubtree.Store(newSubtree)

	// Send the subtree to the newSubtreeChan, including a reference to the parent transactions map.
	// Buffer the error channel (size 1) so the storage worker can always report its result without
	// blocking, even if the drain goroutine below has already returned on shutdown.
	errCh := make(chan error, 1)

	req := NewSubtreeRequest{
		Subtree:          oldSubtree,
		ParentTxMap:      stp.currentTxMap,
		superseded:       stp.supersedeToken(),
		DeletedTxs:       stp.deletedTxs,
		SkipNotification: skipNotification,
		ErrChan:          errCh,
		OnStorageComplete: func() {
			stp.cleanupDeletedTxs(oldSubtree)
		},
		Release: stp.pinForStorage(oldSubtree),
	}

	// Respect processor context cancellation while sending: a full newSubtreeChan buffer with a
	// stalled or shut-down listener must not block the processor goroutine forever. Matches the
	// context-aware sends in the Start() select loop and reorgBlocks.
	if err := stp.sendNewSubtree(sendCtx, req); err != nil {
		req.Done()

		return errors.NewProcessingError("[%s] cancelled while sending subtree to newSubtreeChan", oldSubtreeHash.String(), err)
	}

	ctx := stp.processorContext()

	// wait for the writing of the subtree to complete in a separate goroutine, abandoning the
	// wait if the processor is cancelled so this goroutine cannot leak during shutdown
	go func() {
		select {
		case err := <-errCh:
			if err != nil {
				stp.logger.Errorf("[%s] error sending subtree to newSubtreeChan: %v", oldSubtreeHash.String(), err)
			}
		case <-ctx.Done():
		}
	}()

	// Reset the announcement timer since we just announced a complete subtree
	if !skipNotification {
		stp.resetAnnouncementTicker()
	}

	// Update pre-computed mining data with the new subtree
	stp.updatePrecomputedMiningData()

	return nil
}

// bulkBuildSubtrees builds subtrees from a flat node slice using parallel construction.
// It fills any existing currentSubtree first, then builds additional full subtrees in parallel,
// and places any remaining nodes into a new currentSubtree.
//
// This replaces per-node addNode calls during reorg operations, eliminating mutex overhead
// from AddSubtreeNode and avoiding processCompleteSubtree channel sends for temporary subtrees.
//
// Parameters:
//   - nodes: Flat slice of non-coinbase transaction nodes to build into subtrees
//   - subtreeSize: Target number of nodes per subtree (including coinbase for first)
func (stp *SubtreeProcessor) bulkBuildSubtrees(ctx context.Context, nodes []subtreepkg.Node, subtreeSize int) error {
	if len(nodes) == 0 {
		return nil
	}

	nodeIdx := 0

	// emptySt is the current subtree Phase 1 creates after completing the existing one;
	// Phase 3 fills it rather than replacing it, which would leak its mmap backing
	var emptySt *subtreepkg.Subtree

	// Phase 1: Fill existing currentSubtree (which may already have coinbase + some nodes)
	currentSt := stp.currentSubtree.Load()
	if currentSt != nil {
		currentLen := len(currentSt.Nodes)
		remaining := subtreeSize - currentLen
		if remaining > 0 {
			fillCount := min(remaining, len(nodes))
			for _, node := range nodes[:fillCount] {
				if err := currentSt.AddNode(node.Hash, node.Fee, node.SizeInBytes); err != nil {
					return err
				}
			}
			nodeIdx = fillCount
		}

		if currentSt.IsComplete() {
			// Hash it now: RootHash() caches without a lock, and once a caller hands the
			// chain to storage, the storage pipeline would otherwise hash it concurrently
			// with the processor goroutine
			_ = currentSt.RootHash()

			// Move completed subtree to chainedSubtrees and reset currentSubtree
			// to avoid it being referenced in both places
			stp.chainedSubtrees = append(stp.chainedSubtrees, currentSt)

			// Update SubtreeIndex for diskTxMap bookkeeping
			if stp.diskTxMap != nil {
				// chainedSubtrees just grew by 1
				stp.diskTxMap.recordErr(stp.diskTxMap.UpdateSubtreeIndexBatch(currentSt.Nodes, int16(len(stp.chainedSubtrees))))
			}

			newSt, err := stp.newSubtree(subtreeSize)
			if err != nil {
				return err
			}
			stp.currentSubtree.Store(newSt)
			emptySt = newSt
			currentSt = nil
		}
	}

	remainingNodes := nodes[nodeIdx:]
	if len(remainingNodes) == 0 {
		// All nodes fit in the existing currentSubtree
		stp.updateChainedSubtreeCounts()
		return nil
	}

	// Phase 2: Build full subtrees in parallel
	numFullSubtrees := len(remainingNodes) / subtreeSize
	lastCount := len(remainingNodes) % subtreeSize

	if numFullSubtrees > 0 {
		fullSubtrees := make([]*subtreepkg.Subtree, numFullSubtrees)
		g, _ := errgroup.WithContext(ctx)
		// Bound the fan-out: with small subtree sizes a large reorg can yield thousands of
		// full subtrees, and spawning one goroutine each would swamp the scheduler and spike
		// memory. Cap at GOMAXPROCS, which is enough to saturate CPU for this CPU-bound work.
		g.SetLimit(runtime.GOMAXPROCS(0))

		for i := 0; i < numFullSubtrees; i++ {
			i := i
			start := i * subtreeSize
			end := start + subtreeSize
			chunk := remainingNodes[start:end]

			g.Go(func() error {
				st, err := stp.newSubtree(subtreeSize)
				if err != nil {
					return err
				}

				for _, node := range chunk {
					if err := st.AddNode(node.Hash, node.Fee, node.SizeInBytes); err != nil {
						return err
					}
				}

				// Force merkle materialisation inside the worker, as
				// parallelBuildRemainderSubtrees does: RootHash() caches without a lock,
				// so a subtree handed to storage unhashed is hashed concurrently by the
				// storage pipeline and the processor goroutine
				_ = st.RootHash()

				fullSubtrees[i] = st
				return nil
			})
		}

		if err := g.Wait(); err != nil {
			return err
		}

		// Update SubtreeIndex for diskTxMap bookkeeping before appending
		baseIdx := len(stp.chainedSubtrees)
		if stp.diskTxMap != nil {
			for i, st := range fullSubtrees {
				// +1 so 0 means "unassigned"
				stp.diskTxMap.recordErr(stp.diskTxMap.UpdateSubtreeIndexBatch(st.Nodes, int16(baseIdx+i+1)))
			}
		}

		stp.chainedSubtrees = append(stp.chainedSubtrees, fullSubtrees...)
	}

	// Phase 3: Handle last partial subtree (becomes new currentSubtree)
	lastStart := numFullSubtrees * subtreeSize
	if lastCount > 0 {
		st := emptySt
		if st == nil {
			var err error
			if st, err = stp.newSubtree(subtreeSize); err != nil {
				return err
			}
		}

		for _, node := range remainingNodes[lastStart:] {
			if err := st.AddNode(node.Hash, node.Fee, node.SizeInBytes); err != nil {
				return err
			}
		}

		stp.currentSubtree.Store(st)
	} else if currentSt == nil && emptySt == nil {
		// All nodes consumed into full subtrees, create empty currentSubtree
		st, err := stp.newSubtree(subtreeSize)
		if err != nil {
			return err
		}
		stp.currentSubtree.Store(st)
	}

	stp.updateChainedSubtreeCounts()
	return nil
}

// updateChainedSubtreeCounts recalculates chainedSubtreeCount and chainedSubtreesTotalSize
// from the current chainedSubtrees slice. Used after bulk operations that modify chainedSubtrees directly.
func (stp *SubtreeProcessor) updateChainedSubtreeCounts() {
	stp.chainedSubtreeCount.Store(int32(len(stp.chainedSubtrees)))
	var totalSize uint64
	for _, st := range stp.chainedSubtrees {
		totalSize += st.SizeInBytes
	}
	stp.chainedSubtreesTotalSize.Store(totalSize)
}

// AddBatch adds a batch of transaction nodes to the processor queue
// unconditionally. This path bypasses the capacity bound but, like
// AddBatchBounded, reserves its items before publishing so it upholds the
// queueLength >= published-outstanding invariant; callers needing the bound must
// use AddBatchBounded.
//
// Its only non-test caller is the teranodecli subtree benchmark, which drives the
// processor directly and wants no cap. The ingest handlers must use AddBatchBounded:
// this method is what the queue bound exists to keep them away from.
//
// Parameters:
//   - nodes: Transaction nodes to add
//   - txInpoints: Parent transaction references for each node
func (stp *SubtreeProcessor) AddBatch(nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints) {
	// A transaction a recently applied block mined stays out (recent_mined_sets.go).
	nodes, txInpoints, _, _, checkedSeq := stp.filterHandOff(nodes, txInpoints, nil, nil)
	if len(nodes) == 0 {
		return
	}

	stp.queue.enqueueCheckedBatch(nodes, txInpoints, checkedSeq)
}

// AddBatchBounded offers a batch to the queue under the configured bounds and reports which
// bound refused it, if one did. inBlock marks transactions that arrived inside a block: the
// in-memory transaction limit does not refuse them and the ingest queue bound still does.
//
// Parameters:
//   - nodes: Transaction nodes to add
//   - txInpoints: Parent transaction references for each node
//   - inBlock: Whether the transactions arrived inside a block
//   - validatedHeights: Height each node was validated at, or nil when untagged
//
// Returns:
//   - Admission: Admitted, or the bound that refused the batch
func (stp *SubtreeProcessor) AddBatchBounded(nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints, inBlock bool, validatedHeights []uint32) Admission {
	return stp.AddPositionedBatchBounded(nodes, txInpoints, inBlock, validatedHeights, nil)
}

// AddPositionedBatchBounded is AddBatchBounded for a batch whose transactions carry their lane
// positions (util/lane), positions[i] for nodes[i] and the zero value for none, at
// utxostore_laneMigration shadow and lanes. The positions travel with the transactions into the
// pool, where the lane bitmaps and, at lanes, the positions files of the sealed subtrees are built
// from them. A nil positions is AddBatchBounded.
func (stp *SubtreeProcessor) AddPositionedBatchBounded(nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints, inBlock bool, validatedHeights []uint32, positions []lane.TxPositions) Admission {
	// A transaction a recently applied block mined stays out (recent_mined_sets.go), with its
	// position. A batch left empty is admitted: block assembly has nothing to hold for it.
	nodes, txInpoints, validatedHeights, positions, checkedSeq := stp.filterHandOff(nodes, txInpoints, validatedHeights, positions)
	if len(nodes) == 0 {
		return Admitted
	}

	return stp.queue.enqueueCheckedBatchBounded(nodes, txInpoints, inBlock, validatedHeights, positions, checkedSeq)
}

// heldBase is the count of transactions the subtrees hold, and of those the running cap keeps
// dropped, which the queue's in-memory limit adds the queued and dequeued items to. A dropped
// entry keeps a transaction's node and parents in memory, and with a stalled tip nothing else
// bounds how many arrivals spending a dropped transaction it records. During a load of the unmined
// transactions it reports at least the limit. The load raises txCount one transaction at a time, so a producer reading it
// early in the load would see almost nothing held, fill the queue up to the limit, and the load
// would then add the rest on top. Reading full instead refuses mempool ingest as held until the
// load completes and makes Kafka backpressure pause rather than drop. Block transactions stay
// exempt from the limit.
func (stp *SubtreeProcessor) heldBase() int64 {
	stp.heldTransferMu.RLock()
	count := int64(stp.txCount.Load()) + stp.capDroppedCount.Load() // nolint:gosec
	if stp.heldReadHook != nil {
		stp.heldReadHook()
	}
	stp.heldTransferMu.RUnlock()

	if stp.unminedLoading.Load() > 0 {
		return max(count, stp.queue.maxHeld)
	}

	return count
}

// SetUnminedLoading marks the start (true) or end (false) of a load or reload of the unmined
// transactions. Calls nest, because a reset runs a reload inside itself. An end without a start
// leaves the count at zero.
func (stp *SubtreeProcessor) SetUnminedLoading(loading bool) {
	if loading {
		stp.unminedLoading.Add(1)

		return
	}

	for {
		current := stp.unminedLoading.Load()
		if current <= 0 {
			stp.logger.Warnf("[SubtreeProcessor] SetUnminedLoading(false) with no load in progress; a caller ended a hold it did not start, which would otherwise end another caller's hold")

			return
		}

		if stp.unminedLoading.CompareAndSwap(current, current-1) {
			return
		}
	}
}

// UnminedLoading reports whether a load or reload of the unmined transactions holds the held
// count full.
func (stp *SubtreeProcessor) UnminedLoading() bool {
	return stp.unminedLoading.Load() > 0
}

// HeldCount returns the transactions held in memory: queued, dequeued but not yet counted, already
// in subtrees, and kept dropped by the running cap. It reads atomics, and waits only while the running
// cap records a move between the pool and its dropped set (heldBase), never on the main loop or a
// store call, so a monitoring goroutine can call it.
//
// Returns:
//   - int64: Transactions held in memory
func (stp *SubtreeProcessor) HeldCount() int64 {
	return stp.queue.heldCount()
}

// AddDirectly adds a transaction node directly to the subtree processor without going through the queue.
// It is used for transactions that are already known to be valid and should be added immediately.
// This is useful for transactions that are part of the current block being processed.
//
// Parameters:
//   - node: Transaction node to add
//   - txInpoints: Transaction inpoints for the node
//   - skipNotification: Whether to skip notification of new subtrees
//
// Returns:
//   - error: Any error encountered during addition
func (stp *SubtreeProcessor) AddDirectly(node *subtreepkg.Node, txInpoints *subtreepkg.TxInpoints, skipNotification bool) error {
	return stp.addDirectly(node, txInpoints, skipNotification, true)
}

// AddDirectlyReportOnly behaves like AddDirectly, except a disk tx map error
// pending when the node has otherwise been placed successfully is logged and
// counted rather than failing the call. Used when this add is part of
// reset's postProcess reload: by the time postProcess runs, reset has already
// committed (cleared the maps, moved the header to the target tip), so there
// is no "not applied" state left to fail back to - see reset's own handling
// via reportOrJoinDiskTxMapErr for the same reasoning applied to reset
// itself.
func (stp *SubtreeProcessor) AddDirectlyReportOnly(node *subtreepkg.Node, txInpoints *subtreepkg.TxInpoints, skipNotification bool) error {
	return stp.addDirectly(node, txInpoints, skipNotification, false)
}

// AddDirectlyAt is AddDirectly, or with reportOnly AddDirectlyReportOnly, keeping the tx's lane
// positions (util/lane) with its inpoints; the zero value keeps none.
func (stp *SubtreeProcessor) AddDirectlyAt(node *subtreepkg.Node, txInpoints *subtreepkg.TxInpoints, positions lane.TxPositions, skipNotification, reportOnly bool) error {
	return stp.addDirectlyAt(node, txInpoints, positions, skipNotification, !reportOnly)
}

func (stp *SubtreeProcessor) addDirectly(node *subtreepkg.Node, txInpoints *subtreepkg.TxInpoints, skipNotification bool, failOnMapErr bool) (err error) {
	return stp.addDirectlyAt(node, txInpoints, lane.TxPositions{}, skipNotification, failOnMapErr)
}

func (stp *SubtreeProcessor) addDirectlyAt(node *subtreepkg.Node, txInpoints *subtreepkg.TxInpoints, positions lane.TxPositions, skipNotification bool, failOnMapErr bool) (err error) {
	// Same load-path boundary as AddNodesDirectly (both add directly to the
	// processor, bypassing the queue): report tx map storage errors once the
	// node is placed, so a stale error never leaks to a later call, and a
	// failure here never leaves its own error pending either.
	if failOnMapErr {
		defer stp.failOrJoinDiskTxMapErrForLoad("AddDirectly", &err)
	} else {
		defer stp.reportOrJoinDiskTxMapErr("AddDirectlyReportOnly", &err)
	}

	if err = stp.addNodeAt(*node, txInpoints, positions, skipNotification); err != nil {
		return errors.NewProcessingError("error adding node directly to subtree", err)
	}

	stp.txCount.Add(1)

	return nil
}

// AddNodesDirectly adds a batch of unmined transactions directly to the processor without going through the queue.
// It performs parallel filtering/insertion into currentTxMap and sequential insertion into subtrees.
// This bypasses the queue and is useful for bulk loading transactions at startup.
//
// Parameters:
//   - txs: Unmined transactions to add
//   - skipNotification: Whether to skip notification of new subtrees
//
// Returns:
//   - error: Any error encountered during addition
func (stp *SubtreeProcessor) AddNodesDirectly(txs []*utxostore.UnminedTransaction, skipNotification bool) error {
	return stp.addNodesDirectly(txs, skipNotification, true)
}

// AddNodesDirectlyReportOnly behaves like AddNodesDirectly, except a disk tx
// map error pending when the batch has otherwise been placed successfully is
// logged and counted rather than failing the call. See AddDirectlyReportOnly
// for why: this is for reset's postProcess reload, which runs after reset has
// already committed.
func (stp *SubtreeProcessor) AddNodesDirectlyReportOnly(txs []*utxostore.UnminedTransaction, skipNotification bool) error {
	return stp.addNodesDirectly(txs, skipNotification, false)
}

func (stp *SubtreeProcessor) addNodesDirectly(txs []*utxostore.UnminedTransaction, skipNotification bool, failOnMapErr bool) (err error) {
	if len(txs) == 0 {
		return nil
	}

	// Report tx map storage errors once every node is placed, so a stale error
	// never leaks to a later call (on failure it is joined into this call's
	// own error instead). On success, a pending error fails the call only when
	// failOnMapErr: the map may be partially populated, and a restart reloads
	// it. When called as part of reset's postProcess reload, reset has
	// already committed, so a pending error there is logged and counted
	// instead (see AddDirectlyReportOnly).
	if failOnMapErr {
		defer stp.failOrJoinDiskTxMapErrForLoad("AddNodesDirectly", &err)
	} else {
		defer stp.reportOrJoinDiskTxMapErr("AddNodesDirectlyReportOnly", &err)
	}

	currentItemsPerFile := int(stp.currentItemsPerFile.Load())
	currentSubtree := stp.currentSubtree.Load()
	addedCount := uint64(0)

	// Ensure we have a subtree
	if currentSubtree == nil {
		newSubtree, err := subtreepkg.NewTreeByLeafCount(currentItemsPerFile)
		if err != nil {
			return errors.NewProcessingError("error creating new subtree", err)
		}
		stp.currentSubtree.Store(newSubtree)
		currentSubtree = newSubtree

		// This is the first subtree for this block - we need a coinbase placeholder
		if err = currentSubtree.AddCoinbaseNode(); err != nil {
			return errors.NewProcessingError("error adding coinbase placeholder", err)
		}
		addedCount++
	}

	// before capSize and the predicted subtree indexes below, which both start from the open subtree
	if err = stp.rotateFullOpenSubtree(stp.processorContext(), skipNotification); err != nil {
		return errors.NewProcessingError("error rotating a full open subtree", err)
	}

	currentSubtree = stp.currentSubtree.Load()
	capSize := subtreeLeafCount(currentSubtree)

	// Phase 1: Parallel insertion into currentTxMap using 1024 batches
	const numWorkers = 1024
	currentTxMap := stp.currentTxMap
	txCount := len(txs)

	// With a DiskTxMap, every tx's subtree index is known before it is placed
	// (fill and size are fixed for the whole call), so it is written with the
	// entry instead of being read back and rewritten when its subtree completes.
	diskMap, _ := currentTxMap.(*DiskTxMap)
	if diskMap != nil {
		predictSubtreeIndexes(txs, len(stp.chainedSubtrees), len(currentSubtree.Nodes), capSize)
	}

	if txCount > 0 {
		var filterWg sync.WaitGroup

		// Calculate batch size per worker
		batchSize := (txCount + numWorkers - 1) / numWorkers

		for w := 0; w < numWorkers; w++ {
			start := w * batchSize
			if start >= txCount {
				break
			}
			end := start + batchSize
			if end > txCount {
				end = txCount
			}

			filterWg.Add(1)
			go func(startIdx, endIdx int) {
				defer filterWg.Done()

				if diskMap != nil {
					diskMap.SetBatch(txs[startIdx:endIdx])
					return
				}

				for i := startIdx; i < endIdx; i++ {
					// LanePosition is 0, kept as nothing, unless the reload ran at
					// utxostore_laneMigration shadow or lanes, and ParentLanePositions is set only at lanes.
					currentTxMap.SetAt(txs[i].Hash, txs[i].TxInpoints, lane.TxPositions{Own: txs[i].LanePosition, Parents: txs[i].ParentLanePositions})
				}
			}(start, end)
		}

		filterWg.Wait()
	}

	// Phase 2: Sequential insertion into subtrees (single-threaded)
	if diskMap != nil {
		stp.subtreeIndexesPredicted.Store(true)
		defer stp.subtreeIndexesPredicted.Store(false)
	}

	for _, tx := range txs {
		// Add to current subtree
		if err := currentSubtree.AddSubtreeNodeWithoutLock(*tx.Node); err != nil {
			return errors.NewProcessingError("AddNodesDirectly: error adding node to subtree: %s", err)
		}

		stp.recordLanePosition(currentSubtree, tx.LanePosition)

		addedCount++

		// Check if subtree is complete
		if len(currentSubtree.Nodes) >= capSize {
			if err := stp.processCompleteSubtree(skipNotification); err != nil {
				return errors.NewProcessingError("error processing complete subtree", err)
			}

			currentSubtree = stp.currentSubtree.Load()
			capSize = subtreeLeafCount(currentSubtree)
		}
	}

	if addedCount > 0 {
		stp.txCount.Add(addedCount)
	}

	return nil
}

// flushDiskTxMapWriters writes out the disk tx maps' buffered payloads so a
// pre-commit diskTxMapErr() check can see failures for writes this operation
// itself just made. Payloads are buffered per log segment and only written
// when a buffer fills or on an explicit flush (see disk_tx_map.go), so a
// naked diskTxMapErr() call cannot see a write failure for them. Without
// this, an operation can commit while some of its own entries silently never
// reached disk - the index still claims they exist, but every later Get for
// them fails.
//
// diskTxMap is the map this operation writes into (after any
// resetSubtreeState swap/allocation). diskTxMapAnchor is written too:
// moveBackBlockBulkBuild writes moved-back transactions into what becomes the
// anchor during a multi-block reorg. diskTxMapShadow is read-only during the
// operation.
func (stp *SubtreeProcessor) flushDiskTxMapWriters() {
	if stp.diskTxMap != nil {
		_ = stp.diskTxMap.Flush()
	}

	if stp.diskTxMapAnchor != nil && stp.diskTxMapAnchor != stp.diskTxMap {
		_ = stp.diskTxMapAnchor.Flush()
	}
}

// diskTxMapErr returns, and clears, the storage errors the disk-backed tx maps
// recorded since the last call. Map operations have no error return and
// payload writes are buffered, so operations check this when they finish: a
// failure fails the operation that observes it and the processor keeps
// running.
//
// A non-nil result also requests a reset, wherever it is drained. The drain
// can't tell whether the error came from the draining operation's own writes
// (which its rollback undoes) or from an earlier write that never reached
// disk, whose phantom survives any rollback and would fail every retry; only
// a reset cures that. reset's post-rotation stale drain is the one exception:
// it uses takeDiskTxMapErrs.
//
// Also checks diskTxMapAnchor: during a multi-block reorg (disableCurrentTxMapPool),
// resetSubtreeState keeps the map it displaced there instead of swapping it into
// diskTxMapShadow, and processRemainderTxHashes reads the step's remainder from
// it. Without checking it here, a read error against the anchor, or a failed
// flush of the move-back's writes into it, would stay invisible to the step's
// own pre-commit check, surfacing only once the map is closed - past the point
// where failing (and rolling back) would still have been correct.
func (stp *SubtreeProcessor) diskTxMapErr() error {
	err := stp.takeDiskTxMapErrs()
	if err != nil {
		stp.requestReset("disk_tx_map_err")
	}

	return err
}

// takeDiskTxMapErrs is diskTxMapErr without the reset request.
func (stp *SubtreeProcessor) takeDiskTxMapErrs() error {
	var errs []error

	if stp.diskTxMap != nil {
		if err := stp.diskTxMap.TakeErr(); err != nil {
			errs = append(errs, err)
		}
	}

	if stp.diskTxMapShadow != nil {
		if err := stp.diskTxMapShadow.TakeErr(); err != nil {
			errs = append(errs, err)
		}
	}

	if stp.diskTxMapAnchor != nil {
		if err := stp.diskTxMapAnchor.TakeErr(); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) == 0 {
		return nil
	}

	return errors.Join(errs...)
}

// joinDiskTxMapErrOnFailure folds any pending disk tx map error into *errPtr
// when the operation is already failing, so a failed operation's own storage
// cause is never hidden and never left pending for whatever succeeds next to
// have it misattributed. Left untouched on success: handlers with a distinct
// commit point (moveForwardBlock, reorgBlocks) are responsible for their own
// pre-commit check and post-commit reporting — see
// reportOrJoinDiskTxMapErr for the operations that report unconditionally.
func (stp *SubtreeProcessor) joinDiskTxMapErrOnFailure(errPtr *error) {
	if *errPtr == nil {
		return
	}

	if mapErr := stp.diskTxMapErr(); mapErr != nil {
		*errPtr = errors.Join(*errPtr, mapErr)
	}
}

// reportOrJoinDiskTxMapErr drains pending disk tx map errors at the end of an
// operation that has (or has not) already committed its state change.
//
//   - If the operation is already failing (*errPtr != nil), the map error is
//     folded in so the caller sees the full picture.
//   - If the operation succeeded, the map error arrived at or after that
//     operation's commit point: the state change is already applied and cannot
//     be rolled back, so turning success into failure here would desync a
//     caller that treats an error as "not applied". Log and count it instead.
//
// where identifies the call site for the log line and the
// prometheusSubtreeProcessorDiskTxMapErrors counter. joined reports that a map
// error was folded into the failure.
func (stp *SubtreeProcessor) reportOrJoinDiskTxMapErr(where string, errPtr *error) (joined bool) {
	mapErr := stp.diskTxMapErr()
	if mapErr == nil {
		return false
	}

	if *errPtr != nil {
		*errPtr = errors.Join(*errPtr, mapErr)
		return true
	}

	stp.logDiskTxMapErr(where, mapErr)
	stp.requestReset(where)

	return false
}

// logDiskTxMapErr logs and counts a disk tx map error observed after its
// operation's commit point, where the state change is already applied and
// there is nothing left to fail. where identifies the call site for the log
// line and the prometheusSubtreeProcessorDiskTxMapErrors counter.
func (stp *SubtreeProcessor) logDiskTxMapErr(where string, mapErr error) {
	prometheusSubtreeProcessorDiskTxMapErrors.WithLabelValues(where).Inc()
	stp.logger.Errorf("[SubtreeProcessor][%s] disk tx map storage error after commit: %v", where, mapErr)
}

// drainAndLogDiskTxMapErr drains pending disk tx map errors and logs/counts
// them unconditionally (see logDiskTxMapErr), and requests a reset: this is a
// genuine post-commit storage error, so the write it came from may never have
// reached disk while the filter still claims it exists (a phantom). Used at
// points that are always past a commit: whatever caused the error cannot be
// un-applied by failing the caller, and only a reset - reloading from the
// UTXO store - can cure the phantom.
func (stp *SubtreeProcessor) drainAndLogDiskTxMapErr(where string) {
	if mapErr := stp.diskTxMapErr(); mapErr != nil {
		stp.logDiskTxMapErr(where, mapErr)
		stp.requestReset(where)
	}
}

// requestReset records that a post-commit disk tx map storage error was
// observed and a reset should be requested. Idempotent: a reset already
// pending (not yet taken by TakeResetRequested) is left alone, so a run of
// post-commit errors - e.g. a persistent disk fault hitting every dequeue -
// queues at most one reset instead of storming BlockAssembler.Reset.
func (stp *SubtreeProcessor) requestReset(where string) {
	if stp.diskTxMapResetRequested.CompareAndSwap(false, true) {
		stp.logger.Warnf("[SubtreeProcessor][%s] disk tx map storage error may have left phantom entries; requesting a block assembly reset", where)
	}
}

// TakeResetRequested reports, and clears, whether a post-commit disk tx map
// storage error requested a reset since the last call. BlockAssembler polls
// this on every heartbeat tick of its main loop - the single reader for every
// call site that can observe such an error (moveForwardBlock, reorgBlocks,
// dequeue, removeTx, Stop, reset's own reload) - and, on true, requests its
// own reset (BlockAssembler.Reset), which reloads unmined transactions from
// the UTXO store - the source of truth - curing any phantom the storage error
// left behind.
func (stp *SubtreeProcessor) TakeResetRequested() bool {
	return stp.diskTxMapResetRequested.CompareAndSwap(true, false)
}

// TakeDrainResetRequested reports, and clears, whether the work deferred past
// a MoveForwardBlock response failed and a reset should be requested.
func (stp *SubtreeProcessor) TakeDrainResetRequested() bool {
	return stp.drainResetRequested.CompareAndSwap(true, false)
}

// reportDiskTxMapCloseWarn logs and counts m's pending Close warning (see
// DiskTxMap.TakeCloseWarn), if any. Call this right after m.Clear(): by the
// time Clear records one, the rotation itself has already succeeded (only
// the discarded generation's own Close failed), so it is always a benign
// cleanup failure - never fed into the operation-failing diskTxMapErr path.
func (stp *SubtreeProcessor) reportDiskTxMapCloseWarn(m *DiskTxMap, where string) {
	if m == nil {
		return
	}

	if warnErr := m.TakeCloseWarn(); warnErr != nil {
		stp.logDiskTxMapErr(where, warnErr)
	}
}

// failOrJoinDiskTxMapErrForLoad drains pending disk tx map errors at the end of
// a bulk-load operation (AddNodesDirectly, AddDirectly). Unlike
// reportOrJoinDiskTxMapErr, a pending error on an otherwise successful load
// fails the call: these paths run before block assembly is fully up (or via
// direct API calls with no in-flight block to desync), and the map may be
// partially populated, so surfacing the failure to the caller — who can retry
// or restart — is safer than silently continuing with missing entries.
func (stp *SubtreeProcessor) failOrJoinDiskTxMapErrForLoad(where string, errPtr *error) {
	mapErr := stp.diskTxMapErr()
	if mapErr == nil {
		return
	}

	if *errPtr != nil {
		*errPtr = errors.Join(*errPtr, mapErr)
		return
	}

	*errPtr = errors.NewStorageError("[%s] disk tx map storage error", where, mapErr)
}

// FlushDiskTxMapForLoad flushes the disk tx map writers and reports any
// pending storage error. Call this once after an entire bulk load has
// finished (loadUnminedTransactions, loadUnminedTransactionsWithDiskSort),
// not per AddDirectly/AddNodesDirectly call: those calls' own deferred
// boundary check only sees errors an earlier automatic flush (at
// logBufferSize) already surfaced, so the writes below that
// threshold - which every load's tail leaves unflushed, and which the
// disk-sort path (one AddDirectly per tx) leaves unflushed after every
// single call - are otherwise never checked. Flushing here once, after the
// whole load, catches that tail without forcing a flush on every
// AddDirectly call.
//
// isReload has the same meaning as elsewhere: false fails the call (the
// startup load still has a "not applied" state to fail back to); true only
// logs and counts (reset's report-only reload, which runs after reset has
// already committed).
func (stp *SubtreeProcessor) FlushDiskTxMapForLoad(where string, isReload bool) (err error) {
	stp.flushDiskTxMapWriters()

	if isReload {
		stp.reportOrJoinDiskTxMapErr(where, &err)
	} else {
		stp.failOrJoinDiskTxMapErrForLoad(where, &err)
	}

	return err
}

// predictSubtreeIndexes stamps each tx's TxInpoints.SubtreeIndex with the
// chained subtree it will land in when appended in order (stored as
// chainedIdx+1, the DiskTxMap convention): the current subtree holds fill of
// capSize nodes and becomes chained index chained. Txs landing in the subtree
// left incomplete get that subtree's future index. It is a hint, verified on
// use, so a later change to the chain only costs a fallback scan.
func predictSubtreeIndexes(txs []*utxostore.UnminedTransaction, chained, fill, capSize int) {
	for i, tx := range txs {
		if tx.TxInpoints == nil {
			continue
		}

		tx.TxInpoints.SubtreeIndex = int16(chained + (fill+i)/capSize + 1) //nolint:gosec // wraps like the per-subtree update's int16 conversion
	}
}

// Remove prevents a transaction from being processed from the queue into a subtree, and removes it if already present.
// This can only take place before the delay time in the queue has passed.
//
// Parameters:
//   - ctx: Context for the removal operation
//   - hash: Hash of the transaction to remove
//
// Returns:
//   - error: Any error encountered during removal
func (stp *SubtreeProcessor) Remove(ctx context.Context, hash chainhash.Hash) error {
	// add to the removeMap to make sure it gets removed if processing
	// or if it comes in later after cleaning the subtrees
	if err := stp.removeMap.Put(hash, 1); err != nil {
		return errors.NewProcessingError("error adding tx to remove map", err)
	}

	// send a remove request to the subtree processor, respecting context cancellation
	go func() {
		select {
		case stp.removeTxCh <- hash:
			// Successfully sent
		case <-ctx.Done():
			// Context cancelled, don't block
			return
		}
	}()

	return nil
}

// locateTxInSubtrees finds hash in the current subtree or one of the chained
// subtrees, returning the node index within that subtree, which chained
// subtree it was found in (-1 if it was found in the current subtree, or if
// it was not found at all, in which case foundIndex is also -1), and the
// TxInpoints value that was already fetched from currentTxMap while resolving
// the shortcut below (nil if the shortcut didn't run, so the caller must fetch
// it itself if needed).
//
// When DiskTxMap is active, currentTxMap.SubtreeIndex (stored as chainedIdx+1,
// so >0 means assigned) gives an O(1) shortcut straight to the chained subtree
// that holds the hash, avoiding a linear scan across every chained subtree.
// Otherwise, or if that lookup misses, it falls back to scanning them all.
func (stp *SubtreeProcessor) locateTxInSubtrees(hash chainhash.Hash) (foundIndex, foundSubtreeIndex int, inpoints *subtreepkg.TxInpoints, positions lane.TxPositions) {
	foundIndex = stp.currentSubtree.Load().NodeIndex(hash)
	foundSubtreeIndex = -1

	if foundIndex == -1 {
		if stp.diskTxMap != nil && !stp.disableSubtreeIndexShortcut {
			if fetched, fetchedPositions, found := stp.getWithLanePosition(hash); found {
				inpoints = fetched
				positions = fetchedPositions

				if fetched.SubtreeIndex > 0 {
					chainedIdx := int(fetched.SubtreeIndex - 1)
					if chainedIdx < len(stp.chainedSubtrees) {
						idx := stp.chainedSubtrees[chainedIdx].NodeIndex(hash)
						if idx >= 0 {
							foundSubtreeIndex = chainedIdx
							foundIndex = idx
						}
					}
				}
			}
		}

		// Fallback: linear scan (when DiskTxMap is not active or SubtreeIndex lookup missed)
		if foundIndex == -1 {
			for subtreeIndex, subtree := range stp.chainedSubtrees {
				// a hash lives in at most one subtree (addNode dedupes via currentTxMap),
				// so the first hit is the only hit - stop before building node indexes
				// for every subtree after it
				if idx := subtree.NodeIndex(hash); idx >= 0 {
					foundSubtreeIndex = subtreeIndex
					foundIndex = idx

					break
				}
			}
		}
	}

	return foundIndex, foundSubtreeIndex, inpoints, positions
}

func (stp *SubtreeProcessor) removeTxFromSubtrees(ctx context.Context, hash chainhash.Hash) error {
	_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "removeTxFromSubtrees",
		tracing.WithParentStat(stp.stats),
		tracing.WithHistogram(prometheusSubtreeProcessorRemoveTx),
		tracing.WithDebugLogMessage(stp.logger, "[SubtreeProcessor][removeTxFromSubtrees][%s] removing transaction from subtrees", hash),
	)

	defer deferFn()

	// find the transaction in the current and all chained subtrees
	foundIndex, foundSubtreeIndex, txInpoints, positions := stp.locateTxInSubtrees(hash)

	if foundIndex >= 0 {
		// Save to deleted backup map before removing (for Server fallback during async storage).
		// locateTxInSubtrees already fetched this from currentTxMap when the shortcut ran;
		// only fetch it again if it didn't (in-memory map, or found in the current subtree).
		if txInpoints == nil {
			txInpoints, positions, _ = stp.getWithLanePosition(hash)
		}

		if txInpoints != nil {
			stp.deletedTxs.Set(hash, DeletedTx{Inpoints: *txInpoints, Positions: positions})
		}

		// the open subtree's recorded lane positions lose the removed tx's (lane_bitmaps.go)
		var (
			lanePosition      uint64
			lanePositionKnown bool
		)

		if stp.keepsLaneBitmaps() && foundSubtreeIndex == -1 {
			lanePosition, lanePositionKnown = stp.poolLanePosition(hash)
		}

		stp.currentTxMap.Delete(hash)

		// we found the transaction in a subtree
		if foundSubtreeIndex == -1 {
			// it was found in the current tree. Duplicate before mutating (mirroring the
			// chained-subtree branch below) so any precomputed mining-data snapshot holding
			// the original stays safe for concurrent reads. Further processing is not needed,
			// as the subtrees in chainedSubtrees are older than the current subtree.
			originalSubtree := stp.currentSubtree.Load()
			currentSubtree, err := duplicateKeepingCapacity(originalSubtree)
			if err != nil {
				return errors.NewProcessingError("[SubtreeProcessor][removeTxFromSubtrees][%s] error copying current subtree", hash.String(), err)
			}

			if err := currentSubtree.RemoveNodeAtIndex(foundIndex); err != nil {
				return errors.NewProcessingError("[SubtreeProcessor][removeTxFromSubtrees][%s] error removing node from current subtree", hash.String(), err)
			}

			stp.currentSubtree.Store(currentSubtree)
			stp.recordLaneMemberRemoved(originalSubtree, currentSubtree, lanePosition, lanePositionKnown)
			// an mmap-backed original is released when the next block commits
			stp.retireSubtrees(originalSubtree)

			return nil
		}

		// it was found in a chained subtree, remove it from there and chain the subtrees again from the point it was removed
		// this is a bit more complex, as we need to remove the transaction from the subtree it is in and then make sure
		// the subtrees are chained correctly again

		// Deep copy the subtree before mutating so that any precomputed mining data
		// snapshot that holds a pointer to the original remains safe for concurrent reads.
		originalChainedSubtree := stp.chainedSubtrees[foundSubtreeIndex]
		stp.chainedSubtrees[foundSubtreeIndex] = originalChainedSubtree.Duplicate()
		// an mmap-backed original is released when the next block commits
		stp.retireSubtrees(originalChainedSubtree)

		if err := stp.chainedSubtrees[foundSubtreeIndex].RemoveNodeAtIndex(foundIndex); err != nil {
			return errors.NewProcessingError("[SubtreeProcessor][removeTxFromSubtrees][%s] error removing node from subtree", hash.String(), err)
		}

		// all the chained subtrees should be complete, as we now have a hole in the one we just removed from
		// we need to fill them up all again, including the current subtree
		if err := stp.reChainSubtrees(foundSubtreeIndex); err != nil {
			return errors.NewProcessingError("[SubtreeProcessor][removeTxFromSubtrees][%s] error rechaining subtrees", hash.String(), err)
		}
	}

	return nil
}

// removeTxsFromSubtrees removes multiple transactions from the subtrees.
// It finds each transaction in the current and chained subtrees, removes it, and then rechains the subtrees if necessary.
// This is not thread-safe. You should not be doing other subtree
// operations while this is running.
//
// Parameters:
//   - ctx: Context for the operation
//   - hashes: Slice of transaction hashes to remove
//
// Returns:
//   - error: Any error encountered during removal
func (stp *SubtreeProcessor) removeTxsFromSubtrees(ctx context.Context, hashes []chainhash.Hash) error {
	_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "removeTxsFromSubtrees",
		tracing.WithParentStat(stp.stats),
		tracing.WithHistogram(prometheusSubtreeProcessorRemoveTx),
		tracing.WithLogMessage(stp.logger, "[SubtreeProcessor][removeTxsFromSubtrees] removing %d transactions from subtrees", len(hashes)),
	)

	defer deferFn()

	// Every hash is located before any subtree changes, so each lookup reads a node index that
	// matches its subtree. Each subtree touched is then copied once, so a precomputed mining-data
	// snapshot holding the original stays safe for concurrent reads, and its nodes are removed from the
	// highest index down: RemoveNodeAtIndex shifts only the nodes after the one it removes. A copy per
	// removed hash cost a whole subtree copy for each, which a bulk removal (the running cap's
	// descendants, dropPooledDescendants) multiplied.
	var currentIdx []int

	chainedIdx := make(map[int][]int)

	for _, hash := range hashes {
		// find the transaction in the current and all chained subtrees
		foundIndex, foundSubtreeIndex, txInpoints, positions := stp.locateTxInSubtrees(hash)
		if foundIndex < 0 {
			continue
		}

		// Save to deleted backup map before removing (for Server fallback during async storage).
		// locateTxInSubtrees already fetched this from currentTxMap when the shortcut ran;
		// only fetch it again if it didn't (in-memory map, or found in the current subtree).
		if txInpoints == nil {
			txInpoints, positions, _ = stp.getWithLanePosition(hash)
		}

		if txInpoints != nil {
			stp.deletedTxs.Set(hash, DeletedTx{Inpoints: *txInpoints, Positions: positions})
		}
		stp.currentTxMap.Delete(hash)

		if foundSubtreeIndex == -1 {
			currentIdx = append(currentIdx, foundIndex)
		} else {
			chainedIdx[foundSubtreeIndex] = append(chainedIdx[foundSubtreeIndex], foundIndex)
		}
	}

	// Nothing matched, so there is no hole to fill: skip the O(N) rebuild (which would
	// also needlessly replace every subtree pointer and invalidate mining snapshots).
	if len(currentIdx) == 0 && len(chainedIdx) == 0 {
		return nil
	}

	if len(currentIdx) != 0 {
		// a plain copy is enough: the trailing reChainSubtrees(0) rebuilds at the leaf count and
		// retires what it replaces
		originalSubtree := stp.currentSubtree.Load()
		currentSubtree := originalSubtree.Duplicate()

		if err := removeNodesAtIndexes(currentSubtree, currentIdx); err != nil {
			return errors.NewProcessingError("[SubtreeProcessor][removeTxsFromSubtrees] error removing nodes from current subtree", err)
		}

		stp.currentSubtree.Store(currentSubtree)
		// an mmap-backed original is released when the next block commits
		stp.retireSubtrees(originalSubtree)
	}

	for subtreeIndex, indexes := range chainedIdx {
		originalChainedSubtree := stp.chainedSubtrees[subtreeIndex]
		stp.chainedSubtrees[subtreeIndex] = originalChainedSubtree.Duplicate()
		// an mmap-backed original is released when the next block commits
		stp.retireSubtrees(originalChainedSubtree)

		if err := removeNodesAtIndexes(stp.chainedSubtrees[subtreeIndex], indexes); err != nil {
			return errors.NewProcessingError("[SubtreeProcessor][removeTxsFromSubtrees] error removing nodes from chained subtree %d", subtreeIndex, err)
		}
	}

	// all the chained subtrees should be complete, as we now have a hole in the one we just removed from
	// we need to fill them up all again, including the current subtree
	if err := stp.reChainSubtrees(0); err != nil {
		return errors.NewProcessingError("[SubtreeProcessor][removeTxsFromSubtrees] error rechaining subtrees", err)
	}

	return nil
}

// removeNodesAtIndexes removes the nodes at indexes from st, highest first, so each index still names
// the node it was found at; a repeated index is removed once.
func removeNodesAtIndexes(st *subtreepkg.Subtree, indexes []int) error {
	slices.Sort(indexes)
	indexes = slices.Compact(indexes)

	for i := len(indexes) - 1; i >= 0; i-- {
		if err := st.RemoveNodeAtIndex(indexes[i]); err != nil {
			return err
		}
	}

	return nil
}

// reChainSubtrees will cycle through all subtrees from the given index and create new subtrees from the nodes
// in the same order as they were before. This is not thread safe. You should not be doing other subtree
// operations while this is running.
//
// Parameters:
//   - fromIndex: Starting index for rechaining
//
// Returns:
//   - error: Any error encountered during rechaining
func (stp *SubtreeProcessor) reChainSubtrees(fromIndex int) error {
	// copy the original subtrees from the given index into a new structure. A real copy:
	// slicing chainedSubtrees would share its backing array, which the rebuilt subtrees are
	// appended into below, overwriting the originals before they are read and retired
	originalSubtrees := make([]*subtreepkg.Subtree, 0, len(stp.chainedSubtrees)-fromIndex+1)
	originalSubtrees = append(originalSubtrees, stp.chainedSubtrees[fromIndex:]...)
	originalSubtrees = append(originalSubtrees, stp.currentSubtree.Load())

	// reset the chained subtrees and the current subtree
	stp.chainedSubtrees = stp.chainedSubtrees[:fromIndex]

	fromIndexInt32, err := safeconversion.IntToInt32(fromIndex)
	if err != nil {
		return errors.NewProcessingError("error converting fromIndex", err)
	}

	stp.chainedSubtreeCount.Store(fromIndexInt32)

	// Recompute total size from remaining chained subtrees
	var totalSize uint64
	for _, st := range stp.chainedSubtrees {
		totalSize += st.SizeInBytes
	}
	stp.chainedSubtreesTotalSize.Store(totalSize)

	// rebuild at the size of this block's subtrees: a blockmaxsize resize or a dynamic size
	// change since the block started leaves currentItemsPerFile different from it, and
	// mixing subtree lengths within a block makes the block invalid
	itemsPerFile := int(stp.currentItemsPerFile.Load())
	if cs := stp.currentSubtree.Load(); cs != nil {
		itemsPerFile = subtreeLeafCount(cs)
	}

	// the current subtree is not closed here: the loop below still reads its nodes, and it
	// is retired with the other replaced subtrees afterwards
	newSubtree, err := stp.newSubtree(itemsPerFile)
	if err != nil {
		return errors.NewProcessingError("error creating new current subtree", err)
	}
	stp.currentSubtree.Store(newSubtree)

	if fromIndex == 0 {
		// Rebuilding from index 0 means the block's first subtree (which carries the
		// coinbase placeholder at Nodes[0]) is part of the rebuild. The re-add loop below
		// skips placeholder nodes, so re-assert the placeholder on the fresh first subtree;
		// otherwise the first real transaction would slide into Nodes[0] and corrupt the
		// coinbase commitment. For fromIndex > 0 the preserved chainedSubtrees[:fromIndex]
		// still hold the placeholder, so the rebuilt tail must not add another one.
		if err = stp.currentSubtree.Load().AddCoinbaseNode(); err != nil {
			return errors.NewProcessingError("error adding coinbase node to new current subtree", err)
		}
	}

	var (
		parents *subtreepkg.TxInpoints
		found   bool
	)

	// The in-memory map appends a record for every insert and only reclaims them at
	// Clear, so a rechain that removed and re-added every tx would copy the whole
	// tail of the map each time. The txs are all in the map already: addNode is
	// given no inpoints, which it takes to mean "already in the map", and nothing
	// is removed, so there is no window for the deletedTxs backup to cover either.
	_, inMemory := stp.currentTxMap.(*SplitTxInpointsMap)

	// Process nodes directly from original subtrees without intermediate storage
	// The disk map path temporarily removes each tx from currentTxMap and
	// immediately re-adds it, to avoid addNode's duplicate detection
	for _, subtree := range originalSubtrees {
		for _, node := range subtree.Nodes {
			if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
				continue
			}

			if inMemory {
				// addNode fails if the map does not hold the tx
				if err = stp.addNode(node, nil, true); err != nil {
					return errors.NewProcessingError(errAddingNodeToSubtree, err)
				}

				continue
			}

			// The tx's lane positions go back with it, so the re-chained subtrees' lane bitmaps
			// still hold it, read with its inpoints. Without lanes nothing more is read.
			var positions lane.TxPositions

			parents, positions, found = stp.getWithLanePosition(node.Hash)
			if !found {
				// this should not happen, but if it does, we need to add the txInpoints to the currentTxMap
				return errors.NewProcessingError("error getting txInpoints from currentTxMap for %s", node.Hash.String())
			}

			// Save to deleted backup before removing (protects brief window during delete-and-readd)
			stp.deletedTxs.Set(node.Hash, DeletedTx{Inpoints: *parents, Positions: positions})

			// Delete from currentTxMap so addNode won't skip it as a duplicate
			stp.currentTxMap.Delete(node.Hash)

			// Re-add the node (adds back to currentTxMap)
			if err = stp.addNodeAt(node, parents, positions, true); err != nil {
				// Restore to currentTxMap to avoid inconsistent state
				stp.currentTxMap.SetAt(node.Hash, parents, positions)
				stp.deletedTxs.Delete(node.Hash)
				return errors.NewProcessingError(errAddingNodeToSubtree, err)
			}

			// Clear from deletedTxs (transaction successfully re-added, no longer deleted)
			stp.deletedTxs.Delete(node.Hash)
		}
	}

	// Retire, not close, the re-chained subtrees: storage workers may still be reading them,
	// which after a blockmaxsize resize is most of the queue
	stp.retireSubtrees(originalSubtrees...)

	// removing a tx can shift a large tx into the first subtree
	stp.blockMaxSizeCheckPending.Store(true)

	return nil
}

// storeAndAnnounceChainedSubtrees sends every chained subtree to newSubtreeChan, which
// stores it in the subtree store and, unless skipNotification is set, announces it, and waits
// until the first wait subtrees are stored; the results of the rest are logged asynchronously.
// Sends happen in a batch before waiting, overlapping send and receive.
//
// With a deadline the wait is for the typed StoreResult of each of the first wait subtrees, and a
// store that failed, was cancelled, or did not finish within deadline of the start of the sends is an
// error, and so is a send that is still blocked then (the queue is full because the stores hang). Without one the wait is for ErrChan, which a write that failed and went to the retry path
// answers with nil; an error raised before the write (a failed DAH update, a serialize error) arrives.
func (stp *SubtreeProcessor) storeAndAnnounceChainedSubtrees(ctx context.Context, caller string, wait int, skipNotification bool, deadline time.Duration) error {
	// subtrees a bulk rebuild chained get their lane bitmaps before they are stored
	stp.ensureLaneBitmaps(stp.chainedSubtrees)

	// With a store queue the reorg's two calls (wait with no announcement, announce with no wait)
	// do not send the chain again: it was sent as it was built.
	if stp.storeQueue != nil && caller == "reorgBlocks" && wait > 0 && skipNotification {
		return stp.awaitQueuedStores(ctx, caller, wait, deadline)
	}

	if stp.storeQueue != nil && caller == "reorgBlocks" && wait == 0 && !skipNotification {
		return stp.announceChainedSubtrees(ctx, caller)
	}

	wait = min(wait, len(stp.chainedSubtrees))

	var results []chan StoreResult

	// expired is nil, and never fires, without a deadline. The timer starts before the sends: a hung
	// store blocks them once the queues are full, and the wait below is never reached.
	var expired <-chan time.Time
	var storeDeadline time.Time

	if deadline > 0 {
		results = make([]chan StoreResult, wait)

		storeDeadline = time.Now().Add(deadline)
		timer := time.NewTimer(time.Until(storeDeadline))
		defer timer.Stop()

		expired = timer.C
	}

	errChs := make([]chan error, len(stp.chainedSubtrees))
	for i, subtree := range stp.chainedSubtrees {
		errChs[i] = make(chan error, 1)
		st := subtree // capture for closure

		var result chan StoreResult
		if i < len(results) {
			results[i] = make(chan StoreResult, 1)
			result = results[i]
		}

		// Respect context cancellation while sending: a full newSubtreeChan
		// buffer during a large (>1000 subtree) reorg must not block this
		// goroutine forever if the consumer has been cancelled. Matches the
		// select pattern used by the other newSubtreeChan sends.
		req := NewSubtreeRequest{
			Subtree:     subtree,
			ParentTxMap: stp.currentTxMap,
			superseded:  stp.supersedeToken(),
			DeletedTxs:  stp.deletedTxs,
			ErrChan:     errChs[i],
			Result:      result,
			OnStorageComplete: func() {
				stp.cleanupDeletedTxs(st)
			},
			SkipNotification: skipNotification,
			Release:          stp.pinForStorage(subtree),
		}

		if err := stp.sendNewSubtreeUntil(ctx, req, expired); err != nil {
			req.Done()

			if errors.Is(err, errSendDeadline) {
				return errors.NewStorageError("[%s] subtree %d did not finish storing within %s", caller, i, deadline)
			}

			return errors.NewProcessingError("[%s] context cancelled while announcing subtrees", caller, err)
		}
	}

	// the storage workers may be hashing these subtrees right now and RootHash() caches
	// without a lock, so the async log names the subtree by its index only
	for i := wait; i < len(errChs); i++ {
		go func(errCh chan error, idx int) {
			select {
			case err := <-errCh:
				if err != nil {
					stp.logger.Errorf("[%s] error sending chained subtree %d to newSubtreeChan: %v", caller, idx, err)
				}
			case <-ctx.Done():
			}
		}(errChs[i], i)
	}

	if deadline > 0 {
		return awaitStoreResults(ctx, caller, results, expired, deadline, storeDeadline)
	}

	for _, errCh := range errChs[:wait] {
		select {
		case err := <-errCh:
			if err != nil {
				return errors.NewProcessingError("[%s] error sending subtree to newSubtreeChan", caller, err)
			}
		case <-ctx.Done():
			return errors.NewProcessingError("[%s] context cancelled while awaiting subtree announcements", caller, ctx.Err())
		}
	}

	return nil
}

// awaitStoreResults waits for every result until expired fires (deadline is its length, for the
// message), and fails on the first store that did not store its subtree. The deadline only ends the
// wait: a write in progress keeps running.
func awaitStoreResults(ctx context.Context, caller string, results []chan StoreResult, expired <-chan time.Time, deadline time.Duration, storeDeadline time.Time) error {
	for i, result := range results {
		var r StoreResult

		// The timer fires once, and an earlier wait may have read it.
		if !time.Now().Before(storeDeadline) {
			expired = pastStoreDeadline
		}

		select {
		case r = <-result:
		case <-expired:
			// The timer may win even when the store finished before the deadline.
			select {
			case r = <-result:
			default:
				return errors.NewStorageError("[%s] subtree %d did not finish storing within %s", caller, i, deadline)
			}
		case <-ctx.Done():
			return errors.NewProcessingError("[%s] context cancelled while awaiting subtree stores", caller, ctx.Err())
		}
		switch {
		case r.Err != nil:
			return errors.NewStorageError("[%s] subtree %d was not stored", caller, i, r.Err)
		case r.Cancelled || !r.SubtreeStored:
			return errors.NewStorageError("[%s] subtree %d was not stored (cancelled %t)", caller, i, r.Cancelled)
		}
		if r.CompletedAt.IsZero() || !r.CompletedAt.Before(storeDeadline) {
			return errors.NewStorageError("[%s] subtree %d did not finish storing within %s", caller, i, deadline)
		}
	}

	return nil
}

// subtreeLeafCount returns the number of leaves a subtree was created with. Size() is the
// capacity of the node slice, which Duplicate() shrinks to the current node count, so it
// is not reliable for a subtree a tx was removed from; Height survives Duplicate().
func subtreeLeafCount(st *subtreepkg.Subtree) int {
	return 1 << st.Height
}

// isFullSubtree reports whether the subtree holds its leaf count (1 << Height). The add paths use it,
// not IsComplete(), which compares with the slice capacity: that grows past the leaf count on an
// append and is below it on a Duplicate()d subtree.
func isFullSubtree(st *subtreepkg.Subtree) bool {
	return st.Length() >= subtreeLeafCount(st)
}

// duplicateKeepingCapacity copies a subtree like Duplicate(), but keeps its leaf capacity.
// Duplicate() allocates exactly len(Nodes), and Size() and IsComplete() derive from the
// slice capacity, so a duplicated, partly filled current subtree would read as complete to
// the callers still on IsComplete() or Size(), with fewer leaves than the other subtrees.
// The nodes are allocated once, at full capacity. The root hash is not carried over:
// it is recomputed on demand, and the caller's removal resets it anyway.
func duplicateKeepingCapacity(st *subtreepkg.Subtree) (*subtreepkg.Subtree, error) {
	duplicate, err := subtreepkg.NewTreeByLeafCount(subtreeLeafCount(st))
	if err != nil {
		return nil, err
	}

	duplicate.Fees = st.Fees
	duplicate.SizeInBytes = st.SizeInBytes
	duplicate.FeeHash = st.FeeHash
	duplicate.Nodes = append(duplicate.Nodes, st.Nodes...)
	duplicate.ConflictingNodes = append([]chainhash.Hash(nil), st.ConflictingNodes...)

	return duplicate, nil
}

// blockMaxSizeBudget returns the byte budget for the subtrees of a block, with the same
// accounting as BlockAssembler.filterSubtreesByMaxSize, and false when blockmaxsize is off.
func (stp *SubtreeProcessor) blockMaxSizeBudget() (uint64, bool) {
	blockMaxSize := stp.settings.Policy.BlockMaxSize
	if blockMaxSize <= model.BlockHeaderSize {
		return 0, false
	}

	return uint64(blockMaxSize - model.BlockHeaderSize), true // nolint:gosec // checked above
}

// prefixSubtreeSize returns the largest power-of-two size, below maxSize, whose first
// nodes fit budget. It returns false when not even the first two nodes (the coinbase
// placeholder and the first tx) fit, in which case no smaller size can help. It stops at
// the first node that breaks the budget, so it is O(1) when the first tx is too large.
func prefixSubtreeSize(nodes []subtreepkg.Node, budget uint64, maxSize int) (int, bool) {
	var total uint64

	size := 0

	for i, node := range nodes {
		total += node.SizeInBytes
		if total > budget {
			break
		}

		if n := i + 1; n&(n-1) == 0 {
			size = n
		}
	}

	// defensive: only reachable if a subtree's SizeInBytes disagrees with its nodes
	if size >= maxSize {
		size = maxSize / 2
	}

	return size, size >= 2
}

// RequestBlockMaxSizeCheck asks the processor loop to check the first subtree against
// blockmaxsize on its next iteration, even when the queue is empty. Safe to call from any
// goroutine.
func (stp *SubtreeProcessor) RequestBlockMaxSizeCheck() {
	stp.blockMaxSizeCheckPending.Store(true)
}

// checkBlockMaxSize runs enforceBlockMaxSize and logs a failure; it never fails the caller.
// It is O(1) when the first subtree fits.
func (stp *SubtreeProcessor) checkBlockMaxSize(ctx context.Context) {
	resizesBefore := stp.blockMaxSizeResizes

	if err := stp.enforceBlockMaxSize(ctx); err != nil {
		stp.logger.Errorf("[SubtreeProcessor][checkBlockMaxSize] error enforcing blockmaxsize: %v", err)
	}

	// a resize rewrites tx map subtree indexes; report its storage errors here, so they are
	// not attributed to whatever reads the disk tx map next
	if stp.blockMaxSizeResizes != resizesBefore {
		stp.drainAndLogDiskTxMapErr("blockmaxsize_resize")
	}
}

// enforceBlockMaxSize keeps the first queued subtree within blockmaxsize. Block assembly
// only builds candidates from whole subtrees, so a first subtree larger than blockmaxsize
// makes every GetMiningCandidate call fail. When that happens the whole queue is
// re-chunked in place at the largest power-of-two size whose leading bytes fit, and the
// new subtrees are stored and announced. All subtrees are rebuilt because every subtree in
// a block except the last must have the same length as the first.
//
// The resize only lasts for the current block. currentItemsPerFile, the configured size,
// is left alone: completed subtrees take the size of the previous subtree, so the rest of
// the block keeps the resized size, and the next block starts at the configured size again.
// This is deliberate: while the tx mix that caused the breach persists, the next block's
// first subtree breaches again and the queue is rebuilt and stored again, once per block.
// The blockmaxsize_resizes counter makes that repeat visible.
//
// Only the first subtree is checked: it is exactly what GetMiningCandidate filters on.
// Must run on the processor goroutine.
func (stp *SubtreeProcessor) enforceBlockMaxSize(ctx context.Context) error {
	budget, ok := stp.blockMaxSizeBudget()
	if !ok {
		return nil
	}

	first := stp.currentSubtree.Load()
	if len(stp.chainedSubtrees) > 0 {
		first = stp.chainedSubtrees[0]
	}

	if first == nil || first.SizeInBytes <= budget {
		stp.blockMaxSizeStuckLogged = false
		return nil
	}

	oldSize := subtreeLeafCount(first)

	newSize, fits := prefixSubtreeSize(first.Nodes, budget, oldSize)
	if !fits {
		// the first tx alone is larger than blockmaxsize: no subtree size can make it fit,
		// and rebuilding would only shred the queue into 2-item subtrees
		if !stp.blockMaxSizeStuckLogged {
			stp.logger.Errorf("[SubtreeProcessor][enforceBlockMaxSize] first subtree %d bytes exceeds blockmaxsize budget %d and its first tx alone does not fit", first.SizeInBytes, budget)
			stp.blockMaxSizeStuckLogged = true
		}

		return nil
	}

	// flatten the queue in order, dropping the coinbase placeholder
	oldSubtrees := make([]*subtreepkg.Subtree, 0, len(stp.chainedSubtrees)+1)
	oldSubtrees = append(oldSubtrees, stp.chainedSubtrees...)
	oldSubtrees = append(oldSubtrees, stp.currentSubtree.Load())

	nodeCount := 0
	for _, st := range oldSubtrees {
		nodeCount += len(st.Nodes)
	}

	nodes := make([]subtreepkg.Node, 0, nodeCount)
	for _, st := range oldSubtrees {
		for _, node := range st.Nodes {
			if !node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
				nodes = append(nodes, node)
			}
		}
	}

	currentSubtree, err := stp.newSubtree(newSize)
	if err != nil {
		return errors.NewProcessingError("[enforceBlockMaxSize] error creating new current subtree", err)
	}

	if err = currentSubtree.AddCoinbaseNode(); err != nil {
		currentSubtree.Close()
		return errors.NewProcessingError("[enforceBlockMaxSize] error adding coinbase placeholder", err)
	}

	originalChainedSubtrees := stp.chainedSubtrees
	originalCurrentSubtree := stp.currentSubtree.Load()

	stp.chainedSubtrees = make([]*subtreepkg.Subtree, 0, ExpectedNumberOfSubtrees)
	stp.currentSubtree.Store(currentSubtree)

	// the tx set does not change, so currentTxMap and deletedTxs stay as they are
	// counted before the rebuild, so a failed one also has its tx map errors reported
	stp.blockMaxSizeResizes++

	if err = stp.bulkBuildSubtrees(ctx, nodes, newSize); err != nil {
		// the new subtrees were never sent to storage; close them the way reChainSubtrees
		// and resetSubtreeState close the subtrees they replace
		for _, st := range stp.chainedSubtrees {
			st.Close()
		}

		if cs := stp.currentSubtree.Load(); cs != nil {
			cs.Close()
		}

		// restore the original queue so no tx is left without a subtree; diskTxMap
		// SubtreeIndex values rewritten by the aborted build are only lookup hints,
		// removeTxFromSubtrees verifies them and falls back to a scan
		stp.chainedSubtrees = originalChainedSubtrees
		stp.currentSubtree.Store(originalCurrentSubtree)
		stp.updateChainedSubtreeCounts()

		return errors.NewProcessingError("[enforceBlockMaxSize] error rebuilding subtrees", err)
	}

	// storage workers or retries may still read the old subtrees
	stp.retireSubtrees(oldSubtrees...)
	stp.blockMaxSizeResizedInBlock = true
	prometheusSubtreeProcessorBlockMaxSizeResizes.Inc()

	stp.logger.Warnf("[SubtreeProcessor][enforceBlockMaxSize] first subtree %d bytes exceeds blockmaxsize budget %d, resized %d subtrees from %d to %d items for this block", first.SizeInBytes, budget, len(oldSubtrees), oldSize, newSize)

	// only the leading subtrees that fit one block can reach a candidate, so only those are
	// awaited before the mining data is refreshed; the rest is stored asynchronously like
	// any completed subtree, and the storage workers retry failed stores themselves
	wait := 0

	var total uint64

	for _, st := range stp.chainedSubtrees {
		total += st.SizeInBytes
		if total > budget && wait > 0 {
			break
		}

		wait++
	}

	// with a store queue the processor waits for nothing: the template stays at the stored prefix
	// until the new subtrees are stored, and in an outage the wait would be the retry backoff
	if stp.storeQueue != nil {
		wait = 0
	}

	err = stp.storeAndAnnounceChainedSubtrees(ctx, "enforceBlockMaxSize", wait, false, 0)

	stp.updatePrecomputedMiningData()

	return err
}

// retireSubtrees defers closing replaced subtrees to closeRetiredSubtrees. Only mmap-backed
// subtrees are kept: closing unmaps their nodes, which storage workers may still be reading.
// Heap subtrees need no close, so they are left to the GC instead of being held until the
// next block. A subtree already retired is not listed again: a failed block movement puts
// its input subtrees back while they are retired, and the next block retires them a
// second time, so without this closeRetiredSubtrees would close the same subtree twice.
func (stp *SubtreeProcessor) retireSubtrees(subtrees ...*subtreepkg.Subtree) {
	// a subtree that left the chain no longer needs its store: it goes last, a worker cancels it
	// when it comes to it, and it is dropped when the store queue needs the room
	if stp.storeQueue != nil {
		stp.storeQueue.Stale(subtrees...)
	}

	var listed map[*subtreepkg.Subtree]struct{}

	for _, st := range subtrees {
		if st == nil || !st.IsMmapBacked() {
			continue
		}

		if listed == nil {
			listed = make(map[*subtreepkg.Subtree]struct{}, len(stp.retiredSubtrees)+len(subtrees))
			for _, retired := range stp.retiredSubtrees {
				listed[retired] = struct{}{}
			}
		}

		if _, ok := listed[st]; ok {
			continue
		}

		listed[st] = struct{}{}
		stp.retiredSubtrees = append(stp.retiredSubtrees, st)
	}
}

// closeRetiredSubtrees closes the retired subtrees nothing in the processor still
// holds. A failed block movement puts its input subtrees back while they sit in
// retiredSubtrees, a catch-up's rollback puts back the subtrees from before it, and
// the precomputed mining data may still point at a retired one, and cached mining
// jobs and unfinished storage read subtrees too (retainedSubtrees), so those are
// kept for a later close rather than unmapped under a reader.
func (stp *SubtreeProcessor) closeRetiredSubtrees() {
	// the cleanups of dropped store requests read subtrees that are about to be unmapped
	if stp.storeQueue != nil {
		stp.runDroppedCleanups()

		// the movement that retired these subtrees has committed or rolled back, and a catch-up
		// still has its rollback ahead: its lost announcements stay until it ends
		if !stp.catchUpRollbackPinned {
			defer stp.storeQueue.forgetAnnounceLost()
		}
	}

	if len(stp.retiredSubtrees) == 0 {
		return
	}

	held := make(map[*subtreepkg.Subtree]struct{}, len(stp.chainedSubtrees)+1)
	for _, st := range stp.chainedSubtrees {
		held[st] = struct{}{}
	}

	held[stp.currentSubtree.Load()] = struct{}{}

	for _, st := range stp.catchUpRollbackSubtrees {
		held[st] = struct{}{}
	}

	if data := stp.precomputedMiningData.Load(); data != nil {
		for _, st := range data.Subtrees {
			held[st] = struct{}{}
		}
	}

	// the queued store requests of a retired subtree nothing holds go first, with their callbacks,
	// which read its nodes, and their pins
	if stp.storeQueue != nil {
		for _, st := range stp.retiredSubtrees {
			if _, ok := held[st]; !ok {
				stp.storeQueue.removeQueued(st)
			}
		}

		stp.runDroppedCleanups()
	}

	// what is still pinned is read after the queue gave up its pins: a request a worker took, a
	// reader, a cached job
	for _, st := range stp.storagePins.Pinned() {
		held[st] = struct{}{}
	}

	if stp.retainedSubtrees != nil {
		for _, st := range stp.retainedSubtrees() {
			held[st] = struct{}{}
		}
	}

	var kept []*subtreepkg.Subtree

	for _, st := range stp.retiredSubtrees {
		if _, ok := held[st]; ok {
			kept = append(kept, st)
			continue
		}

		st.Close()
	}

	stp.retiredSubtrees = kept
}

// retireChainedSubtrees empties chainedSubtrees and retires its mmap-backed
// subtrees instead of closing them, so a failed block movement can put them back.
func (stp *SubtreeProcessor) retireChainedSubtrees() {
	stp.chainedSubtreesMu.Lock()
	toRetire := stp.chainedSubtrees
	stp.chainedSubtrees = make([]*subtreepkg.Subtree, 0, ExpectedNumberOfSubtrees)
	stp.chainedSubtreeCount.Store(0)
	stp.chainedSubtreesTotalSize.Store(0)
	stp.chainedSubtreesMu.Unlock()

	stp.retireSubtrees(toRetire...)
}

// restoreSubtrees puts back the chained and current subtrees a failed block
// movement started from, retiring the ones it built. Both sets stay mapped until
// closeRetiredSubtrees, which skips the restored ones while they are installed.
func (stp *SubtreeProcessor) restoreSubtrees(chainedSubtrees []*subtreepkg.Subtree, currentSubtree *subtreepkg.Subtree) {
	stp.chainedSubtreesMu.Lock()
	discarded := stp.chainedSubtrees
	stp.chainedSubtrees = chainedSubtrees
	stp.chainedSubtreesMu.Unlock()

	// A subtree in both sets is retired too and stays installed: the close skips it.
	stp.retireSubtrees(discarded...)
	stp.retireSubtrees(stp.currentSubtree.Load())

	if stp.storeQueue != nil {
		stp.wantRestored(chainedSubtrees)
	}

	stp.currentSubtree.Store(currentSubtree)
	stp.updateChainedSubtreeCounts()
	stp.setTxCountFromSubtrees()
}

// CheckSubtreeProcessor checks the integrity of the subtree processor.
// It verifies that all transactions in the current transaction map
// are present in the subtrees and that the size of the current transaction map
// matches the expected transaction count.
//
// Returns:
//   - error: Any error encountered during the check
func (stp *SubtreeProcessor) CheckSubtreeProcessor() error {
	ctx := stp.processorContext()

	// NOTE: cap-1 here makes the response-receive side ctx-cancellable, but it
	// does NOT eliminate the dispatcher-side wedge that exists pre-#1110: the
	// dispatcher's checkSubtreeProcessor handler can send multiple values on
	// errCh (one per detected inconsistency, plus a final nil), and only the
	// first send completes - any second send blocks because the caller has
	// read once and returned. PR #1110 refactors checkSubtreeProcessor to
	// return a single error so the dispatcher relays exactly one value;
	// once that lands, the cap-1 buffer is sufficient.
	errCh := make(chan error, 1)

	select {
	case stp.checkSubtreeProcessorCh <- errCh:
	case <-ctx.Done():
		return errors.NewProcessingError("[SubtreeProcessor] CheckSubtreeProcessor aborted: processor stopped before request delivered", ctx.Err())
	}

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return errors.NewProcessingError("[SubtreeProcessor] CheckSubtreeProcessor aborted: processor stopped while waiting for response", ctx.Err())
	}
}

// checkSubtreeProcessor performs a check on the subtree processor's state.
// Returns the first inconsistency encountered, or nil if everything matches.
// The dispatcher relays the returned value to the caller's errCh, so this
// function must NOT touch errCh itself - returning multiple errors would
// wedge the dispatcher on the unbuffered response channel.
func (stp *SubtreeProcessor) checkSubtreeProcessor() error {
	stp.logger.Infof("[SubtreeProcessor] checking subtree processor")
	defer stp.logger.Infof("[SubtreeProcessor] check subtree processor DONE")

	// check all the transactions in the currentTxMap are in the subtrees
	for subtreeIdx, subtree := range stp.chainedSubtrees {
		for nodeIdx, node := range subtree.Nodes {
			if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
				// check that the coinbase placeholder is in the first subtree
				if subtreeIdx != 0 || nodeIdx != 0 {
					return errors.NewSubtreeError("[SubtreeProcessor] coinbase placeholder not in first subtree %d", subtreeIdx)
				}

				continue
			}

			if _, ok := stp.currentTxMap.Get(node.Hash); !ok {
				return errors.NewSubtreeError("[SubtreeProcessor] tx %s from subtree %d not in currentTxMap", node.Hash.String(), subtreeIdx)
			}
		}
	}

	// check all the transactions in the subtrees are in the currentTxMap
	for nodeIdx, node := range stp.currentSubtree.Load().Nodes {
		if _, ok := stp.currentTxMap.Get(node.Hash); !ok {
			if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
				// check that the coinbase placeholder is in the first subtree
				if nodeIdx != 0 {
					return errors.NewSubtreeError("[SubtreeProcessor] coinbase placeholder not in first node of subtree %d", nodeIdx)
				}

				continue
			}

			return errors.NewSubtreeError("[SubtreeProcessor] tx %s from currentSubtree not in currentTxMap", node.Hash.String())
		}
	}

	// make sure we have an up2date count of the transactions
	stp.setTxCountFromSubtrees()

	// check that the size of the currentTxMap is equal to the sum of all the subtrees - coinbase placeholder
	currentTxMapSize := stp.currentTxMap.Length()
	txCount := stp.TxCount()

	if currentTxMapSize != int(txCount)-1 { // nolint:gosec
		return errors.NewSubtreeError("[SubtreeProcessor] currentTxMap size %d does not match txCount %d", currentTxMapSize, txCount-1)
	}

	return nil
}

// GetCompletedSubtreesForMiningCandidate retrieves all completed subtrees for block mining.
//
// Returns:
//   - []*util.Subtree: Array of completed subtrees
func (stp *SubtreeProcessor) GetCompletedSubtreesForMiningCandidate() []*subtreepkg.Subtree {
	var subtrees []*subtreepkg.Subtree

	subtreesChan := make(chan []*subtreepkg.Subtree)

	// get the subtrees from channel
	stp.getSubtreesChan <- subtreesChan

	subtrees = <-subtreesChan

	return subtrees
}

// GetPrecomputedMiningData returns the pre-computed mining data for lock-free reads.
// This can be called from any goroutine without synchronization.
// Updated when a subtree completes or a block is processed.
//
// It returns nil while a failed fork reorg waits for a reset: the header may
// be back on the losing tip while the subtrees already hold the moved-back
// transactions, so a candidate built from them would mine those twice.
func (stp *SubtreeProcessor) GetPrecomputedMiningData() *PrecomputedMiningData {
	if stp.failedForkReorgNeedsReset.Load() {
		return nil
	}

	data := stp.precomputedMiningData.Load()
	if stp.storedSet == nil || data == nil || len(data.Subtrees) == 0 {
		return data
	}

	// The cut is made at read time, on every read: the set grows as stores finish, with no
	// message to the processor, so a copy made at publish time would go stale. With nothing stored
	// the slice is empty and the candidate is an empty block: the open subtree alone does not
	// follow the chained ones (see incompleteSubtreeSnapshot).
	//
	// The result is kept until the set or the published data changes, so a read costs two atomic
	// loads, not a lookup per chained subtree. The version is read before the prefix is computed:
	// a store that lands meanwhile leaves the kept result stale, so the next read computes again.
	version := stp.storedSet.Version()
	if c := stp.storedCut.Load(); c != nil && c.data == data && c.version == version {
		return c.cut
	}

	cut := data

	if keep := stp.storedSet.PrefixLen(data.Subtrees); keep < len(data.Subtrees) {
		copied := *data
		copied.Subtrees = data.Subtrees[:keep:keep]
		cut = &copied
	}

	stp.storedCut.Store(&storedCut{data: data, version: version, cut: cut})

	return cut
}

// storedCut is the template cut at the stored prefix, for the published data and the version of the
// stored set it was computed from.
type storedCut struct {
	data    *PrecomputedMiningData
	version uint64
	cut     *PrecomputedMiningData
}

// DrainingAfterBlock reports whether the work deferred past the last
// MoveForwardBlock response is still running (see deferredBlockDrain).
func (stp *SubtreeProcessor) DrainingAfterBlock() bool {
	return stp.drainingAfterBlock.Load()
}

// GetIncompleteSubtreeMiningData requests a snapshot of the incomplete subtree from
// the processing goroutine. Called on-demand by GetMiningCandidate when no complete
// subtrees exist, avoiding the cost of snapshotting on every transaction.
// Uses a hard timeout of 5 seconds to prevent blocking indefinitely when the
// processing goroutine is busy (e.g., during a reorg). The caller's context
// is also respected for earlier cancellation.
func (stp *SubtreeProcessor) GetIncompleteSubtreeMiningData(ctx context.Context) *PrecomputedMiningData {
	// See GetPrecomputedMiningData: nothing is served from a failed fork reorg's state.
	if stp.failedForkReorgNeedsReset.Load() {
		return nil
	}

	const timeout = 5 * time.Second
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// While the work deferred after a block runs, the processing goroutine
	// cannot answer; serve the snapshot taken just before it started instead,
	// which holds the txs the block left in block assembly.
	if stp.drainingAfterBlock.Load() {
		snapshot := stp.afterBlockMiningData.Load()
		if snapshot == nil {
			return nil
		}

		if !snapshot.storeOnce(ctx, stp) {
			return nil
		}

		return stp.unlessFailedForkReorg(snapshot.data)
	}

	// With the stored-prefix cut on and subtrees chained, the answer is nil (see
	// incompleteSubtreeSnapshot): do not wait for the processor to say so.
	if stp.storedSet != nil && stp.chainedSubtreeCount.Load() > 0 {
		return nil
	}

	responseCh := make(chan *PrecomputedMiningData, 1)
	select {
	case stp.getIncompleteSubtreeDataChan <- responseCh:
	case <-ctx.Done():
		return nil
	}
	select {
	case data := <-responseCh:
		return stp.unlessFailedForkReorg(data)
	case <-ctx.Done():
		return nil
	}
}

// unlessFailedForkReorg returns data, or nil if a fork reorg failed while the
// caller waited for it.
func (stp *SubtreeProcessor) unlessFailedForkReorg(data *PrecomputedMiningData) *PrecomputedMiningData {
	if stp.failedForkReorgNeedsReset.Load() {
		return nil
	}

	return data
}

// updatePrecomputedMiningData snapshots chainedSubtrees and stores them for mining candidate generation.
// Derived values (fees, tx count, merkle proof, etc.) are computed by the caller (GetMiningCandidate).
// This should only be called from the main processing goroutine.
func (stp *SubtreeProcessor) updatePrecomputedMiningData() {
	currentBlockHeader := stp.currentBlockHeader.Load()
	if currentBlockHeader == nil {
		return
	}

	chainedSubtrees := stp.chainedSubtrees
	if len(chainedSubtrees) == 0 {
		// No completed subtrees - store with nil Subtrees.
		// Incomplete subtree snapshot is created on-demand via GetIncompleteSubtreeMiningData.
		stp.precomputedMiningData.Store(&PrecomputedMiningData{
			PreviousHeader: currentBlockHeader,
			UpdatedAt:      time.Now(),
		})
		return
	}

	// a chained subtree without kept lane bitmaps, such as one a bulk rebuild chained, gets them
	// before a mining candidate can list it
	stp.ensureLaneBitmaps(chainedSubtrees)

	// Copy subtrees for lock-free access
	subtreesCopy := make([]*subtreepkg.Subtree, len(chainedSubtrees))
	copy(subtreesCopy, chainedSubtrees)

	stp.precomputedMiningData.Store(&PrecomputedMiningData{
		PreviousHeader: currentBlockHeader,
		Subtrees:       subtreesCopy,
		UpdatedAt:      time.Now(),
	})
}

// handleMoveForwardRequest applies one block from moveForwardBlockChan and
// reports the result on the request's errChan. It runs on the Start goroutine.
//
// The queue drain and the retired tx map clear are deferred until after the
// response: block assembly only reports the new tip, and serves mining
// candidates with transactions again, once MoveForwardBlock returns. They
// still run before this goroutine takes the next request, so no other block,
// reorg or reset sees them half done.
func (stp *SubtreeProcessor) handleMoveForwardRequest(processorCtx context.Context, moveForwardReq moveBlockRequest) {
	var drain *deferredBlockDrain

	moveForwardReq.errChan <- stp.runHandlerWithRecover("moveForwardBlock", func() error {
		stp.setCurrentRunningState(StateMoveForwardBlock)

		// Refused before the snapshot below, so a refusal changes nothing.
		if err := stp.refuseUntilReset("moveForwardBlock"); err != nil {
			return err
		}

		// Snapshot + defer registration BEFORE any user-input deref (e.g.
		// the block.String() in the log line below) so that a panic on
		// nil/malformed input still unwinds via the rollback defer rather
		// than skipping past it. Cheap pointer loads, ordering matters.
		originalChainedSubtrees := stp.chainedSubtrees
		originalCurrentSubtree := stp.currentSubtree.Load()
		originalCurrentTxMap := stp.currentTxMap
		currentBlockHeader := stp.currentBlockHeader.Load()

		rollback := func() {
			stp.chainedSubtrees = originalChainedSubtrees
			stp.currentSubtree.Store(originalCurrentSubtree)
			stp.restoreCurrentTxMap(originalCurrentTxMap)
			stp.currentBlockHeader.Store(currentBlockHeader)
			stp.setTxCountFromSubtrees()

			if stp.storeQueue != nil {
				stp.wantRestored(originalChainedSubtrees)
			}
		}

		// Defer panic-aware rollback so a panic in moveForwardBlock unwinds
		// the partial state too, not just an error return. Without this,
		// runHandlerWithRecover surfaces "panicked" to the caller while the
		// in-memory state stays half-mutated until BA's reset fallback fires.
		// Finalize-time panics are intentionally NOT rolled back: by then the
		// block has been applied (chainedSubtrees reflect it), and rewinding
		// the 4 fields would put them out of sync with the SetBlockProcessedAt
		// side effect that may have already committed.
		committed := false
		defer func() {
			if r := recover(); r != nil {
				if !committed {
					rollback()
				}
				panic(r)
			}
		}()

		stp.logger.Infof("[SubtreeProcessor][%s] moveForwardBlock subtree processor", moveForwardReq.block.String())

		// create empty map for processed conflicting hashes
		processedConflictingHashesMap := make(map[chainhash.Hash]struct{})

		var mfErr error

		_, _, drain, mfErr = stp.moveForwardBlockDeferringDrain(processorCtx, moveForwardReq.block, false, processedConflictingHashesMap, false, true, true)
		if mfErr != nil {
			drain = nil
			rollback()
			return mfErr
		}

		// moveForwardBlock succeeded - past the point where rollback is correct.
		committed = true

		// From here drain is set, so the deferred work runs even if
		// finalizeBlockProcessing below panics: the block is applied and is
		// not rolled back (see above), and the retired tx map half must still
		// be cleared before the next block's reset swaps it back in.

		// Finalize block processing - sets current block header, fires SetBlockProcessedAt, etc.
		stp.finalizeBlockProcessing(processorCtx, moveForwardReq.block)

		// The block is applied and finalized: any disk tx map error from
		// here on (or lingering from moveForwardBlock's own commit) is
		// reported, not returned - returning it now would make the
		// caller retry a block that already succeeded.
		stp.drainAndLogDiskTxMapErr("moveForwardBlock_commit")

		// run on the next loop iteration so the caller is not held up by a resize
		stp.blockMaxSizeCheckPending.Store(true)

		// Set before the response goes out, so no caller that has seen the
		// block applied can find the processor busy without knowing why, and
		// copy the open subtree it would otherwise have waited for: the txs
		// the block left in block assembly. Copying is cheap; it is stored
		// only if asked for (see afterBlockSnapshot).
		if drain != nil {
			var snapshot *afterBlockSnapshot
			if data := stp.incompleteSubtreeSnapshot(); data != nil {
				snapshot = &afterBlockSnapshot{data: data, parentTxMap: stp.currentTxMap}
			}

			stp.afterBlockMiningData.Store(snapshot)
			stp.drainingAfterBlock.Store(true)
		}

		return nil
	})

	stp.logger.Infof("[SubtreeProcessor][%s] moveForwardBlock subtree processor DONE", moveForwardReq.block.String())

	if drain != nil {
		func() {
			defer func() {
				stp.drainingAfterBlock.Store(false)
				stp.afterBlockMiningData.Store(nil)
			}()

			stp.setCurrentRunningState(StateDequeue)
			stp.runDeferredBlockDrain(processorCtx, moveForwardReq.block, drain)
		}()
	}

	stp.applyRunningCap(processorCtx)

	stp.setCurrentRunningState(StateRunning)
}

// runHandlerWithRecover invokes the supplied handler and converts any
// panic into an error. The dispatcher loop uses this around handlers
// whose callers wait on a response channel - reorgBlocks and
// moveForwardBlock are the production-critical ones - so a panic in
// consensus-critical code surfaces to the in-flight Reorg/MoveForward
// caller as an actionable error rather than leaving them blocked on
// errChan forever.
//
// Before this helper, a panic in reorgBlocks was caught by the
// goroutine-level recover at the dispatcher's top (which only logs and
// exits), so:
//
//   - The processor goroutine died, signalling stopped=true.
//   - The errChan send never happened, so the caller of Reorg() blocked
//     forever on <-errChan.
//   - The next BlockAssembler.handleReorg call would also try to send on
//     reorgBlockChan, which now has no reader, blocking forever too.
//
// A peer-controllable panic during reorg processing (deep reorgs touch
// a lot of code) would therefore wedge BlockAssembly's reorg pipeline.
// This helper catches the panic at the handler boundary so the response
// channel always gets a value, and the dispatcher keeps running.
//
// The recovered panic is logged with a stack trace; operators who see
// repeated panics for the same input have a clear escalation signal.
//
// This deliberately does NOT check diskTxMapErr(): several handlers wrapped
// here (moveForwardBlock, reorgBlocks, reset) commit their state change
// before returning, and a pending map error observed only here — after fn has
// already returned successfully — cannot distinguish "this operation caused
// it" from "an unrelated operation left it pending" or "committed after this
// operation's own rollback-safe point". Each handler is responsible for
// checking/draining disk tx map errors itself, at the point where the
// distinction between "still rollback-able" and "already committed" is known.
func (stp *SubtreeProcessor) runHandlerWithRecover(name string, fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			stp.logger.Errorf("[SubtreeProcessor][%s] panic recovered: %v\n%s", name, r, debug.Stack())
			err = errors.NewProcessingError("[SubtreeProcessor][%s] panicked: %v", name, r)
		}
	}()

	return fn()
}

// SetProgressHook installs fn to be called at each step of block movement that
// proves the work is still advancing: once per block applied or rolled back by
// Reorg or Reset, once per block marked processed, and once per answered poll
// while waiting for block validation to mark a block mined. A nil fn removes
// the hook.
//
// It exists for the owner's liveness heartbeat (issue 1447). MoveForwardBlock,
// Reorg and Reset are blocking round trips, so the caller cannot beat while it
// waits, and a multi-block catch-up would otherwise count as one unbroken stall
// however steadily it advanced. With the hook, the unbeaten stretch is one
// step rather than the whole call. A step is still unbounded in its own right:
// one block's processing grows with its transaction count, and the reset's
// post-process runs whatever the owner passed in, which beats on its own.
//
// An answered poll counts as progress even when the answer is "not mined yet":
// the polls go to the blockchain service, which is answering, and block
// assembly is waiting on block validation to mark the block mined. A failed
// call does not count, so a wait whose calls keep failing goes stale and the
// probe fires. Block validation that never marks the block mined is not block
// assembly's to catch; it belongs to block validation's own liveness, which is
// tracked in issue 1840.
//
// The hook runs on whichever goroutine does the work: the processor goroutine
// for Reorg, Reset and MoveForwardBlock (including the concurrent per-block
// steps inside Reset), the caller's own goroutine for WaitForPendingBlocks. It
// must be cheap and safe for concurrent use.
func (stp *SubtreeProcessor) SetProgressHook(fn func()) {
	if fn == nil {
		stp.progressHook.Store(nil)
		return
	}

	stp.progressHook.Store(&fn)
}

// reportProgress calls the progress hook if one is installed.
func (stp *SubtreeProcessor) reportProgress() {
	if fn := stp.progressHook.Load(); fn != nil {
		(*fn)()
	}
}

// reportProgressUnlessDone is reportProgress for loops that keep running after
// shutdown has begun: once ctx is done it stops beating and leaves the work
// itself alone. The owner disables its heartbeat on the way out, and the hook
// already refuses to re-arm a disabled heartbeat, so this is the second of two
// guards rather than the only one: a step that finishes after cancellation is
// not progress the probe should hear about.
func (stp *SubtreeProcessor) reportProgressUnlessDone(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}

	stp.reportProgress()
}

// MoveForwardBlock updates the subtrees when a new block is found.
//
// Parameters:
//   - block: Block to process
//
// Returns:
//   - error: Any error encountered during processing
func (stp *SubtreeProcessor) MoveForwardBlock(block *model.Block) error {
	ctx := stp.processorContext()

	errChan := make(chan error, 1)
	req := moveBlockRequest{
		block:   block,
		errChan: errChan,
	}

	select {
	case stp.moveForwardBlockChan <- req:
	case <-ctx.Done():
		return errors.NewProcessingError("[SubtreeProcessor] MoveForwardBlock aborted: processor stopped before request delivered", ctx.Err())
	}

	select {
	case err := <-errChan:
		return err
	case <-ctx.Done():
		return errors.NewProcessingError("[SubtreeProcessor] MoveForwardBlock aborted: processor stopped while waiting for response", ctx.Err())
	}
}

// ReorgOption adds optional information to a Reorg request.
type ReorgOption func(*reorgBlocksRequest)

// WithTipSeenAt tells the processor when the block-announcement pass behind this reorg started, so a
// fork reorg reports how long it waited before the reorg started (issue 2269). One pass can run
// several reorgs, each given the same time, so a later one also counts the earlier moves' time.
func WithTipSeenAt(t time.Time) ReorgOption {
	return func(r *reorgBlocksRequest) { r.tipSeenAt = t }
}

// Reorg handles blockchain reorganization by processing moved blocks.
//
// Parameters:
//   - moveBackBlocks: Blocks to move down in the chain
//   - moveForwardBlocks: Blocks to move up in the chain
//   - opts: Optional request information, such as WithTipSeenAt
//
// Returns:
//   - error: Any error encountered during reorganization
func (stp *SubtreeProcessor) Reorg(moveBackBlocks []*model.Block, moveForwardBlocks []*model.Block, opts ...ReorgOption) error {
	ctx := stp.processorContext()

	errChan := make(chan error, 1)
	req := reorgBlocksRequest{
		moveBackBlocks:    moveBackBlocks,
		moveForwardBlocks: moveForwardBlocks,
		errChan:           errChan,
	}

	for _, opt := range opts {
		opt(&req)
	}

	select {
	case stp.reorgBlockChan <- req:
	case <-ctx.Done():
		return errors.NewProcessingError("[SubtreeProcessor] Reorg aborted: processor stopped before request delivered", ctx.Err())
	}

	select {
	case err := <-errChan:
		return err
	case <-ctx.Done():
		return errors.NewProcessingError("[SubtreeProcessor] Reorg aborted: processor stopped while waiting for response", ctx.Err())
	}
}

// ResetRequiredError is what Reorg and MoveForwardBlock return, unwrapped, while a
// failed fork reorg waits for a reset (failedForkReorgNeedsReset). The refused call
// changed nothing. The caller must reset block assembly: the same call is refused
// until a reset has rotated the state the failed reorg left behind.
//
// It is a plain Go type, not a teranode *Error, because teranode errors match on
// their code alone, so a ProcessingError sentinel would match every processing
// error. Test it with IsResetRequired on the error as returned.
type ResetRequiredError struct {
	// Op names the refused call.
	Op string
}

// Error implements the error interface.
func (e *ResetRequiredError) Error() string {
	return "[SubtreeProcessor][" + e.Op + "] refused: a failed fork reorg left block assembly in a state only a reset may move from"
}

// IsResetRequired reports whether err is, or wraps, a ResetRequiredError.
func IsResetRequired(err error) bool {
	var target *ResetRequiredError

	return errors.As(err, &target)
}

// refuseUntilReset returns a ResetRequiredError for op while a failed fork reorg
// waits for a reset, and nil otherwise.
func (stp *SubtreeProcessor) refuseUntilReset(op string) error {
	if !stp.failedForkReorgNeedsReset.Load() {
		return nil
	}

	stp.logger.Warnf("[SubtreeProcessor][%s] refused until a reset: the last fork reorg failed and no reset has rotated its state since", op)

	return &ResetRequiredError{Op: op}
}

// reorgBlocks performs an incremental blockchain reorganization by processing blocks efficiently.
//
// This is the optimized path for handling small to medium-sized blockchain reorganizations
// (< CoinbaseMaturity blocks). It's more efficient than reset() because it:
// - Keeps existing subtrees intact where possible
// - Only modifies affected transactions incrementally
// - Avoids reloading all transactions from UTXO store
//
// The reorg process:
// 1. Move back: Loads transactions from moveBackBlocks into block assembly
//   - Extracts transactions from blocks no longer on main chain
//   - Adds them to subtrees for re-mining
//   - Tracks which transactions were in moveBack blocks
//
// 2. Move forward: Processes transactions from moveForwardBlocks
//   - Marks transactions (that weren't in moveBack) as ON longest chain (clears unmined_since) - Line 1796
//   - Removes them from block assembly (they're now mined)
//
// 3. Mark remaining block assembly txs as NOT on longest chain (sets unmined_since) - Lines 1816, 1854
//   - These are transactions still unmined after the reorg
//
// This function is MUTUALLY EXCLUSIVE with BlockAssembler.reset():
// - Small/medium successful reorgs: Use reorgBlocks() (this function)
// - Large/failed/invalid reorgs: Use reset() (BlockAssembler)
//
// Parameters:
//   - ctx: Context for cancellation
//   - moveBackBlocks: Blocks being removed from main chain (now on side chain)
//   - moveForwardBlocks: Blocks being added to main chain (new longest chain)
//
// Returns:
//   - error: Any error encountered during reorg (triggers fallback to reset())
func (stp *SubtreeProcessor) reorgBlocks(ctx context.Context, moveBackBlocks []*model.Block, moveForwardBlocks []*model.Block) (err error) {
	// Refused before any defer below is registered, so a refusal drains no
	// disk tx map error and closes no map: it leaves the state as it found it.
	// The catch-up shape is refused too, since it moves forward on that state.
	if err = stp.refuseUntilReset("reorgBlocks"); err != nil {
		return err
	}

	// a cap read for a block above the new tip would cap too much
	var newTip uint32
	if len(moveForwardBlocks) > 0 && moveForwardBlocks[len(moveForwardBlocks)-1] != nil {
		newTip = moveForwardBlocks[len(moveForwardBlocks)-1].Height
	}

	stp.clearLaneCap(newTip)
	stp.distrustMinedCapNotes(moveBackBlocks)

	// A failed step puts back the map it captured, and a failed catch-up the
	// map from before it, so a captured map must stay unchanged after the next
	// step's reset. The double-buffer swap pattern breaks that across multiple
	// moveForward iterations, so disable pooling for the duration of this
	// call. Single-goroutine — no synchronisation needed.
	stp.disableCurrentTxMapPool = true
	defer func() { stp.disableCurrentTxMapPool = false }()

	// With DiskTxMap the fresh-allocation path leaves the displaced maps holding
	// log directories that only Close() removes.
	// A fork reorg does it inside its timed span instead (disk_map_cleanup), so it counts in the total.
	diskMapsFinished := false

	defer func() {
		if !diskMapsFinished {
			stp.finishReorgDiskTxMaps()
		}
	}()

	// A failed reorg must never leave its own disk tx map errors pending for
	// whatever succeeds next to have them misattributed.
	defer stp.joinDiskTxMapErrOnFailure(&err)

	if moveBackBlocks == nil {
		return errors.NewProcessingError("you must pass in blocks to move down the chain")
	}

	if moveForwardBlocks == nil {
		return errors.NewProcessingError("you must pass in blocks to move up the chain")
	}

	// trace the entire reorg process, which can be long-running for large reorgs, to help identify bottlenecks and monitor performance
	_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "reorgBlocks",
		tracing.WithAlwaysSample(),
		tracing.WithParentStat(stp.stats),
		tracing.WithLogMessage(stp.logger, "[SubtreeProcessor][reorgBlocks] starting reorg with %d moveBackBlocks and %d moveForwardBlocks", len(moveBackBlocks), len(moveForwardBlocks)),
	)
	defer deferFn()

	// set by the fork branch's final return, read by its defer below
	forkReorgSucceeded := false

	if len(moveForwardBlocks) > 0 && len(moveBackBlocks) == 0 {
		// wait for the last block to be processed first, mined_set etc.
		ok, err := stp.waitForBlockBeingMined(ctx, moveForwardBlocks[len(moveForwardBlocks)-1].Hash())
		if err != nil {
			return errors.NewProcessingError("[reorgBlocks] error waiting for block being mined", err)
		}

		if !ok {
			return errors.NewProcessingError("[reorgBlocks] timeout waiting for block being mined %s", moveForwardBlocks[len(moveForwardBlocks)-1].Hash().String())
		}

		// The catch-up's drains, of the backlog here and of the queue on its last block, run on every
		// core where no conflict is in play, as a fork reorg's do. On one goroutine a backlog of
		// hundreds of millions of transactions held a catch-up for minutes before its first block.
		stp.parallelReorgDrain = true
		stp.reorgDrainFailed = false

		defer func() { stp.parallelReorgDrain = false }()

		// Drain the backlog before moving forward, as the reorg branch below
		// does: the drained txs then sit in the subtrees, which each block's
		// remainder pass filters against that block. Draining only on the last
		// block filtered the backlog against the last block alone, and txs
		// mined in an earlier block of the catch-up were mined again (issue
		// 2050). Draining before the state capture below means a failed
		// catch-up rolls back to the drained state instead of losing it.
		if err = stp.dequeueDuringReorg(ctx, nil, nil, nil, true); err != nil {
			// The parallel drain stops at a subtree it cannot complete, with what it took off the
			// queue in no subtree, as the drain after a block does: a reset reloads the unmined
			// transactions from the store. As on the last block, only a failed parallel drain does.
			if stp.reorgDrainFailed {
				stp.drainResetRequested.Store(true)
			}

			// the drain counts nothing on a failure; until the reset, count what the subtrees hold
			stp.setTxCountFromSubtrees()

			return errors.NewProcessingError("[reorgBlocks] error dequeueing transactions before catch-up, requesting a block assembly reset", err)
		}

		// A catch-up of empty blocks never reaches a moveForwardBlock
		// pre-commit check, so check the drain's own disk tx map writes here.
		stp.flushDiskTxMapWriters()

		if mapErr := stp.diskTxMapErr(); mapErr != nil {
			return errors.NewStorageError("[reorgBlocks] disk tx map storage error after draining the queue before catch-up", mapErr)
		}

		// create empty map for processed conflicting hashes
		processedConflictingHashesMap := make(map[chainhash.Hash]struct{})

		// store current state before attempting to move forward the block
		originalChainedSubtrees := stp.chainedSubtrees
		originalCurrentSubtree := stp.currentSubtree.Load()
		originalCurrentTxMap := stp.currentTxMap
		currentBlockHeader := stp.currentBlockHeader.Load()

		// rollback below puts that state back after any block fails, so the map
		// stays pinned as the anchor and the subtrees stay mapped until the
		// catch-up ends. Registered before the panic defer, so it runs after it.
		stp.catchUpRollbackPinned = true
		stp.catchUpRollbackSubtrees = append(slices.Clone(originalChainedSubtrees), originalCurrentSubtree)

		defer func() {
			stp.catchUpRollbackPinned = false
			stp.catchUpRollbackSubtrees = nil
			stp.capCatchUpForgotten = nil

			// whichever state survived, the snapshot points at it before the
			// subtrees nothing holds any more are unmapped
			stp.updatePrecomputedMiningData()
			stp.closeRetiredSubtrees()
		}()

		rollback := func() {
			// the cap's records cover both blocks while block assembly's changes back
			finishCapMoves := stp.restoreCatchUpCapDrops()

			stp.chainedSubtrees = originalChainedSubtrees
			stp.currentSubtree.Store(originalCurrentSubtree)
			stp.currentTxMap = originalCurrentTxMap
			stp.currentBlockHeader.Store(currentBlockHeader)
			finishCapMoves()
			stp.setTxCountFromSubtrees()

			if stp.storeQueue != nil {
				stp.wantRestored(originalChainedSubtrees)
			}

			// The blocks are no longer applied, so their kept sets must not keep a late
			// hand-off of their transactions out.
			stp.forgetMinedSets(moveForwardBlocks)
		}

		// Defer panic-aware rollback so a panic mid-loop unwinds the partial
		// state too. The inline rollback below only fires on error return;
		// without this defer a panic would leave chainedSubtrees / currentSubtree
		// / currentTxMap / currentBlockHeader half-mutated until BA's reset
		// fallback fires. Re-panic so the dispatcher's runHandlerWithRecover
		// still surfaces "panicked" to the caller.
		catchupCommitted := false
		defer func() {
			if r := recover(); r != nil {
				if !catchupCommitted {
					rollback()
				}
				panic(r)
			}
		}()

		// Just move forward the blocks and do not go into a full reorg
		for idx, block := range moveForwardBlocks {
			stp.reportProgressUnlessDone(ctx)

			// skip dequeue if not the last block
			skipNotificationsAndDequeue := idx != len(moveForwardBlocks)-1

			if _, _, err = stp.moveForwardBlock(ctx, block, skipNotificationsAndDequeue, processedConflictingHashesMap, skipNotificationsAndDequeue, true); err != nil {
				rollback()

				// The last block drains the queue. A drain that failed took transactions off the queue,
				// and the rollback puts back state that does not hold them: a reset reloads them.
				if stp.reorgDrainFailed {
					stp.drainResetRequested.Store(true)
				}

				return err
			}
			// Finalize block processing - sets current block header etc. Any
			// panic from here is past the rollback point: the block has been
			// applied and SetBlockProcessedAt may have committed.
			stp.finalizeBlockProcessing(ctx, block)

			stp.currentBlockHeader.Store(block.Header)

			// This block is committed: drain and log now rather than let a
			// benign post-commit residual be misattributed as a pre-commit
			// failure by the next iteration's moveForwardBlock call.
			stp.drainAndLogDiskTxMapErr("reorgBlocks_catchup_commit")
		}

		catchupCommitted = true
		return nil

	} else {
		// A fork reorg that does not return success, whether it fails or
		// panics, leaves only a reset safe to run (failedForkReorgNeedsReset).
		// Keyed on reaching the final return, not on err: err stays nil while
		// a panic unwinds, and this defer still runs then.
		defer func() {
			if !forkReorgSucceeded {
				stp.failedForkReorgNeedsReset.Store(true)
			}
		}()

		// Times each phase of the fork reorg; the forward steps report their own sub-phases
		// (issue 2269). A catch-up above is not timed.
		defer stp.startPhases("reorgBlocks", &err)()

		// the queue drains of this reorg run on every core where no conflict is in play
		stp.parallelReorgDrain = true
		defer func() { stp.parallelReorgDrain = false }()

		stp.reportTipToStart()

		// Registered after the timer, so it runs before the timer finishes: the cleanup of the retired
		// disk maps and their log directories is a phase of the reorg, and in its total. A failed
		// reorg records its failing phase first, so the cleanup is not taken for it.
		defer func() {
			if stp.diskTxMap == nil {
				return
			}

			if !forkReorgSucceeded {
				stp.phases.fail()
			}

			// The cleanup drains the retired maps, so a failed reorg takes their errors first. The
			// join registered above runs after this defer, too late for them; it is idempotent.
			stp.joinDiskTxMapErrOnFailure(&err)

			stp.finishReorgDiskTxMaps()

			diskMapsFinished = true

			stp.phases.done("disk_map_cleanup")
		}()

		// other operation, wait for all blocks to be processed first, mined_set etc.
		if err = stp.WaitForPendingBlocks(ctx); err != nil {
			return errors.NewProcessingError("[reorgBlocks] error waiting for blocks being mined", err)
		}

		stp.phases.done("wait_pending_blocks")

		// The sizes the reorg starts from. A tx map longer than the assembly holds entries no
		// subtree has, which an in-place reorg could not tell from real ones (issue 2269).
		stp.phases.count("pending", max(int(stp.TxCount())-1, 0)) //nolint:gosec // a count, far below MaxInt
		stp.phases.count("tx_map", stp.currentTxMap.Length())
		stp.phases.count("queue", int(stp.QueueLength()))

		// The moved-back blocks no longer mine their transactions on the chain block assembly
		// follows, so a late hand-off of one of them must be placed, not dropped.
		stp.forgetMinedSets(moveBackBlocks)
	}

	// A nil moveForward block fails here, before the moveBack loop changes anything.
	for i, block := range moveForwardBlocks {
		if block == nil {
			return errors.NewProcessingError("[reorgBlocks] moveForward block %d is nil", i)
		}
	}

	// Check the moveForward subtrees open, read every moveBack block's
	// conflicting nodes and check them against the moveForward blocks, before
	// the moveBack loop changes the UTXO store, so a subtree read failure aborts
	// the reorg with nothing applied. A pure rewind has no moveForward blocks
	// but still reads the moveBack blocks here: otherwise a missing subtree in
	// the second moveBack block is found after the first block's coinbase has
	// been deleted. The rollback below only restores in-memory state. See
	// findReMinedInMoveForward and checkMoveForwardSubtreesOpen.
	if err = stp.checkMoveForwardSubtreesOpen(ctx, moveForwardBlocks); err != nil {
		return errors.NewProcessingError("[reorgBlocks] moveForward subtree cannot be opened", err)
	}

	moveBackConflicting, err := stp.collectMoveBackConflictingNodes(ctx, moveBackBlocks)
	if err != nil {
		return errors.NewProcessingError("[reorgBlocks] error getting conflicting nodes of moveBack blocks", err)
	}

	reMined, err := stp.findReMinedInMoveForward(ctx, moveForwardBlocks, slices.Concat(moveBackConflicting...))
	if err != nil {
		return errors.NewProcessingError("[reorgBlocks] error checking conflicting nodes against moveForward blocks", err)
	}

	stp.phases.done("upfront_reads")

	// dequeueDuringBlockMovement all transactions that are in the queue
	if err = stp.dequeueDuringReorg(ctx, nil, nil, nil, true); err != nil {
		return errors.NewProcessingError("[reorgBlocks] error dequeueing transactions during block movement", err)
	}

	stp.phases.done("head_drain")

	// A failed fork reorg keeps the subtrees and tx map of its last completed
	// step, and each step puts back its own input if it fails part way
	// (moveForwardBlock, moveBackBlockBulkBuild). Holding the pre-reorg map and
	// subtrees for the whole reorg instead cost the largest share of block
	// assembly's heap on a long reorg, and nothing reads them: only a reset may
	// run after a failed fork reorg (failedForkReorgNeedsReset), and its sweep
	// finds every unmined transaction from before the reorg in any step's output.
	//
	// The header still goes back to the losing tip, so block assembly, which
	// realigns to it when the reset fails early, stays behind the chain tip and
	// tries again.
	currentBlockHeader := stp.currentBlockHeader.Load()

	defer func() {
		if err != nil {
			stp.currentBlockHeader.Store(currentBlockHeader)

			// recalculate the tx count
			stp.setTxCountFromSubtrees()
		}
	}()

	// During a reorg, we need to ensure proper handling of conflicting transactions
	// When moving back, transactions that were in the winning chain need to have their
	// UTXO spends reverted so they can be properly detected as conflicts when moving forward

	// the processed conflicting hashes map keeps track of all the conflicting hashes we've already processed
	// this is to avoid processing the same conflicting hash multiple times if it appears in multiple blocks
	// the map is only used during the reorg process and is not stored in the SubtreeProcessor struct
	processedConflictingHashesMap := make(map[chainhash.Hash]struct{})

	// movedBackBlockTxMap is the transactions the lost block had and the winners lacked, as the fast path
	// finds them, each false: none was mined forward. The slow path keeps the same facts in slowMarks.
	var movedBackBlockTxMap map[chainhash.Hash]bool

	// reverseCascadedConflictingSet collects every tx whose Conflicting flag
	// ReverseProcessConflicting flipped to true during the moveBack loop —
	// the demoted txs from each moveBackBlock's subtree.ConflictingNodes plus
	// any unmined descendants reached via MarkConflictingRecursively. The
	// moveForward calls' processConflictingTransactions surfaces this set as
	// both the conflictingSet and losingTxHashesMap returns when the filter
	// short-circuits ProcessConflicting, so processRemainderTxHashes evicts
	// the cascade from the rebuilt chainedSubtrees (filtered by
	// losingTxHashesMap) and dequeueDuringBlockMovement drops any queue-
	// resident members (filtered by conflictingHashes).
	stp.reverseCascadedConflictingSet = make(map[chainhash.Hash]struct{})
	reverseCascadedConflictingSet := stp.reverseCascadedConflictingSet
	defer func() {
		stp.reverseCascadedConflictingSet = nil
	}()

	stp.clearStrandedHeld()
	defer stp.clearStrandedHeld()

	// The in-place fast path (issue 2269) takes the whole move back and forward when it applies. A decline
	// leaves everything as it found it and falls through to the loops below.
	slowBackBlocks, slowForwardBlocks := moveBackBlocks, moveForwardBlocks

	var (
		fastMarkOnLongestChain []chainhash.Hash
		fastDrain              *deferredBlockDrain
	)

	if stp.settings.BlockAssembly.ReorgFastPath {
		fast, fastErr := stp.reorgInPlace(ctx, moveBackBlocks, moveForwardBlocks, moveBackConflicting)
		if fastErr != nil {
			return fastErr
		}

		if fast != nil {
			slowBackBlocks, slowForwardBlocks = nil, nil
			movedBackBlockTxMap = fast.movedBack
			fastMarkOnLongestChain = fast.markOnLongestChain
			fastDrain = fast.drain
		}
	}

	// slowMarks keeps track of all the transactions that were in the blocks we moved back, which were on
	// the longest chain before the reorg, and which of them a moveForward block mines. They decide which
	// transactions are marked as on the longest chain when moving forward, and which as not.
	var slowMarks *movedBackMarks

	markWorkers := remainderWorkers(stp.settings.BlockAssembly.ProcessRemainderTxHashesConcurrency)

	if len(slowBackBlocks) > 0 || len(slowForwardBlocks) > 0 {
		var capacity uint64

		for _, block := range slowBackBlocks {
			capacity += block.TransactionCount
		}

		slowMarks = newMovedBackMarks(int(min(capacity, math.MaxInt32))) //nolint:gosec // only sizes the set
	}

	var reversedBlocks []chainhash.Hash

	// A forward block without subtrees returns before resetSubtreeState, so the step that
	// resizes the subtrees is the last forward block that has some, or the move-back when none does.
	resizeStep := -1

	for blockIdx, block := range slowForwardBlocks {
		if block != nil && len(block.Subtrees) > 0 {
			resizeStep = blockIdx
		}
	}

	for i, block := range slowBackBlocks {
		stp.reportProgressUnlessDone(ctx)

		// move back the block, getting all the transactions in the block and any conflicting hashes
		// when no forward block has subtrees, nothing after the move-back resizes them, so its last
		// step builds properly sized subtrees; each move-back rebuilds from a flat list, so the
		// earlier steps' output is replaced and stays at 1M leaves
		subtreesNodes, conflictingHashes, err := stp.moveBackBlock(ctx, block, resizeStep < 0 && i == len(slowBackBlocks)-1)
		if err != nil {
			return err
		}

		// A later failure puts back this step's output, not its input, so the
		// subtrees it replaced can be unmapped now. The mining snapshot still
		// holds the pre-reorg ones, so those stay until the refresh below.
		stp.closeRetiredSubtrees()

		if len(conflictingHashes) > 0 {
			// The block being moved back carried a non-empty
			// subtree.ConflictingNodes list. Its original moveForwardBlock
			// therefore invoked ProcessConflicting in the UTXO store,
			// swapping parent.SpendingDatas to the txs in
			// conflictingHashes and flipping the prior counter-spenders
			// to Conflicting=true. moveBack does not naturally undo those
			// UTXO-level side effects — call ReverseProcessConflicting so
			// the UTXO state matches what it would have been had the now-
			// orphaned block never been part of the chain.
			//
			// Touched hashes are added to processedConflictingHashesMap so
			// the subsequent moveForwardBlock pass can recognise both
			// sides of the swap (demoted hashes AND restored counters) and
			// skip re-running ProcessConflicting on them — the swap they
			// would have applied has already been applied (in the inverse
			// direction) and re-running corrupts the UTXO records.
			//
			// cascadedConflicting is the subset of touched whose flag
			// flipped to true (demoted txs + their unmined descendants).
			// These need eviction from the in-memory queue/subtrees so
			// the next mining candidate doesn't include them — collected
			// into reverseCascadedConflictingSet to feed downstream
			// dequeueDuringBlockMovement.
			// Filter out hashes that are re-mined in moveForwardBlocks. A tx
			// that appears in BOTH a moveBackBlock's subtree.ConflictingNodes
			// AND a moveForward block keeps the same canonical-spender
			// status across both forks, so the moveForward path's
			// ProcessConflicting handles it natively. Reversing it in
			// moveBack only to either re-process or filter-skip in
			// moveForward leaves UTXO state inconsistent with what the new
			// tip expects.
			reverseInputs := conflictingHashes[:0:0]
			for _, h := range conflictingHashes {
				if _, inForward := reMined[h]; inForward {
					stp.logger.Debugf("[reorgBlocks][%s] skipping reverse for tx %s — re-mined in a moveForward block", block.String(), h.String())
					continue
				}

				reverseInputs = append(reverseInputs, h)
			}

			cascadedConflicting, touched, reverseErr := utxostore.ReverseProcessConflicting(ctx, stp.utxoStore, block.Height, *block.Hash(), reverseInputs, stp.currentChainGuard())
			if reverseErr != nil {
				// what the failed reverse may have flipped to conflicting
				stp.txMetaEvictor.Evict(cascadedConflicting)

				return errors.NewProcessingError("[reorgBlocks][%s] error reversing conflict resolution from moved-back block", block.String(), reverseErr)
			}

			reversedBlocks = append(reversedBlocks, *block.Hash())

			for _, hash := range conflictingHashes {
				processedConflictingHashesMap[hash] = struct{}{}
			}

			for _, hash := range touched {
				processedConflictingHashesMap[hash] = struct{}{}
			}

			for _, hash := range cascadedConflicting {
				reverseCascadedConflictingSet[hash] = struct{}{}
			}

			// The reverse flipped these to conflicting in the store: the demoted
			// winners were non-conflicting while their block was on chain, so subtree
			// validation's txmeta cache may hold them as non-conflicting.
			stp.txMetaEvictor.Evict(cascadedConflicting)

			// Evict each newly-conflicting tx from block assembly's in-memory
			// subtree state. moveBackBlockCreateNewSubtrees has already
			// re-added the block's txs (including the demoted hashes) via
			// addNode before our Reverse decided to flip them. The forward
			// path's dequeueDuringBlockMovement only filters the QUEUE and
			// rebuilds via losingTxHashesMap — neither touches a tx that's
			// already settled in chainedSubtrees. Mirror what
			// BlockAssembler.markAsConflicting does on the validate-inputs
			// path: walk the cascade and call Remove on each.
			//
			// Counter-side (un-cascaded) hashes are intentionally NOT
			// re-added to chainedSubtrees here. Their state after the
			// reverse:
			//   - Conflicting=false in the UTXO store (valid mempool entry
			//     visible via RPC / GetSpend).
			//   - NOT in chainedSubtrees — they were Conflicting=true before
			//     the reverse and so never made it into the in-memory
			//     subtree. The reverse only flips the flag; it does not
			//     stp.Add them.
			// Re-introduction to the mining flow therefore depends on:
			//   - Validator re-feeding from gossip (works when other nodes
			//     also held the tx), or
			//   - Operator RPC resubmit.
			// For a tx only this node held — which is rare since the
			// original demotion was triggered by a competing mined tx the
			// rest of the network saw too — the counter is effectively
			// shelved until resubmit. The alternative is calling stp.Add
			// here per counter, but that needs the tx body in hand and
			// risks adding txs whose parents are still missing post-reorg.
			// Documented gap, not silently swept under "valid mempool entry".
			//
			// Warn-and-continue on Remove error (mirrors BlockAssembler.go:2551).
			// Failing the reorg here would not roll the UTXO mutations back —
			// the cascade is already committed as Conflicting=true, the
			// counter-side already Spend/Unmarked. The realistic Remove failure
			// is "tx already absent" (race with a concurrent eviction) which is
			// the desired end state anyway. A genuine corruption case is
			// recoverable via the next reorg/reset or `teranode-cli
			// resetblockassembly --validate-inputs` — the same recovery path
			// the validate-inputs cascade relies on.
			for _, h := range cascadedConflicting {
				if removeErr := stp.Remove(ctx, h); removeErr != nil {
					stp.logger.Warnf("[reorgBlocks][%s] failed to evict reverse-demoted tx %s from in-memory subtree: %v", block.String(), h.String(), removeErr)
				}
			}

			// Persist the newly-conflicting demoted txs (and their cascaded
			// descendants) into the on-disk subtrees that contain them.
			// markConflictingTxsInSubtrees only adds — never removes — so
			// running it here keeps the "subtree.ConflictingNodes is the
			// historical superset of every tx ever flagged conflicting"
			// invariant intact. Without this, only the moveForward path
			// would persist (via processConflictingTransactions →
			// markConflictingTxsInSubtrees), and the filter that
			// short-circuits ProcessConflicting on reverse-cascade hashes
			// would skip that persist too.
			if len(cascadedConflicting) > 0 {
				cascadeMap := txmap.NewSplitSwissMap(len(cascadedConflicting))
				for _, h := range cascadedConflicting {
					_ = cascadeMap.Put(h, 1)
				}

				if err = stp.markConflictingTxsInSubtrees(ctx, cascadeMap); err != nil {
					return errors.NewProcessingError("[reorgBlocks][%s] error marking reverse-cascade conflicting txs in subtrees", block.String(), err)
				}
			}
		}

		// add all the transactions in the block to the moved-back set
		parallelFor(len(subtreesNodes), markWorkers, func(i int) { slowMarks.add(subtreesNodes[i]) })

		stp.phases.done("move_back")
	}

	// The reverses undid the forward operations of these blocks, so their checklists no longer
	// describe the store. Retire them with one WAL scan for the whole reorg. The reverses have
	// committed, so a failure here must not fail the reorg: a re-add of the block or the next startup
	// retires a checklist whose winners are reversed.
	if retireErr := utxostore.RetireConflictIntentsForBlocks(ctx, stp.utxoStore, reversedBlocks); retireErr != nil {
		stp.logger.Warnf("[reorgBlocks] could not retire the forward conflict checklists of %d reversed blocks: %v", len(reversedBlocks), retireErr)
	}

	if slowMarks != nil {
		if err = slowMarks.freeze(markWorkers); err != nil {
			return errors.NewProcessingError("[reorgBlocks] error freezing the set of the moved-back transactions", err)
		}
	}

	if len(slowBackBlocks) > 0 {
		// we've moved back x blocks, we need to set the current block header to the parent of the last block we moved back
		lastMoveBackBlock := moveBackBlocks[len(moveBackBlocks)-1]
		parentHeader, _, err := stp.blockchainClient.GetBlockHeader(ctx, lastMoveBackBlock.Header.HashPrevBlock)
		if err != nil {
			return errors.NewProcessingError("[reorgBlocks] error getting parent block header during reorg", err)
		}

		stp.currentBlockHeader.Store(parentHeader)

		// Point the mining snapshot at the moved-back subtrees, on the parent
		// they are valid on, so it stops holding the pre-reorg subtrees until the
		// first forward step completes one. Then unmap the pre-reorg subtrees the
		// move-back retired: from here a failure goes back to this output.
		stp.updatePrecomputedMiningData()
		stp.closeRetiredSubtrees()

		stp.phases.done("move_back_finish")
	}

	var (
		transactionMap     *SortedHashSet
		losingTxHashesMap  txmap.TxMap
		markOnLongestChain = make([]chainhash.Hash, 0, 1024)
		rawLosingTxHashes  = make([]chainhash.Hash, 0, 1024)
	)

	markOnLongestChain = append(markOnLongestChain, fastMarkOnLongestChain...)

	stp.reorgForwardTxMapSubtrees = []chainhash.Hash{}
	defer func() { stp.reorgForwardTxMapSubtrees = nil }()

	for blockIdx, block := range slowForwardBlocks {
		stp.reportProgressUnlessDone(ctx)

		resizeSubtrees := blockIdx == resizeStep
		// we skip the notifications for now and do them all at the end
		// transactionMap is returned so we can check which transactions need to be marked as on the longest chain
		//
		// Every step asks to drain the queue, not only the last. A step whose
		// block has no subtrees, or only ones block assembly already holds,
		// skips the drain, and has no mined tx to filter against. The drain above took
		// the backlog from before the reorg; what arrived since is filtered
		// against the block whose step drains it, and once in the subtrees,
		// by each later block's remainder pass. Draining on the last step
		// alone filtered those arrivals against the last block, and a tx an
		// earlier forward block mined went back into block assembly. A step
		// that fails after its drain puts back its input, which lacks what it
		// drained. The reset that follows a failed fork reorg reloads every tx
		// the store marks unmined, and a queued tx is one, as with the last
		// step's drain before. A tx that arrives after its own block's step is
		// checked against that block's kept set on arrival, or when placed if
		// it arrived before the set was kept, while blockassembly_minedTxSetRetention lasts (recent_mined_sets.go).
		// One a positive double-spend window holds back past its block's drain
		// reaches only later blocks' filters and the kept sets.
		if transactionMap, losingTxHashesMap, err = stp.moveForwardBlock(ctx, block, true, processedConflictingHashesMap, false, resizeSubtrees); err != nil {
			return err
		}

		markedBefore := len(markOnLongestChain)

		if transactionMap != nil {
			markOnLongestChain = append(markOnLongestChain, slowMarks.markForward(transactionMap, markWorkers)...)
		}

		// D2 of this step: the block's transactions the moved-back blocks did not have.
		stp.phases.count("d2", len(markOnLongestChain)-markedBefore)

		if losingTxHashesMap != nil && losingTxHashesMap.Length() > 0 {
			rawLosingTxHashes = appendAllTxHashes(rawLosingTxHashes, losingTxHashesMap)
		}

		stp.currentBlockHeader.Store(block.Header)

		// This block is committed: drain and log now rather than let a
		// benign post-commit residual be misattributed as a pre-commit
		// failure by the next iteration's moveForwardBlock call.
		stp.drainAndLogDiskTxMapErr("reorgBlocks_moveforward_commit")

		stp.phases.done("forward_mark_sets")

		// The step's input is no longer a rollback target: refresh the mining
		// snapshot and unmap the subtrees it replaced, as finalizeBlockProcessing
		// does for a block outside a reorg.
		stp.updatePrecomputedMiningData()
		stp.closeRetiredSubtrees()

		stp.phases.done("forward_snapshot")
	}

	// Last chance to fail the whole reorg before the external, irreversible
	// work below (UTXO store marks, subtree announcements, SetBlockProcessedAt,
	// finalizeBlockProcessing): everything up to here is in-memory processor
	// state that the "err != nil" defer above still restores in full. A disk
	// tx map error recorded by the moveBack loop above, or anything not
	// already drained by the per-iteration log above, fails the reorg here
	// while rollback is still correct.
	//
	// Flush first: the moveBack loop's own writes (and any of the last
	// moveForward iteration's writes below logBufferSize) may still be
	// unflushed - see flushDiskTxMapWriters.
	stp.flushDiskTxMapWriters()

	if mapErr := stp.diskTxMapErr(); mapErr != nil {
		return errors.NewStorageError("[reorgBlocks] disk tx map storage error before committing reorg", mapErr)
	}

	losersMinedForward, err := stp.losersMinedInForwardBlocks(ctx, rawLosingTxHashes)
	if err != nil {
		return err
	}

	losingTxSet := make(map[chainhash.Hash]struct{})
	allLosingTxHashes := make([]chainhash.Hash, 0, len(rawLosingTxHashes))
	for _, hash := range rawLosingTxHashes {
		if _, ok := losersMinedForward[hash]; ok {
			continue
		}
		if _, ok := losingTxSet[hash]; ok {
			continue
		}
		losingTxSet[hash] = struct{}{}
		allLosingTxHashes = append(allLosingTxHashes, hash)
	}

	// Consolidate all "mark as not on longest chain" operations:
	// 1. Losing conflicting transactions from moveForward blocks
	// 2. Transactions from the moved-back blocks that are not in a moveForward block and
	//    are still in block assembly (moveBack minus moveForward, the same net set
	//    BlockAssembler.Reset marks on its own path)
	//
	// The moved-back blocks were on the longest chain, so setTxMined cleared unmined_since
	// on their txs. Those that the new chain does not mine are back in the mempool and
	// must be marked here; nothing else on this path does it.
	//
	// Pure mempool txs are deliberately NOT included (issue 2051). Every tx-creating path
	// writes a mempool tx with unmined_since set, and setTxMined only clears it for a block
	// on the longest chain, so a pure mempool tx needs no repair. The one way such a tx can
	// look mined without being in a moveBack block is a tip that was overtaken before block
	// assembly ever moved onto it. Block assembly replays every block that was the best tip
	// (best_tip_replay.go), so it moves onto such a tip and back off it, and the tip's txs
	// reach this path as moveBack txs; where it cannot move onto the tip, the replay marks
	// the tip's branch-only txs unmined itself. When the replay falls back to the best header
	// (a blockchain service without BlocksBetterThan, or a replay given up after repeated
	// failures), it skips such a tip, and block assembly then marks the branch-only txs of
	// recent fork blocks (BlockAssembler.markSkippedForkTxs). reset() keeps its
	// whole-assembly sweep as the catch-all. Folding the whole mempool in here cost a batch
	// write per mempool tx on every reorg — 380M records and ~8 minutes at scale, with block
	// assembly intake stalled throughout.
	//
	// The set is restricted to txs still in block assembly, not the whole moveBack-minus-
	// moveForward set: MarkTransactionsOnLongestChain treats a missing record as fatal, and
	// a tx block assembly still holds is guaranteed to exist. Reverse-cascade txs evicted by
	// stp.Remove above stay unmarked, as before.
	//
	// On the sql and aerospike stores MarkTransactionsOnLongestChain(false) keeps an existing
	// unmined_since and stamps only an absent one; the utxoset store restarts the clock on
	// purpose (see its MarkTransactionsOnLongestChain). Before that guard (issue 1768) every
	// reorg rewrote unmined_since = currentBlockHeight, which restarted the pruner's parent-preservation
	// clock for every unmined child while each parent's deleteAtHeight kept counting from
	// the original spend — a one-block fork opened a
	// blockHeightRetention-unminedTxRetention window in which parents were pruned from
	// under live children.
	var movedBackAssemblyHashes []chainhash.Hash

	// A held-back transaction the move-back dropped is out of the tx map, but no less a moved-back
	// transaction the winners may not mine: its record is still marked mined.
	if slowMarks != nil {
		movedBackAssemblyHashes = slowMarks.stillIn(stp.currentTxMap, markWorkers)
		movedBackAssemblyHashes = append(movedBackAssemblyHashes, slowMarks.notMined(stp.strandedHeldHashes())...)
	} else {
		movedBackAssemblyHashes = movedBackStillInAssembly(movedBackBlockTxMap, stp.currentTxMap)
		movedBackAssemblyHashes = append(movedBackAssemblyHashes, stp.strandedHeldNotMined(movedBackBlockTxMap)...)
	}

	movedBackBlockTxMap, slowMarks = nil, nil //nolint:ineffassign,wastedassign // free up memory

	// Partition into the two mark sets. partitionLongestChainMarks guarantees the
	// returned slices are disjoint and de-duplicated, which is the precondition for
	// running the two MarkTransactionsOnLongestChain calls concurrently below without
	// racing on the same UTXO record.
	filteredMarkOnLongestChain, allMarkFalse := partitionLongestChainMarks(markOnLongestChain, allLosingTxHashes, movedBackAssemblyHashes)

	stp.phases.count("mark_true", len(filteredMarkOnLongestChain))
	stp.phases.count("mark_false", len(allMarkFalse))
	stp.phases.done("mark_sets")

	// Store the subtrees this reorg built before any longest-chain mark, and announce them only
	// after the marks (issue 2269, decision 2). With blockassembly_storedPrefixTemplate on and
	// blockassembly_reorgAwaitedSubtrees set, only the first K0 are waited for here; the tail stays
	// queued and is announced when its store settles. With blockassembly_reorgStoreDeadline set, a store
	// that failed or did not finish in time fails the reorg here, before anything irreversible
	// below, and a reset follows (failedForkReorgNeedsReset). At 0 the wait is on ErrChan as before:
	// an error there still fails the reorg, a write that failed and went to the retry path does not.
	// The resizing step's subtrees are the ones stored here. When a forward step resized them, it
	// already sent them and most take the store's Exists path: that result covers the subtree
	// file only, and their meta can still be in flight (PR 4b sends once). When the move-back
	// resized them (no forward block has subtrees) the bulk build does not send, so this can be the
	// first write of every subtree. A send that writes the subtree is settled
	// when its meta part is too, so a meta failure or its write time counts against the deadline there.
	if err = stp.storeAndAnnounceChainedSubtrees(ctx, "reorgBlocks", stp.reorgAwaitedSubtrees(), true, stp.settings.BlockAssembly.ReorgStoreDeadline); err != nil {
		return err
	}

	stp.phases.done("store_wait")

	// Run mark(true) and mark(false) concurrently — they operate on disjoint tx hash sets
	// (guaranteed by partitionLongestChainMarks above).
	markGroup, markCtx := errgroup.WithContext(ctx)

	if len(filteredMarkOnLongestChain) > 0 {
		markGroup.Go(func() error {
			if err := stp.utxoStore.MarkTransactionsOnLongestChain(markCtx, filteredMarkOnLongestChain, true); err != nil {
				return errors.NewProcessingError("[reorgBlocks] error marking transactions as on longest chain in utxo store", err)
			}
			return nil
		})
	}

	if len(allMarkFalse) > 0 {
		markGroup.Go(func() error {
			return stp.markNotOnLongestChain(markCtx, moveBackBlocks, moveForwardBlocks, allMarkFalse)
		})
	}

	if err = markGroup.Wait(); err != nil {
		return err
	}

	stp.phases.done("marks")

	// Announce the subtrees stored above. The awaited ones are in the store, so the store's Exists
	// path announces them; with K0 the tail is tagged to announce when its queued store settles
	// (announceChainedSubtrees). Nothing waits for it. A failed announcing send (its retention update on the
	// Exists path, say) loses that one announcement and is only logged: the awaited send set the
	// same retention, and a reset is too high a price. Do not put the wait back.
	if err = stp.storeAndAnnounceChainedSubtrees(ctx, "reorgBlocks", 0, false, 0); err != nil {
		return err
	}

	stp.phases.done("announce")

	// Mark all the moveForwardBlocks as processed
	for _, block := range moveForwardBlocks {
		stp.reportProgressUnlessDone(ctx)

		if err = stp.blockchainClient.SetBlockProcessedAt(ctx, block.Header.Hash()); err != nil {
			return errors.NewProcessingError("[reorgBlocks][%s] error setting block processed_at timestamp: %v", block.String(), err)
		}
	}

	stp.phases.done("processed_at")

	// persist the current state
	if len(moveForwardBlocks) > 0 {
		stp.finalizeBlockProcessing(ctx, moveForwardBlocks[len(moveForwardBlocks)-1])
	} else if len(moveBackBlocks) > 0 {
		// we only moved back, finalize with the parent of the last block we moved back
		block, err := stp.blockchainClient.GetBlock(ctx, moveBackBlocks[len(moveBackBlocks)-1].Header.HashPrevBlock)
		if err != nil {
			return errors.NewProcessingError("[reorgBlocks] error getting parent block of last block we moved back", err)
		}
		stp.finalizeBlockProcessing(ctx, block)
	} else {
		return errors.NewProcessingError("[reorgBlocks] no blocks to finalize after reorg")
	}

	// The reorg is fully committed and finalized past this point (UTXO marks,
	// subtree announcements, SetBlockProcessedAt, finalizeBlockProcessing all
	// ran): log and count, don't fail an already-successful reorg.
	stp.drainAndLogDiskTxMapErr("reorgBlocks_commit")

	stp.phases.done("finalize")

	// Left for the dispatcher, which runs it after the response; only a reorg that succeeded leaves one.
	stp.pendingReorgDrain = fastDrain

	forkReorgSucceeded = true

	return nil
}

// appendAllTxHashes appends every hash in m to dst. The swiss-backed Iter
// callback returns "stop", not "continue", so it must return false to visit
// every entry; returning true would stop each bucket after its first entry.
func appendAllTxHashes(dst []chainhash.Hash, m txmap.TxMap) []chainhash.Hash {
	m.Iter(func(hash chainhash.Hash, _ uint64) bool {
		dst = append(dst, hash)
		return false
	})

	return dst
}

// movedBackStillInAssembly returns the moved-back transactions that no moveForward block mines
// and that block assembly still holds. Its tx map holds exactly the transactions in its
// subtrees, so it answers with one probe per moved-back transaction, rather than one per
// transaction in block assembly. A value of true in movedBack means a moveForward block mined
// the transaction. Coinbase placeholders are never in movedBack.
func movedBackStillInAssembly(movedBack map[chainhash.Hash]bool, txMap interface{ Exists(chainhash.Hash) bool }) []chainhash.Hash {
	hashes := make([]chainhash.Hash, 0, len(movedBack))

	for hash, minedForward := range movedBack {
		if minedForward {
			continue
		}

		if txMap.Exists(hash) {
			hashes = append(hashes, hash)
		}
	}

	return hashes
}

// losersMinedInForwardBlocks returns the hashes in losers that a moveForward block of this reorg
// also mined, by reading the subtrees behind those blocks' transaction maps. It reads nothing if
// there are no losers, which is the normal case. A subtree this node held as a chained subtree is
// left out of its block's transaction map (see processBlockSubtrees), so a loser that is only in
// such a subtree is not returned and stays a loser.
func (stp *SubtreeProcessor) losersMinedInForwardBlocks(ctx context.Context, losers []chainhash.Hash) (map[chainhash.Hash]struct{}, error) {
	if len(losers) == 0 {
		return nil, nil
	}

	wanted := make(map[chainhash.Hash]struct{}, len(losers))
	for _, hash := range losers {
		wanted[hash] = struct{}{}
	}

	found := make(map[chainhash.Hash]struct{})
	foundMu := sync.Mutex{}

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(stp.logger, g, stp.settings.BlockAssembly.MoveBackBlockConcurrency)

	for _, subtreeHash := range stp.reorgForwardTxMapSubtrees {
		g.Go(func() error {
			reader, err := stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtree)
			if err != nil {
				if reader, err = stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck); err != nil {
					return errors.NewProcessingError("[losersMinedInForwardBlocks] error getting subtree %s", subtreeHash.String(), err)
				}
			}

			defer func() {
				_ = reader.Close()
			}()

			err = forEachSubtreeLeafHash(reader, stp.settings.SubtreeValidation.MaxIncomingSubtreeBytes, func(hash chainhash.Hash) {
				if _, ok := wanted[hash]; ok {
					foundMu.Lock()
					found[hash] = struct{}{}
					foundMu.Unlock()
				}
			})
			if err != nil {
				return errors.NewProcessingError("[losersMinedInForwardBlocks] error reading subtree %s", subtreeHash.String(), err)
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	return found, nil
}

// subtreeLeafScanBufferBytes is the read buffer forEachSubtreeLeafHash streams a subtree's
// leaves through: 1,365 leaf records of 48 bytes, rather than the whole leaf section.
const subtreeLeafScanBufferBytes = 64 * 1024

// forEachSubtreeLeafHash calls fn with the hash of each leaf in the serialized subtree that
// reader holds, in order, and keeps only one read buffer. It reads the same bytes as the
// transaction-map build (deserializeHashesIntoBuckets) and, like it, does not check that the
// leaves hash to the subtree's key. A header that claims more leaves than maxSubtreeBodyBytes
// can hold, or a file that ends before its last leaf, is an error. It stops after the leaves
// and does not read the conflicting-node trailer.
func forEachSubtreeLeafHash(reader io.Reader, maxSubtreeBodyBytes int64, fn func(chainhash.Hash)) error {
	if maxSubtreeBodyBytes < subtreeHeaderAndCountSize+subtreeCountFieldBytes {
		return errors.NewProcessingError("invalid maxSubtreeBodyBytes %d: too small to hold an empty subtree", maxSubtreeBodyBytes)
	}

	var hdr [subtreeHeaderAndCountSize]byte
	if _, err := io.ReadFull(reader, hdr[:]); err != nil {
		return errors.NewProcessingError("unable to read header+leaf count", err)
	}

	numLeaves := binary.LittleEndian.Uint64(hdr[subtreeHeaderBytes:])

	maxLeaves := uint64(maxSubtreeBodyBytes-subtreeHeaderAndCountSize-subtreeCountFieldBytes) / subtreeLeafBytes // nolint: gosec // positive, checked above
	if numLeaves > maxLeaves {
		return errors.NewProcessingError("subtree header claims %d leaves, more than a %d-byte subtree can hold", numLeaves, maxSubtreeBodyBytes)
	}

	buf := make([]byte, subtreeLeafScanBufferBytes-subtreeLeafScanBufferBytes%subtreeLeafBytes)

	for remaining := numLeaves; remaining > 0; {
		chunk := min(remaining, uint64(len(buf)/subtreeLeafBytes))
		records := buf[:chunk*subtreeLeafBytes]

		if _, err := io.ReadFull(reader, records); err != nil {
			return errors.NewProcessingError("unable to read leaves", err)
		}

		for off := 0; off < len(records); off += subtreeLeafBytes {
			fn(chainhash.Hash(records[off : off+subtreeHashBytes]))
		}

		remaining -= chunk
	}

	return nil
}

// partitionLongestChainMarks splits transactions into the two disjoint sets used by the
// concurrent MarkTransactionsOnLongestChain calls during a reorg:
//
//   - markTrue: hashes to mark as on the longest chain (the moveForward "winning" txs).
//   - markFalse: hashes to mark as not on the longest chain (losing conflicting txs plus
//     the moved-back txs that are not in a moveForward block and are still in block
//     assembly).
//
// losingTxHashes is expected to already be deduped (against the moveForward blocks' txs and itself);
// assemblyHashes are the moved-back transactions still in block assembly. A coinbase
// placeholder or a duplicate in either is dropped. The returned slices are guaranteed to be:
//
//   - de-duplicated (markFalse contains each hash at most once), and
//   - mutually disjoint — any hash present in both the markOnLongestChain input and the
//     mark-false sources is placed in markFalse ONLY.
//
// Disjointness is the safety precondition for issuing mark(true) and mark(false)
// concurrently against the UTXO store; without it the two calls could race on the same
// record with a nondeterministic winner. Letting mark(false) win for overlapping hashes
// preserves the previous sequential behaviour, where mark(false) ran after mark(true).
func partitionLongestChainMarks(markOnLongestChain, losingTxHashes, assemblyHashes []chainhash.Hash) (markTrue, markFalse []chainhash.Hash) {
	markFalseSet := make(map[chainhash.Hash]struct{}, len(losingTxHashes)+len(assemblyHashes))
	markFalse = make([]chainhash.Hash, 0, len(losingTxHashes)+len(assemblyHashes))

	add := func(hash chainhash.Hash) {
		if hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			return
		}
		if _, dup := markFalseSet[hash]; dup {
			return
		}
		markFalseSet[hash] = struct{}{}
		markFalse = append(markFalse, hash)
	}

	// losing txs first, then assembly txs — preserves the previous append order.
	for _, hash := range losingTxHashes {
		add(hash)
	}
	for _, hash := range assemblyHashes {
		add(hash)
	}

	markTrue = make([]chainhash.Hash, 0, len(markOnLongestChain))
	for _, hash := range markOnLongestChain {
		if _, isMarkFalse := markFalseSet[hash]; isMarkFalse {
			continue
		}
		markTrue = append(markTrue, hash)
	}

	return markTrue, markFalse
}

func (stp *SubtreeProcessor) markNotOnLongestChain(ctx context.Context, moveBackBlocks []*model.Block, moveForwardBlocks []*model.Block, markNotOnLongestChain []chainhash.Hash) error {
	if len(moveBackBlocks) == 1 && len(moveForwardBlocks) == 0 {
		// special case: likely an invalidation; validate whether to update the transactions or not
		_, blockHeaderMeta, err := stp.blockchainClient.GetBlockHeader(ctx, moveBackBlocks[0].Header.Hash())
		if err != nil {
			return errors.NewProcessingError("[reorgBlocks] error getting block header meta for block we moved back", err)
		}

		if blockHeaderMeta.Invalid {
			// the block we moved back is invalid, so we cannot just mark all transactions as not on the longest chain
			markNotOnLongestChain, err = stp.checkMarkNotOnLongestChain(ctx, moveBackBlocks[0], markNotOnLongestChain)
			if err != nil {
				return errors.NewProcessingError("[reorgBlocks] error checking which transactions to mark as not on longest chain", err)
			}
		}
	}

	// check again if we have any transactions to mark, after the checkMarkNotOnLongestChain
	if len(markNotOnLongestChain) > 0 {
		if err := stp.utxoStore.MarkTransactionsOnLongestChain(ctx, markNotOnLongestChain, false); err != nil {
			return errors.NewProcessingError("[reorgBlocks] error marking transactions as not on longest chain in utxo store", err)
		}
	}

	return nil
}

func (stp *SubtreeProcessor) checkMarkNotOnLongestChain(ctx context.Context, invalidBlock *model.Block, markNotOnLongestChain []chainhash.Hash) ([]chainhash.Hash, error) {
	stp.logger.Infof("[reorgBlocks] block %s we moved back is invalid, checking whether to mark transactions as not on longest chain", invalidBlock.String())

	checkMarkNotOnLongestChain := make([]chainhash.Hash, 0, len(markNotOnLongestChain))

	_, lastBlockHeaderMetas, err := stp.blockchainClient.GetBlockHeaders(ctx, invalidBlock.Header.HashPrevBlock, 1000)
	if err != nil {
		return nil, errors.NewProcessingError("[reorgBlocks] error getting last block headers", err)
	}

	lastBlockHeaderIDs := make(map[uint32]bool)
	for _, header := range lastBlockHeaderMetas {
		lastBlockHeaderIDs[header.ID] = true
	}

	// At utxostore_laneMigration lanes no mined write fills block IDs, so a transaction a lane row of
	// the chain left after the invalid block takes stays on it, and one the lane index cannot judge is
	// not marked: the mark off would remove the markOwed stamp of a creating record that may be mined.
	var (
		laneSnap *lane.IndexSnapshot
		laneView *lane.ChainView
		unjudged []chainhash.Hash
	)

	readFields := []fields.FieldName{fields.BlockIDs}

	atLanes := stp.settings != nil && stp.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes
	if atLanes {
		readFields = append(readFields, fields.LanePosition)

		if laneSnap = lanereader.Current().Snapshot(); laneSnap != nil {
			var loaded bool
			if laneView, loaded = laneSnap.ViewFrom(*invalidBlock.Header.HashPrevBlock); !loaded {
				stp.logger.Warnf("[reorgBlocks] the lane index has not loaded block %s, the parent of invalid block %s", invalidBlock.Header.HashPrevBlock, invalidBlock.String())
			}
		} else {
			stp.logger.Warnf("[reorgBlocks] the lane index is not ready to judge the transactions of invalid block %s", invalidBlock.String())
		}
	}

	txMetas := make([]*meta.Data, len(markNotOnLongestChain))
	g, gCtx := errgroup.WithContext(ctx)
	// Use SafeSetLimit (matching every other SetLimit call in this file): it
	// panics loudly at setup if the computed limit is 0 (a misconfiguration with
	// both MaxMinedRoutines and GetBatcherSize at 0) rather than letting g.Go
	// deadlock on a zero-capacity semaphore. With defaults (MaxMinedRoutines=128)
	// this is always >= 1.
	util.SafeSetLimit(stp.logger, g, max(stp.settings.UtxoStore.MaxMinedRoutines, stp.settings.UtxoStore.GetBatcherSize*2))

	// we need to check each transaction in the block we moved back and see if it is still on the longest chain or not
	for idx, hash := range markNotOnLongestChain {
		h := hash // per-iteration copy for pointer safety
		g.Go(func() error {
			txMeta, err := stp.utxoStore.Get(gCtx, &h, readFields...)
			if err != nil {
				return errors.NewProcessingError("[reorgBlocks] error getting transaction from utxo store", err)
			}

			txMetas[idx] = txMeta

			return nil
		})
	}

	if err = g.Wait(); err != nil {
		return nil, err
	}

	for idx, hash := range markNotOnLongestChain {
		txMeta := txMetas[idx]
		if txMeta == nil {
			// transaction not found, not OK
			return nil, errors.NewProcessingError("[reorgBlocks] transaction %s not found on longest chain", hash.String())
		}

		if atLanes {
			// A transaction with no lane position is left for block assembly's recheck too, which
			// marks it off if it carries no markOwed stamp and keeps a stamped one on the recheck.
			taken, judged := lanereader.JudgeTaken(laneSnap, laneView, txMeta.LanePosition)
			if !judged {
				unjudged = append(unjudged, hash)
			}

			if taken || !judged {
				continue
			}
		}

		if len(txMeta.BlockIDs) == 1 && txMeta.BlockIDs[0] == invalidBlock.ID {
			// the transaction is only in the invalid block, so it is definitely not on the longest chain
			checkMarkNotOnLongestChain = append(checkMarkNotOnLongestChain, hash)
		} else {
			foundInRecentBlock := false
			for _, blockID := range txMeta.BlockIDs {
				if lastBlockHeaderIDs[blockID] {
					// the transaction is still in one of the last 1000 blocks, so it is still on the longest chain
					// do not mark it as not on the longest chain
					foundInRecentBlock = true
					break
				}
			}

			if !foundInRecentBlock {
				// check BlockIDs to see if the transaction is still on the longest chain
				onLongestChain, err := stp.blockchainClient.CheckBlockIsInCurrentChain(ctx, txMeta.BlockIDs)
				if err != nil {
					return nil, errors.NewProcessingError("[reorgBlocks] error checking if transaction is on longest chain", err)
				}

				if !onLongestChain {
					checkMarkNotOnLongestChain = append(checkMarkNotOnLongestChain, hash)
				}
			}
		}
	}

	if len(unjudged) > 0 {
		stp.logger.Warnf("[reorgBlocks] the lane index cannot judge %d transactions of invalid block %s against the chain, so they are left for block assembly's recheck", len(unjudged), invalidBlock.String())

		stp.deferredMarkOffMu.Lock()
		stp.deferredMarkOff = append(stp.deferredMarkOff, unjudged...)
		stp.deferredMarkOffMu.Unlock()
	}

	return checkMarkNotOnLongestChain, nil
}

// TakeDeferredMarkOffs returns, and forgets, the transactions a reorg did not mark off the longest
// chain because the lane index could not judge them, for block assembly's recheck.
func (stp *SubtreeProcessor) TakeDeferredMarkOffs() []chainhash.Hash {
	stp.deferredMarkOffMu.Lock()
	defer stp.deferredMarkOffMu.Unlock()

	hashes := stp.deferredMarkOff
	stp.deferredMarkOff = nil

	return hashes
}

// setTxCountFromSubtrees recalculates the total transaction count
// by summing transactions across all subtrees, the current subtree,
// and the queue. This ensures the transaction count remains accurate
// after chain modifications.
func (stp *SubtreeProcessor) setTxCountFromSubtrees() {
	var (
		total      uint64
		subtreeLen uint64
		err        error
	)

	for _, subtree := range stp.chainedSubtrees {
		subtreeLen, err = safeconversion.IntToUint64(subtree.Length())
		if err != nil {
			stp.logger.Errorf("error converting subtree length: %s", err)
			continue
		}

		total += subtreeLen
	}

	currSubtreeLenUint64, err := safeconversion.IntToUint64(stp.currentSubtree.Load().Length())
	if err != nil {
		stp.logger.Errorf("error converting current subtree length: %s", err)
		return
	}

	// Stored once, from a local sum. Zeroing the counter and adding to it let a producer reading
	// it for the in-memory limit see a partial total and be admitted at the limit.
	stp.txCount.Store(total + currSubtreeLenUint64)
}

// moveBackBlock processes a block during downward chain movement.
//
// Parameters:
//   - ctx: Context for cancellation
//   - block: Block to process
//
// Returns:
//   - error: Any error encountered during processing
func (stp *SubtreeProcessor) moveBackBlock(ctx context.Context, block *model.Block, createProperlySizedSubtrees bool) (subtreesNodes [][]subtreepkg.Node, conflictingHashes []chainhash.Hash, err error) {
	if block == nil {
		return nil, nil, errors.NewProcessingError("[moveBackBlock] you must pass in a block to moveBackBlock")
	}

	_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "moveBackBlock",
		tracing.WithAlwaysSample(),
		tracing.WithCounter(prometheusSubtreeProcessorMoveBackBlock),
		tracing.WithHistogram(prometheusSubtreeProcessorMoveBackBlockDuration),
		tracing.WithLogMessage(stp.logger, "[moveBackBlock][%s] with %d subtrees", block.String(), len(block.Subtrees)),
	)
	defer func() {
		deferFn()
	}()

	// Read and validate the block's subtrees BEFORE anything is mutated. This is a
	// pure blob-store read that depends on nothing in the assembly, and every way
	// it can fail — a missing file, a subtree that does not match its key, a torn
	// meta — is a rejection of the whole move-back. Doing it after
	// removeCoinbaseUtxos meant those rejections landed with the coinbase UTXO and
	// its child spends already deleted, leaving handleReorg to fall back to a full
	// assembly reset on top of a half-mutated store, and to do it again on every
	// retry because nothing repairs the file.
	subtreesNodes, subtreeMetaTxInpoints, subtreePositions, conflictingHashes, err := stp.moveBackBlockGetSubtrees(ctx, block)
	if err != nil {
		return nil, nil, errors.NewProcessingError("[moveBackBlock][%s] error getting subtrees", block.String(), err)
	}

	// process coinbase utxos. This may remove this block's coinbase child-spends from
	// the assembly, which rebuilds and Closes the chained/current subtrees via
	// reChainSubtrees. Capture the previous subtree state AFTER this call so the bulk
	// build folds live, post-removal subtrees back in — capturing beforehand would read
	// Closed (mmap-unmapped) subtrees and re-add the just-removed spends.
	if err = stp.removeCoinbaseUtxos(ctx, block); err != nil {
		// no need to error out if the key doesn't exist anyway
		if !errors.Is(err, errors.ErrTxNotFound) {
			return nil, nil, errors.NewProcessingError("[moveBackBlock][%s] error removing coinbase utxo", block.String(), err)
		}
	}

	lastIncompleteSubtree := stp.currentSubtree.Load()
	chainedSubtrees := stp.chainedSubtrees

	// Bulk build: get block subtrees, collect all nodes, then build subtrees in parallel
	if subtreesNodes, conflictingHashes, err = stp.moveBackBlockBulkBuild(ctx, block, createProperlySizedSubtrees, chainedSubtrees, lastIncompleteSubtree,
		subtreesNodes, subtreeMetaTxInpoints, subtreePositions, conflictingHashes); err != nil {
		return nil, nil, err
	}

	// set the tx count from the subtrees
	stp.setTxCountFromSubtrees()

	// Clear the block's processed timestamp
	if err = stp.blockchainClient.SetBlockProcessedAt(ctx, block.Header.Hash(), true); err != nil {
		// Don't return error here, as this is not critical for the operation
		stp.logger.Errorf("[moveBackBlock][%s] error clearing block processed_at timestamp: %v", block.String(), err)
	}

	return subtreesNodes, conflictingHashes, nil
}

// moveBackBlockBulkBuild uses a single-pass bulk construction approach. Instead of calling
// addNode() per node (which acquires a mutex, checks IsComplete, and potentially calls
// processCompleteSubtree for each), this function:
//  1. Reads block subtrees from blob store (parallel, same as before)
//  2. Collects block nodes into a flat list, populating currentTxMap for new entries
//  3. Collects previous mempool nodes into the same flat list
//  4. Resets subtree state
//  5. Builds all subtrees in parallel using bulkBuildSubtrees
//
// This eliminates ~(N_block + N_mempool) mutex acquisitions per moveBack call.
func (stp *SubtreeProcessor) moveBackBlockBulkBuild(ctx context.Context, block *model.Block,
	createProperlySizedSubtrees bool,
	previousChainedSubtrees []*subtreepkg.Subtree,
	previousCurrentSubtree *subtreepkg.Subtree,
	subtreesNodes [][]subtreepkg.Node,
	subtreeMetaTxInpoints [][]subtreepkg.TxInpoints,
	subtreePositions [][]lane.TxPositions,
	conflictingHashes []chainhash.Hash) ([][]subtreepkg.Node, []chainhash.Hash, error) {

	_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "moveBackBlockBulkBuild",
		tracing.WithLogMessage(stp.logger, "[moveBackBlock:BulkBuild][%s] with %d subtrees", block.String(), len(block.Subtrees)),
	)
	defer deferFn()

	// Step 1 (reading and validating the block's subtrees) has already run in
	// moveBackBlock, before the UTXO store was touched.

	// Step 2: Estimate total node count for pre-allocation
	totalBlockNodes := 0
	for _, nodes := range subtreesNodes {
		totalBlockNodes += len(nodes)
	}
	totalPreviousNodes := 0
	for _, st := range previousChainedSubtrees {
		totalPreviousNodes += len(st.Nodes)
	}
	if previousCurrentSubtree != nil {
		totalPreviousNodes += len(previousCurrentSubtree.Nodes)
	}

	// Step 3: Collect block nodes and populate currentTxMap for new entries using bulk parallel insert.
	// Flatten block nodes (skipping coinbase) into parallel arrays for ParallelBulkSetIfNotExists.
	blockNodeCount := totalBlockNodes
	if len(subtreesNodes) > 0 {
		blockNodeCount-- // subtract coinbase from first subtree
	}

	flatHashes := make([]chainhash.Hash, 0, blockNodeCount)
	flatInpoints := make([]*subtreepkg.TxInpoints, 0, blockNodeCount)

	// The block's transactions were validated at its height: keep out the ones under other
	// rules than the next block's, as on every other way into the template.
	droppedFromBlock := false

	// droppedAt holds the positions, coinbase left out, of the block's nodes kept out here, for the
	// held walk below, whose arrays leave them out. Nil unless one is.
	var droppedAt map[int]struct{}

	pos := -1

	stp.droppedMu.Lock()
	for idx, subtreeNodes := range subtreesNodes {
		startIdx := 0
		if idx == 0 {
			startIdx = 1 // skip coinbase in first subtree
		}
		for i := startIdx; i < len(subtreeNodes); i++ {
			pos++

			if !stp.admitTxLocked(subtreeNodes[i].Hash, &subtreeMetaTxInpoints[idx][i], block.Height) {
				droppedFromBlock = true

				if droppedAt == nil {
					droppedAt = make(map[int]struct{})
				}

				droppedAt[pos] = struct{}{}

				continue
			}

			flatHashes = append(flatHashes, subtreeNodes[i].Hash)
			flatInpoints = append(flatInpoints, &subtreeMetaTxInpoints[idx][i])
		}
	}
	stp.droppedMu.Unlock()

	// held is nil, and costs nothing below, unless a block transaction is already pending.
	var held *heldChildren

	// allNodes is the list of the new assembly, in order, for the walk that holds a child behind its
	// pending parent. With no block transaction already pending nothing is held, the list is the block's
	// nodes and then the pending ones, and the build reads them where they are instead (issue 2269, PR 9).
	var allNodes []subtreepkg.Node

	// The streamed build reads the block's nodes and the pending ones where they are, so it needs
	// them all: a block transaction kept out above, or a pending one that spends it, takes the walk.
	streamed := !droppedFromBlock

	if len(flatHashes) > 0 {
		// The block's txs come back with their lane positions, so the subtrees rebuilt from them get
		// complete lane bitmaps.
		positions, err := stp.movedBackLanePositions(ctx, block, flatHashes, subtreePositions, droppedAt)
		if err != nil {
			// A strict failure lands after removeCoinbaseUtxos, but the read is the same either way: no
			// block tx descends from its own coinbase. It goes to handleReorg's reset as the bulk build's do.
			return nil, nil, err
		}

		wasSet := make([]bool, len(flatHashes))
		if splitMap, ok := stp.currentTxMap.(*SplitTxInpointsMap); ok {
			splitMap.ParallelBulkSetIfNotExistsAt(flatHashes, flatInpoints, positions, wasSet)
		} else {
			for i, hash := range flatHashes {
				var held lane.TxPositions
				if positions != nil {
					held = positions[i]
				}

				_, wasSet[i] = stp.currentTxMap.SetIfNotExistsAt(hash, flatInpoints[i], held)
			}
		}
		streamed = streamed && !slices.Contains(wasSet, false)

		if !streamed {
			// the held walk indexes the block's nodes, coinbase and kept-out ones left out, as the
			// arrays above do
			flatNodes := make([]subtreepkg.Node, 0, len(flatHashes))

			pos := -1

			for idx, subtreeNodes := range subtreesNodes {
				if idx == 0 {
					subtreeNodes = subtreeNodes[min(len(subtreeNodes), 1):]
				}

				for _, node := range subtreeNodes {
					pos++

					if _, dropped := droppedAt[pos]; dropped {
						continue
					}

					flatNodes = append(flatNodes, node)
				}
			}

			allNodes = make([]subtreepkg.Node, 0, totalBlockNodes+totalPreviousNodes)

			for i, set := range wasSet {
				if !set {
					// Already pending: it keeps its pending position, and a child of it waits there.
					if held == nil {
						held = newHeldChildren()
					}

					held.keep(flatHashes[i])

					continue
				}

				if held != nil && held.hold(flatNodes[i], flatInpoints[i].ParentTxHashes) {
					continue
				}

				allNodes = append(allNodes, flatNodes[i])
			}
		}
	}

	// Step 4: Collect previous mempool nodes (already in currentTxMap). One that spends a
	// transaction Step 3 kept out goes too, with its own descendants: the template would
	// otherwise hold a child without its parent. Previous nodes are in template order,
	// parents first, so one pass finds every descendant.
	keepPrevious := stp.keepPreviousNodeFunc(droppedFromBlock)

	var runs [][]subtreepkg.Node

	if streamed {
		// the block's nodes where they are, without the coinbase of its first subtree
		for idx, subtreeNodes := range subtreesNodes {
			if idx == 0 {
				subtreeNodes = subtreeNodes[min(len(subtreeNodes), 1):]
			}

			runs = append(runs, subtreeNodes)
		}

		for _, st := range previousChainedSubtrees {
			runs = append(runs, withoutCoinbasePlaceholder(st.Nodes))
		}

		if previousCurrentSubtree != nil {
			runs = append(runs, withoutCoinbasePlaceholder(previousCurrentSubtree.Nodes))
		}
	} else {
		for _, st := range previousChainedSubtrees {
			for _, node := range st.Nodes {
				if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) || !keepPrevious(node.Hash) {
					continue
				}
				if held != nil {
					allNodes = held.appendPending(allNodes, node, stp.currentTxMap.Get)
					continue
				}
				allNodes = append(allNodes, node)
			}
		}
		if previousCurrentSubtree != nil {
			for _, node := range previousCurrentSubtree.Nodes {
				if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) || !keepPrevious(node.Hash) {
					continue
				}
				if held != nil {
					allNodes = held.appendPending(allNodes, node, stp.currentTxMap.Get)
					continue
				}
				allNodes = append(allNodes, node)
			}
		}
		if held != nil {
			stp.dropStrandedHeld(block, held.stranded())
		}
	}

	// Step 5: Determine subtree size
	subtreeSize := int(stp.currentItemsPerFile.Load())
	if !createProperlySizedSubtrees {
		subtreeSize = 1024 * 1024
	}

	// Step 6: Reset subtree state with coinbase in first subtree
	newSubtree, err := stp.newSubtree(subtreeSize)
	if err != nil {
		return nil, nil, errors.NewProcessingError("[moveBackBlock:BulkBuild][%s] error creating new subtree", block.String(), err)
	}
	_ = newSubtree.AddCoinbaseNode()

	// The previous subtrees are retired, not closed, so a failed build can put
	// them back: a failed fork reorg's reset sweeps whatever subtrees are
	// installed, and the half-built ones would miss the unmined transactions
	// that were in the previous subtrees. They
	// are closed once this move-back returns.
	stp.retireSubtrees(stp.currentSubtree.Load())
	stp.currentSubtree.Store(newSubtree)

	stp.retireChainedSubtrees()

	// Step 7: Bulk build subtrees from all collected nodes
	var buildErr error

	if streamed {
		buildErr = stp.streamBuildSubtrees(ctx, runs, subtreeSize)
	} else {
		buildErr = stp.bulkBuildSubtrees(ctx, allNodes, subtreeSize)
	}

	if err := buildErr; err != nil {
		// The block's transactions stay in currentTxMap: the reset that follows a
		// failed fork reorg clears it.
		stp.restoreSubtrees(previousChainedSubtrees, previousCurrentSubtree)

		return nil, nil, errors.NewProcessingError("[moveBackBlock:BulkBuild][%s] error bulk building subtrees", block.String(), err)
	}

	return subtreesNodes, conflictingHashes, nil
}

// dropPrunedHashes returns hashes, in order, without the ones the UTXO store has no record of.
// Any other per-hash error is returned: it is no evidence the record is gone.
func (stp *SubtreeProcessor) dropPrunedHashes(ctx context.Context, hashes []chainhash.Hash) ([]chainhash.Hash, error) {
	if len(hashes) == 0 {
		return hashes, nil
	}

	unresolved := make([]*utxostore.UnresolvedMetaData, len(hashes))
	for i := range hashes {
		unresolved[i] = &utxostore.UnresolvedMetaData{Hash: hashes[i], Idx: i}
	}

	if err := stp.utxoStore.BatchDecorate(ctx, unresolved, fields.Conflicting); err != nil {
		return nil, err
	}

	kept := make([]chainhash.Hash, 0, len(hashes))

	for i, u := range unresolved {
		switch {
		case u.Err == nil:
			kept = append(kept, hashes[i])
		case errors.Is(u.Err, errors.ErrTxNotFound):
			stp.logger.Warnf("[SubtreeProcessor][Reset] conflict winner %s has been pruned, nothing to reverse", hashes[i])
		default:
			return nil, errors.NewProcessingError("[SubtreeProcessor][Reset] error reading conflict winner %s", hashes[i], u.Err)
		}
	}

	return kept, nil
}

// applyCoinbaseUtxos creates the block's coinbase, then recreates the txs deleted when the block was
// moved back: they spend the coinbase, so they come after it.
//
// With requeue set, a recreated tx that is not on the longest chain goes back into block assembly and
// leaves the remove map, where removeCoinbaseUtxos put it. A caller that reloads the unmined txs
// afterwards, as a reset does, passes false, or the tx would be in block assembly twice.
func (stp *SubtreeProcessor) applyCoinbaseUtxos(ctx context.Context, block *model.Block, requeue bool, skipNotification bool) error {
	if err := stp.processCoinbaseUtxos(ctx, block); err != nil {
		return err
	}

	restored, err := stp.restoreReorgDeletedTxs(ctx, block)
	if err != nil {
		return err
	}

	if !requeue {
		return nil
	}

	// At utxostore_laneMigration shadow a restored tx goes back into block assembly with the lane
	// position its recreated record holds, so the subtree it lands in keeps complete lane bitmaps.
	// At lanes it takes the record's copy of its parents' positions too.
	var positions []lane.TxPositions

	if stp.keepsLanePositions() && len(restored) > 0 {
		hashes := make([]chainhash.Hash, len(restored))
		for i, tx := range restored {
			hashes[i] = *tx.TxIDChainHash()
		}

		if positions, err = stp.lanePositionsFromUtxoStore(ctx, block, hashes); err != nil {
			// The restore has recreated the records and deleted its saved file, so a retry of this
			// move restores nothing: only a reset's unmined reload puts them back in block assembly.
			stp.requestLaneReset(block)

			return err
		}
	}

	for i, tx := range restored {
		hash := *tx.TxIDChainHash()

		_ = stp.removeMap.Delete(hash)

		inpoints, inpointsErr := subtreepkg.NewTxInpointsFromTx(tx)
		if inpointsErr != nil {
			return errors.NewProcessingError("[applyCoinbaseUtxos][%s] error reading the inputs of restored tx %s", block.String(), hash.String(), inpointsErr)
		}

		node := subtreepkg.Node{Hash: hash, Fee: tx.TotalInputSatoshis() - tx.TotalOutputSatoshis(), SizeInBytes: uint64(tx.Size())} //nolint:gosec // size is non-negative

		var held lane.TxPositions
		if positions != nil {
			held = positions[i]
		}

		// the recreated record's copy must have one position for each parent
		if stp.keepsParentPositions() && !held.HasParents(len(inpoints.ParentTxHashes)) {
			stp.requestLaneReset(block)

			lane.CountStrictRefusal(laneStrictService, lane.StrictStoreRead, lane.StrictReasonParentMissing, 1)

			return errors.NewProcessingError("[applyCoinbaseUtxos][%s] strict lane input: restored tx %s has no valid lane position for each of its parents", block.String(), hash.String())
		}

		if err = stp.addNodeAt(node, &inpoints, held, skipNotification); err != nil {
			return errors.NewProcessingError("[applyCoinbaseUtxos][%s] error adding restored tx %s to block assembly", block.String(), hash.String(), err)
		}
	}

	return nil
}

const unlockTimeout = 30 * time.Second

// removeCoinbaseUtxos removes the coinbase UTXO and its child spends from the UTXO store.
//
// The nil block / nil CoinbaseTx guard exists for the rollback paths that call
// this on the way out of a failure: moveBackBlock during a reorg, and the
// fast-forward reset unwind, both of which iterate blocks assembled elsewhere.
// Without the guard a nil coinbase turns a recoverable rollback into a panic
// inside the processor goroutine. Coinbase-divergence recovery only ever
// creates coinbases (ReconcileCoinbases -> processCoinbaseUtxos) and never
// reaches here.
//
// Parameters:
//   - ctx: Context for cancellation
//   - block: Block containing the coinbase transaction
//
// Returns:
//   - error: Any error encountered during removal
func (stp *SubtreeProcessor) removeCoinbaseUtxos(ctx context.Context, block *model.Block) error {
	if block == nil || block.CoinbaseTx == nil {
		return errors.NewProcessingError("[SubtreeProcessor][removeCoinbaseUtxos] block or coinbase transaction is nil")
	}

	// get all child spends of the coinbase, this will lock them in the utxo store
	// so they cannot be spent while we are processing the reorg
	childSpendHashes, missingHashes, err := utxostore.GetAndLockChildrenSkippingMissing(ctx, stp.utxoStore, *block.CoinbaseTx.TxIDChainHash())
	if err != nil {
		// the walk reports ErrTxNotFound only for the coinbase itself: a descendant whose record is
		// gone is skipped and returned in missingHashes, so it cannot cancel the cleanup
		if errors.Is(err, errors.ErrTxNotFound) {
			// coinbase tx not found, nothing to do
			return nil
		}

		return errors.NewProcessingError("[removeCoinbaseUtxos][%s] error getting child spends for coinbase tx %s", block.String(), block.CoinbaseTx.String(), err)
	}

	// a parent's spending data still names these, but their records are gone, so there is nothing
	// to save or delete for them in the utxo store. This move-back saves and deletes every descendant
	// the walk returns that is still in the store when it is saved; one that vanishes after the lock
	// is counted in teranode_subtreeprocessor_reorg_deleted_txs_vanished_total and only removed from
	// block assembly. A descendant reachable only through a missing record is not reached by the
	// walk, so its utxo record is not saved or deleted; if block assembly holds it, the cascade below
	// still takes it out of the assembly.
	for i := range missingHashes {
		stp.logger.Errorf("[removeCoinbaseUtxos][%s] skipping tx %s, a descendant of coinbase tx %s named by its parent's spending data but not in the utxo store", block.String(), missingHashes[i].String(), block.CoinbaseTx.TxIDChainHash().String())
	}

	// save the txs first: if a reorg returns to this block, they are recreated from this copy. The
	// saved file also lists the txs an earlier attempt already cleared from their parents, which the
	// walk above no longer finds, so it decides what is deleted.
	savedHashes, err := stp.keepReorgDeletedTxs(ctx, block, childSpendHashes)
	if err != nil {
		unlockHashes := make([]chainhash.Hash, 0, len(childSpendHashes)+1)
		unlockHashes = append(unlockHashes, childSpendHashes...)
		unlockHashes = append(unlockHashes, *block.CoinbaseTx.TxIDChainHash())

		unlockCtx, cancelUnlock := context.WithTimeout(context.WithoutCancel(ctx), unlockTimeout)
		unlockErr := stp.utxoStore.SetLocked(unlockCtx, unlockHashes, false)

		cancelUnlock()

		if unlockErr != nil {
			stp.logger.Errorf("[removeCoinbaseUtxos][%s] error unlocking the txs of coinbase tx %s: %v", block.String(), block.CoinbaseTx.String(), unlockErr)
		}

		return errors.NewProcessingError("[removeCoinbaseUtxos][%s] error saving child spends of coinbase tx %s", block.String(), block.CoinbaseTx.String(), err)
	}

	if len(savedHashes) > 0 {
		stp.logger.Warnf("[removeCoinbaseUtxos][%s] removing %d child spends of coinbase tx %s", block.String(), len(savedHashes), block.CoinbaseTx.String())
	}

	// remove all the saved txs from the utxo store
	for _, childSpendHash := range savedHashes {
		if err = utxostore.DeleteWithParents(ctx, stp.utxoStore, &childSpendHash); err != nil {
			return errors.NewProcessingError("[removeCoinbaseUtxos][%s] error deleting child spend utxo for tx %s", block.String(), childSpendHash.String(), err)
		}

		// add to txRemoveMap to make sure queued transactions are not processed
		if !stp.removeMap.Exists(childSpendHash) {
			if err = stp.removeMap.Put(childSpendHash, 1); err != nil {
				return errors.NewProcessingError("[removeCoinbaseUtxos][%s] error adding child spend to remove map for tx %s", block.String(), childSpendHash.String(), err)
			}
		}
	}

	// a tx the walk locked whose record vanished before the save is in neither savedHashes nor
	// missingHashes. Like a missing tx it has no record left to delete, but block assembly can still
	// hold a copy of either: mark them for removal and take them out of the subtrees with the saved txs
	goneHashes := append(make([]chainhash.Hash, 0, len(missingHashes)), missingHashes...)

	savedSet := make(map[chainhash.Hash]struct{}, len(savedHashes))
	for _, savedHash := range savedHashes {
		savedSet[savedHash] = struct{}{}
	}

	for _, childSpendHash := range childSpendHashes {
		if _, saved := savedSet[childSpendHash]; !saved {
			goneHashes = append(goneHashes, childSpendHash)
		}
	}

	for _, goneHash := range goneHashes {
		if !stp.removeMap.Exists(goneHash) {
			if err = stp.removeMap.Put(goneHash, 1); err != nil {
				return errors.NewProcessingError("[removeCoinbaseUtxos][%s] error adding missing child spend to remove map for tx %s", block.String(), goneHash.String(), err)
			}
		}
	}

	// the walk cannot reach a descendant whose only path from the coinbase runs through a missing
	// record, but block assembly can hold one, and it must not stay there with its parent gone. Find
	// such descendants, and any of a vanished tx, from the assembly's own parent links. The saved txs
	// are roots too: the walk named their spenders, but a spend made with IgnoreLocked can land behind
	// it, and a tx must not stay in the assembly with its parent deleted. The pass reads the whole
	// assembly, so a move-back with nothing missing or vanished skips it and leaves such a late spender
	// to the parent chain check of the next unmined reload.
	var assemblyDescendants []chainhash.Hash

	if len(goneHashes) > 0 {
		assemblyDescendants = stp.inAssemblyDescendantsOf(savedHashes, goneHashes)

		for _, descendantHash := range assemblyDescendants {
			stp.logger.Errorf("[removeCoinbaseUtxos][%s] removing tx %s from block assembly, it descends from a tx this move-back removed or found missing, its utxo record is left in place", block.String(), descendantHash.String())

			if !stp.removeMap.Exists(descendantHash) {
				if err = stp.removeMap.Put(descendantHash, 1); err != nil {
					return errors.NewProcessingError("[removeCoinbaseUtxos][%s] error adding descendant of a missing tx to remove map for tx %s", block.String(), descendantHash.String(), err)
				}
			}
		}
	}

	removeFromSubtrees := make([]chainhash.Hash, 0, len(savedHashes)+len(goneHashes)+len(assemblyDescendants))
	removeFromSubtrees = append(removeFromSubtrees, savedHashes...)
	removeFromSubtrees = append(removeFromSubtrees, goneHashes...)
	removeFromSubtrees = append(removeFromSubtrees, assemblyDescendants...)

	// remove from the subtree processor as well
	if err = stp.removeTxsFromSubtrees(ctx, removeFromSubtrees); err != nil {
		return errors.NewProcessingError("[removeCoinbaseUtxos][%s] error removing child spends from subtrees", block.String(), err)
	}

	if err = stp.utxoStore.Delete(ctx, block.CoinbaseTx.TxIDChainHash()); err != nil {
		return errors.NewProcessingError("[removeCoinbaseUtxos][%s] error deleting utxos for tx %s", block.String(), block.CoinbaseTx.String(), err)
	}

	return nil
}

// inAssemblyDescendantsOf returns, in subtree order, every tx block assembly holds that spends a
// tx in removed or missing, directly or through other txs it holds. The hashes in removed and
// missing are not returned. Subtree order puts parents before children, so one pass with
// rejectConflicting, which adds each match to the set, finds the whole cascade. It reads the
// subtrees and the tx map, so it must run on the processor goroutine, before removeTxsFromSubtrees
// takes the removed txs out of the map.
func (stp *SubtreeProcessor) inAssemblyDescendantsOf(removed, missing []chainhash.Hash) []chainhash.Hash {
	gone := make(map[chainhash.Hash]struct{}, len(removed)+len(missing))

	for _, hash := range removed {
		gone[hash] = struct{}{}
	}

	for _, hash := range missing {
		gone[hash] = struct{}{}
	}

	var descendants []chainhash.Hash

	visit := func(nodes []subtreepkg.Node) {
		for _, node := range nodes {
			if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
				continue
			}

			if _, ok := gone[node.Hash]; ok {
				continue
			}

			// a node with no tx map entry has no known parents, so it cannot be matched by parent
			txInpoints, _ := stp.currentTxMap.Get(node.Hash)

			if rejectConflicting(node.Hash, txInpoints, gone) {
				descendants = append(descendants, node.Hash)
			}
		}
	}

	for _, chainedSubtree := range stp.chainedSubtrees {
		visit(chainedSubtree.Nodes)
	}

	if currentSubtree := stp.currentSubtree.Load(); currentSubtree != nil {
		visit(currentSubtree.Nodes)
	}

	return descendants
}

// moveBackStoreReadBatchSize caps how many records one txInpointsFromUtxoStore store call asks for.
// A subtree can hold 2,097,152 nodes, and one Aerospike batch request for all of them is about
// 216 MiB, over the client's 120 MiB buffer cap. 16,384 keys is about 1.7 MiB per request. It is a
// var so a test can shrink it.
var moveBackStoreReadBatchSize = 16_384

// txInpointsFromUtxoStore reads the parent links of nodes from the utxo store, in batches of
// moveBackStoreReadBatchSize, for a moved-back block whose subtree meta was not written: below
// utxostore_laneMigration lanes with blockassembly_storeTxInpointsForSubtreeMeta off. A node whose
// record is gone, and the coinbase placeholder, get empty links; any other read failure is returned,
// so the move-back fails rather than return txs to block assembly blind.
func (stp *SubtreeProcessor) txInpointsFromUtxoStore(ctx context.Context, nodes []subtreepkg.Node) ([]subtreepkg.TxInpoints, error) {
	txInpoints := make([]subtreepkg.TxInpoints, len(nodes))
	unresolved := make([]*utxostore.UnresolvedMetaData, 0, len(nodes))

	for i := range nodes {
		if nodes[i].Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			continue
		}

		unresolved = append(unresolved, &utxostore.UnresolvedMetaData{Hash: nodes[i].Hash, Idx: i})
	}

	if len(unresolved) == 0 {
		return txInpoints, nil
	}

	for start := 0; start < len(unresolved); start += moveBackStoreReadBatchSize {
		end := min(start+moveBackStoreReadBatchSize, len(unresolved))

		if err := stp.utxoStore.BatchDecorate(ctx, unresolved[start:end], fields.TxInpoints); err != nil {
			return nil, err
		}
	}

	for _, item := range unresolved {
		switch {
		case item.Err != nil && errors.Is(item.Err, errors.ErrTxNotFound):
			continue
		case item.Err != nil:
			return nil, errors.NewProcessingError("error reading the parent links of tx %s", item.Hash.String(), item.Err)
		case item.Data != nil:
			txInpoints[item.Idx] = item.Data.TxInpoints
		}
	}

	return txInpoints, nil
}

// lanePositionsFromUtxoStore returns the lane positions (util/lane) each of hashes, txs that a
// move-back of block returns to block assembly, has in the UTXO store, the zero value for one it has
// none for, or nil when the pool keeps no positions (utxostore_laneMigration off). At lanes it reads
// each record's copy of its parents' positions with its own, in the same read; a record without a
// copy has none, which the caller judges. Below lanes this is where a
// moved-back block's txs get their positions. At lanes they come from the block's lane positions
// files, and this reads only for the txs a move-back restores that are in none of them: the saved
// descendants of an orphaned coinbase. It makes one read per tx, in the
// batches the parent-link read uses, run concurrently up to blockassembly_moveBackBlockConcurrency.
// Each batch allocates its own read entries and drops them once its positions are copied, so the
// memory held is the batches in flight, not the block.
//
// Below strict lane input a lanes read never stops a reorg: a failed batch call is logged, and an
// entry that fails on its own (a missing record, a per-record error) leaves its position 0, counted
// as without position when its subtree is stored. Under strict lane input
// (settings.UtxoStoreSettings.LaneStrict) any of these, or a record without a valid position, is
// an error, as a failed parent-link read is, so no tx returns to the pool without its position: our
// next block's rows would miss it and the mined step would refuse that block.
func (stp *SubtreeProcessor) lanePositionsFromUtxoStore(ctx context.Context, block *model.Block, hashes []chainhash.Hash) ([]lane.TxPositions, error) {
	if !stp.keepsLanePositions() || stp.utxoStore == nil || len(hashes) == 0 {
		return nil, nil
	}

	strict := stp.laneStrict()

	positions := make([]lane.TxPositions, len(hashes))

	readFields := []fields.FieldName{fields.LanePosition}
	if stp.keepsParentPositions() {
		readFields = append(readFields, fields.ParentLanePositions)
	}

	// the batches run concurrently, bounded as the subtree reads of a move-back are
	g := errgroup.Group{}
	util.SafeSetLimit(stp.logger, &g, stp.settings.BlockAssembly.MoveBackBlockConcurrency)

	for start := 0; start < len(hashes); start += moveBackStoreReadBatchSize {
		end := min(start+moveBackStoreReadBatchSize, len(hashes))

		g.Go(func() error {
			unresolved := make([]*utxostore.UnresolvedMetaData, end-start)
			for i := range unresolved {
				unresolved[i] = &utxostore.UnresolvedMetaData{Hash: hashes[start+i], Idx: start + i}
			}

			if err := stp.utxoStore.BatchDecorate(ctx, unresolved, readFields...); err != nil {
				if strict {
					return errors.NewProcessingError("[lanePositionsFromUtxoStore][%s] strict lane input: the lane positions of %d txs could not be read", block.String(), end-start, err)
				}

				stp.logger.Warnf("[moveBackBlock][%s] returning %d txs to block assembly without lane positions, which could not be read: %v", block.String(), end-start, err)

				return nil
			}

			// each batch writes its own range of positions
			for _, item := range unresolved {
				if item.Err == nil && item.Data != nil {
					positions[item.Idx] = lane.TxPositions{Own: item.Data.LanePosition, Parents: item.Data.ParentLanePositions}
				}

				if !strict || lane.Valid(positions[item.Idx].Own) {
					continue
				}

				if item.Err != nil {
					return errors.NewProcessingError("[lanePositionsFromUtxoStore][%s] strict lane input: the lane position of tx %s could not be read", block.String(), item.Hash.String(), item.Err)
				}

				lane.CountStrictRefusal(laneStrictService, lane.StrictStoreRead, lane.StrictReasonOwnMissing, 1)

				return errors.NewProcessingError("[lanePositionsFromUtxoStore][%s] strict lane input: tx %s has no valid lane position in the UTXO store", block.String(), item.Hash.String())
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	return positions, nil
}

// movedBackLanePositions returns the lane positions of each of hashes, the txs a move-back of block
// returns to block assembly: at utxostore_laneMigration lanes from filePositions, the positions its
// subtrees' files hold, and below lanes as lanePositionsFromUtxoStore does. hashes are the nodes of
// those subtrees in order, without the coinbase and the nodes at droppedAt, which counts from the
// first node after the coinbase. Each entry of filePositions is set to nil once copied, so the
// files' slices are not held while the txs go back into the pool.
//
// It is a pass of its own because the checks, made in the bulk build's loops, slowed a move-back on
// a disk tx map with lanes off.
func (stp *SubtreeProcessor) movedBackLanePositions(ctx context.Context, block *model.Block, hashes []chainhash.Hash,
	filePositions [][]lane.TxPositions, droppedAt map[int]struct{}) ([]lane.TxPositions, error) {
	if !stp.settings.UtxoStore.LaneMigration.StoresReorgFiles() {
		return stp.lanePositionsFromUtxoStore(ctx, block, hashes)
	}

	positions := make([]lane.TxPositions, 0, len(hashes))
	pos := -1

	for idx, subtreePositions := range filePositions {
		if idx == 0 {
			subtreePositions = subtreePositions[min(len(subtreePositions), 1):]
		}

		for _, position := range subtreePositions {
			pos++

			if _, dropped := droppedAt[pos]; !dropped {
				positions = append(positions, position)
			}
		}

		filePositions[idx] = nil
	}

	if len(positions) != len(hashes) {
		return nil, errors.NewProcessingError("[moveBackBlock][%s] %d lane positions for %d transactions", block.String(), len(positions), len(hashes))
	}

	return positions, nil
}

// moveBackBlockGetSubtrees reads the block's subtrees, the parent links of their nodes and their
// conflicting txs. At utxostore_laneMigration lanes it also reads each node's lane positions, its
// own and its parents', from the subtree's lane positions file; below lanes the positions returned
// are nil.
func (stp *SubtreeProcessor) moveBackBlockGetSubtrees(ctx context.Context, block *model.Block) ([][]subtreepkg.Node, [][]subtreepkg.TxInpoints, [][]lane.TxPositions, []chainhash.Hash, error) {
	_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "moveBackBlockGetSubtrees",
		tracing.WithLogMessage(stp.logger, "[moveBackBlock:GetSubtrees][%s] with %d subtrees: get subtrees", block.String(), len(block.Subtrees)),
	)
	defer deferFn()

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(stp.logger, g, stp.settings.BlockAssembly.MoveBackBlockConcurrency)

	// get all the subtrees in parallel
	subtreesNodes := make([][]subtreepkg.Node, len(block.Subtrees))
	subtreeMetaTxInpoints := make([][]subtreepkg.TxInpoints, len(block.Subtrees))
	conflictingHashes := make([]chainhash.Hash, 0, 1024) // preallocate some space
	conflictingHashesMu := sync.Mutex{}

	var subtreePositions [][]lane.TxPositions

	atLanes := stp.settings.UtxoStore.LaneMigration.StoresReorgFiles()
	if atLanes {
		subtreePositions = make([][]lane.TxPositions, len(block.Subtrees))
	}

	for idx, subtreeHash := range block.Subtrees {
		idx := idx
		subtreeHash := subtreeHash

		g.Go(func() error {
			subtreeReader, err := stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtree)
			if err != nil {
				subtreeReader, err = stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
				if err != nil {
					return errors.NewServiceError("[moveBackBlock:GetSubtrees][%s] error getting subtree %s", block.String(), subtreeHash.String(), err)
				}
			}

			defer func() {
				_ = subtreeReader.Close()
			}()

			subtree := &subtreepkg.Subtree{}

			if err = subtree.DeserializeFromReader(subtreeReader); err != nil {
				return errors.NewProcessingError("[moveBackBlock:GetSubtrees][%s] error deserializing subtree", block.String(), err)
			}

			// Bind the file to the key it was fetched under before its nodes are
			// used, the same check Block.GetAndValidateSubtrees makes on the
			// validation path. Without it a foreign subtree stored under this key has
			// its nodes inserted into currentTxMap carrying the committed subtree's
			// positional inpoints, and handleReorg only falls back to a reset on
			// error — so it poisons assembly state rather than failing. It has to sit
			// here rather than only in the meta reader below, because a subtree meta
			// is not always stored and the else branch reads none.
			if err := model.ValidateSubtreeMatchesKey(subtree, subtreeHash); err != nil {
				return errors.NewProcessingError("[moveBackBlock:GetSubtrees][%s]", block.String(), err)
			}

			subtreesNodes[idx] = subtree.Nodes

			if subtreeHash.IsEqual(subtreepkg.CoinbasePlaceholderHash) {
				// Skip coinbase placeholder subtree
				stp.logger.Debugf("[moveBackBlock:GetSubtrees][%s] skipping coinbase placeholder subtree %s", block.String(), subtreeHash.String())
				subtreeMetaTxInpoints[idx] = make([]subtreepkg.TxInpoints, len(subtree.Nodes))
				if atLanes {
					subtreePositions[idx] = make([]lane.TxPositions, len(subtree.Nodes))
				}

				return nil
			}

			if stp.settings.SubtreeMetaStored() {
				subtreeMetaReader, err := stp.subtreeStore.GetIoReader(gCtx, subtreeHash[:], fileformat.FileTypeSubtreeMeta)
				if err != nil {
					stp.reorgFileFailed(gCtx, block, subtreeHash, lane.ReorgFileMeta, reorgFileOpenFailure(err), err)

					return errors.NewServiceError("[moveBackBlock:GetSubtrees][%s] error getting subtree meta %s", block.String(), subtreeHash.String(), err)
				}

				defer func() {
					_ = subtreeMetaReader.Close()
				}()

				// Validate the meta header against the subtree before deserializing
				// (issue 1425): an over-long torn file panics inside the raw
				// deserializer, and this call runs in an errgroup goroutine where a
				// panic kills the process — recurring on every restart, since the
				// file is on disk.
				reader := &readErrorRecorder{reader: subtreeMetaReader}

				subtreeMeta, err := model.NewSubtreeMetaFromValidatedReader(*subtreeHash, subtree, reader)
				if err != nil {
					reason := lane.ReorgFileDamaged
					if reader.err != nil {
						reason = lane.ReorgFileReadFailed
					}

					stp.reorgFileFailed(gCtx, block, subtreeHash, lane.ReorgFileMeta, reason, err)

					return errors.NewProcessingError("[moveBackBlock:GetSubtrees][%s] error deserializing subtree meta", block.String(), err)
				}

				subtreeMetaTxInpoints[idx] = subtreeMeta.TxInpoints
			} else {
				// no subtree meta was written for this block, so read the parent links from the utxo
				// store: the descendant cascades need them for the txs this move-back returns to
				// block assembly
				subtreeMetaTxInpoints[idx], err = stp.txInpointsFromUtxoStore(gCtx, subtree.Nodes)
				if err != nil {
					return errors.NewProcessingError("[moveBackBlock:GetSubtrees][%s] error reading the parent links of subtree %s", block.String(), subtreeHash.String(), err)
				}
			}

			// after the parent links: the positions file does not say which node a parent belongs to
			if atLanes {
				if subtreePositions[idx], err = stp.readSubtreeLanePositions(gCtx, block, subtree, subtreeHash, subtreeMetaTxInpoints[idx]); err != nil {
					return err
				}
			}

			// process conflicting hashes
			if len(subtree.ConflictingNodes) > 0 {
				conflictingHashesMu.Lock()
				conflictingHashes = append(conflictingHashes, subtree.ConflictingNodes...)
				conflictingHashesMu.Unlock()
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, nil, nil, nil, errors.NewProcessingError("[moveBackBlock:GetSubtrees][%s] error getting subtrees", block.String(), err)
	}

	return subtreesNodes, subtreeMetaTxInpoints, subtreePositions, conflictingHashes, nil
}

// readSubtreeLanePositions returns the lane positions of each node of subtree, its own and its
// parents', read from the lane positions file stored under subtreeHash. txInpoints are the parent
// links of its nodes, whose counts say how the file's parent positions divide between them. A file
// that is not there, cannot be read or does not match the subtree is an error.
func (stp *SubtreeProcessor) readSubtreeLanePositions(ctx context.Context, block *model.Block, subtree *subtreepkg.Subtree, subtreeHash *chainhash.Hash,
	txInpoints []subtreepkg.TxInpoints) ([]lane.TxPositions, error) {
	reader, err := stp.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtreeLanePositions)
	if err != nil {
		stp.reorgFileFailed(ctx, block, subtreeHash, lane.ReorgFilePositions, reorgFileOpenFailure(err), err)

		return nil, errors.NewServiceError("[moveBackBlock:GetSubtrees][%s] error getting subtree lane positions %s", block.String(), subtreeHash.String(), err)
	}

	defer func() {
		_ = reader.Close()
	}()

	data, err := io.ReadAll(reader)
	if err != nil {
		stp.reorgFileFailed(ctx, block, subtreeHash, lane.ReorgFilePositions, lane.ReorgFileReadFailed, err)

		return nil, errors.NewServiceError("[moveBackBlock:GetSubtrees][%s] error reading subtree lane positions %s", block.String(), subtreeHash.String(), err)
	}

	own, err := lane.SubtreeOwnPositionsFor(data, subtree)
	if err != nil {
		stp.reorgFileFailed(ctx, block, subtreeHash, lane.ReorgFilePositions, lane.ReorgFileDamaged, err)

		return nil, errors.NewProcessingError("[moveBackBlock:GetSubtrees][%s] invalid subtree lane positions %s", block.String(), subtreeHash.String(), err)
	}

	parents, err := lane.ReadSubtreeParentPositions(bytes.NewReader(data), subtree, func(node int) int {
		if node >= len(txInpoints) {
			return 0
		}

		return len(txInpoints[node].ParentTxHashes)
	})
	if err != nil {
		stp.reorgFileFailed(ctx, block, subtreeHash, lane.ReorgFilePositions, lane.ReorgFileDamaged, err)

		return nil, errors.NewProcessingError("[moveBackBlock:GetSubtrees][%s] invalid subtree lane positions %s", block.String(), subtreeHash.String(), err)
	}

	positions := make([]lane.TxPositions, len(own))
	for i := range positions {
		positions[i] = lane.TxPositions{Own: own[i], Parents: parents.Of(i)}
	}

	return positions, nil
}

// reorgFileFailed counts and logs, at utxostore_laneMigration lanes, a lane positions or meta file a
// move-back could not use. Nothing is counted once ctx is cancelled: another subtree's read failed
// first, or the reorg was given up.
func (stp *SubtreeProcessor) reorgFileFailed(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, file, reason string, err error) {
	if !stp.settings.UtxoStore.LaneMigration.StoresReorgFiles() || ctx.Err() != nil {
		return
	}

	lane.CountReorgFileFailure(file, reason)
	stp.logger.Errorf("[moveBackBlock:GetSubtrees][%s] the %s file of subtree %s is %s: %v", block.String(), file, subtreeHash.String(), reason, err)
}

// reorgFileOpenFailure is the reason a subtree store file could not be opened. A corrupt blob, such
// as a file with a bad or cut header, is damaged. Any other storage error is the store failing while
// it looked, whatever it wraps, so it is not a missing file.
func reorgFileOpenFailure(err error) string {
	if errors.Is(err, errors.ErrBlobCorrupt) {
		return lane.ReorgFileDamaged
	}

	if errors.Is(err, errors.ErrNotFound) && !errors.Is(err, errors.ErrStorageError) {
		return lane.ReorgFileMissing
	}

	return lane.ReorgFileReadFailed
}

// readErrorRecorder keeps the error, end of file aside, that a read of reader returned: it tells a
// file that could not be read from one that was read and failed its checks.
type readErrorRecorder struct {
	reader io.Reader
	err    error
}

func (r *readErrorRecorder) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}

	return n, err
}

// processBlockSubtrees creates a reverse lookup map of block subtrees and filters out chained subtrees
func (stp *SubtreeProcessor) processBlockSubtrees(block *model.Block) (map[chainhash.Hash]int, []*subtreepkg.Subtree) {
	// create a reverse lookup map of all the subtrees in the block
	blockSubtreesMap := make(map[chainhash.Hash]int, len(block.Subtrees))
	for idx, subtree := range block.Subtrees {
		blockSubtreesMap[*subtree] = idx
	}

	// get all the subtrees that were not in the block
	// this should clear out all subtrees from our own blocks, giving an empty blockSubtreesMap as a result
	// and preventing processing of the map
	chainedSubtrees := make([]*subtreepkg.Subtree, 0, ExpectedNumberOfSubtrees)
	for _, subtree := range stp.chainedSubtrees {
		id := *subtree.RootHash()
		if _, ok := blockSubtreesMap[id]; !ok {
			// only add the subtrees that were not in the block
			chainedSubtrees = append(chainedSubtrees, subtree)
		} else {
			// remove the subtree from the block subtrees map, we had it in our list
			delete(blockSubtreesMap, id)
		}
	}

	return blockSubtreesMap, chainedSubtrees
}

// createTransactionMapIfNeeded creates a transaction map from block subtrees if needed
func (stp *SubtreeProcessor) createTransactionMapIfNeeded(ctx context.Context, block *model.Block, blockSubtreesMap map[chainhash.Hash]int) (*SortedHashSet, []chainhash.Hash, error) {
	_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "createTransactionMapIfNeeded",
		tracing.WithParentStat(stp.stats),
		tracing.WithLogMessage(stp.logger, "[moveForwardBlock][%s] processing subtrees into transaction map", block.String()),
	)

	defer deferFn()

	var (
		err              error
		transactionMap   *SortedHashSet
		conflictingNodes []chainhash.Hash
	)

	// a map prepared while the block was validated, which also drops one prepared for another block
	if prepared, preparedConflicting, ok := stp.takePreparedTxMap(ctx, block, len(blockSubtreesMap)); ok {
		stp.logger.Infof("[moveForwardBlock][%s] using the transaction map prepared while the block was validated", block.String())

		return prepared, preparedConflicting, nil
	}

	if len(blockSubtreesMap) > 0 {
		if transactionMap, conflictingNodes, err = stp.CreateTransactionMap(ctx, blockSubtreesMap, len(block.Subtrees), block.TransactionCount); err != nil {
			return nil, nil, errors.NewProcessingError("[moveForwardBlock][%s] error creating transaction map", block.String(), err)
		}
	}

	return transactionMap, conflictingNodes, nil
}

// refusalHandler builds the refusal callback for utxostore.ProcessConflicting
// for the block currently being applied. The guard itself is passed separately
// as a required argument.
//
// The block is already stored by the time block assembly moves forward, so the
// guard anchors on the block's own hash rather than its parent: the ancestry
// query includes the target block itself, which also catches a losing
// transaction mined in the applying block.
//
// A refused demotion means the block is an ancestor double spend. It is logged
// at error level, counted on teranode_utxo_conflicting_demotion_refused_total,
// and the block is queued for out-of-band invalidation.
func (stp *SubtreeProcessor) refusalHandler(block *model.Block) utxostore.ProcessConflictingOption {
	blockHash := *block.Hash()

	return utxostore.WithRefusalHandler(
		func(loser chainhash.Hash) {
			stp.logger.Errorf("[processConflictingTransactions][%s] REFUSED to demote transaction %s: it is mined on this block's own ancestry. "+
				"The block contains a double spend of a confirmed transaction and should not have been accepted; queuing it for invalidation",
				blockHash.String(), loser.String())

			stp.QueueInvalidation(blockHash)
		},
	)
}

// confirmedLoserHandler logs a losing transaction that ProcessConflicting did not demote because it
// is mined on the current chain. The rest of the block's conflict resolution went ahead. It is
// counted on teranode_utxo_conflicting_current_chain_demotion_refused_total. The block is not
// queued for invalidation: a loser confirmed after the block says nothing against the block.
func (stp *SubtreeProcessor) confirmedLoserHandler(block *model.Block) utxostore.ProcessConflictingOption {
	blockHash := *block.Hash()

	return utxostore.WithConfirmedLoserHandler(
		func(loser chainhash.Hash) {
			stp.logger.Errorf("[processConflictingTransactions][%s] REFUSED to demote transaction %s: it is mined on the current chain, so it cannot lose to this block. The rest of the conflict resolution was applied",
				blockHash.String(), loser.String())
		},
	)
}

// QueueInvalidation records a block that must be invalidated because its
// conflict resolution would have reversed a spend confirmed in its own
// ancestry. Idempotent.
//
// Also used to put a hash BACK on the queue when the invalidation RPC fails:
// the refusal has already made conflict resolution a no-op, so until the block
// is actually invalidated this node is building on a chain it knows to be
// invalid, and dropping the request would leave that state with nothing but a
// log line to find it by.
func (stp *SubtreeProcessor) QueueInvalidation(blockHash chainhash.Hash) {
	stp.pendingInvalidationsMu.Lock()
	defer stp.pendingInvalidationsMu.Unlock()

	for _, existing := range stp.pendingInvalidations {
		if existing.Equal(blockHash) {
			return
		}
	}

	stp.pendingInvalidations = append(stp.pendingInvalidations, blockHash)
}

// DrainPendingInvalidations returns and clears the blocks whose conflict
// resolution was refused because it would have reversed a confirmed spend.
// BlockAssembler calls this after block movement has finished and invalidates
// each one best-effort.
func (stp *SubtreeProcessor) DrainPendingInvalidations() []chainhash.Hash {
	stp.pendingInvalidationsMu.Lock()
	defer stp.pendingInvalidationsMu.Unlock()

	if len(stp.pendingInvalidations) == 0 {
		return nil
	}

	drained := stp.pendingInvalidations
	stp.pendingInvalidations = nil

	return drained
}

// processConflictingTransactions handles conflicting transactions and returns
// losing transaction hashes plus the transient conflicting-hash set populated
// from the BFS cascade. Callers feed the set into the immediately-following
// dequeueDuringBlockMovement so any queue-resident children of cascaded
// parents are rejected before the default-case dequeue picks them up. The
// set is scoped to this single block-movement event and not persisted on the
// processor.
func (stp *SubtreeProcessor) processConflictingTransactions(ctx context.Context, block *model.Block,
	conflictingNodes []chainhash.Hash, processedConflictingHashesMap map[chainhash.Hash]struct{}) (txmap.TxMap, map[chainhash.Hash]struct{}, error) {
	var (
		losingTxHashesMap txmap.TxMap
		conflictingSet    map[chainhash.Hash]struct{}
	)

	// process conflicting txs
	if len(conflictingNodes) > 0 {
		// Skip hashes already handled by a moveBack pass that ran
		// ReverseProcessConflicting earlier in this reorg. Their UTXO swap
		// is already in the desired direction; re-running ProcessConflicting
		// on them would double-spend the parent UTXOs and fail.
		filteredConflictingNodes := conflictingNodes[:0:0]
		for _, h := range conflictingNodes {
			if _, alreadyProcessed := processedConflictingHashesMap[h]; !alreadyProcessed {
				filteredConflictingNodes = append(filteredConflictingNodes, h)
			}
		}

		if len(filteredConflictingNodes) == 0 {
			// All conflicting nodes were already handled by moveBack's
			// ReverseProcessConflicting. Returning empty conflictingSet +
			// losingTxHashesMap here would leave reverse-cascaded losers in
			// the in-memory chainedSubtrees — the rebuild in
			// processRemainderTxHashes filters chainedSubtrees by
			// losingTxHashesMap, and dequeueDuringBlockMovement filters
			// queue items by conflictingHashes. Surface the reverse-
			// cascade set in both so the next mining candidate excludes
			// these losers.
			cascade := stp.cloneReverseCascadedSet()

			conflictingSet = cascade

			if len(cascade) > 0 {
				losingTxHashesMap = txmap.NewSplitSwissMap(len(cascade))
				for h := range cascade {
					_ = losingTxHashesMap.Put(h, 1)
				}
			}

			stp.logger.Debugf("[moveForwardBlock][%s] skipping ProcessConflicting — all %d conflicting nodes already handled by earlier moveBack reverse; surfacing %d reverse-cascade conflicting hashes for in-memory eviction", block.String(), len(conflictingNodes), len(cascade))
			return losingTxHashesMap, conflictingSet, nil
		}

		conflictingNodes = filteredConflictingNodes

		ctx, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "processConflictingTransactions",
			tracing.WithParentStat(stp.stats),
			tracing.WithLogMessage(stp.logger, "[moveForwardBlock][%s] processing %d conflicting transactions", block.String(), len(conflictingNodes)),
		)

		defer deferFn()

		// before we process the conflicting transactions, we need to make sure this block has been marked as mined
		// that would mean any previous block is also marked as mined and the data should be in a correct state
		// we can then process the conflicting transactions
		_, err := stp.waitForBlockBeingMined(ctx, block.Header.Hash())
		if err != nil {
			return nil, nil, errors.NewProcessingError("[moveForwardBlock][%s] error waiting for block to be mined", block.String(), err)
		}

		if block.Height == 0 {
			// get the block height from the blockchain client
			_, blockHeaderMeta, err := stp.blockchainClient.GetBlockHeader(ctx, block.Header.Hash())
			if err != nil {
				return nil, nil, errors.NewProcessingError("[moveForwardBlock][%s] error getting block header for genesis block", block.String(), err)
			}

			block.Height = blockHeaderMeta.Height
		}

		var allMarkedConflicting []chainhash.Hash
		losingTxHashesMap, allMarkedConflicting, err = utxostore.ProcessConflicting(ctx, stp.utxoStore, block.Height, *block.Hash(), conflictingNodes, processedConflictingHashesMap,
			AncestryGuard(stp.blockchainClient, stp.settings), stp.refusalHandler(block), utxostore.WithDeferredConflictCompletion(), utxostore.WithRecoveryChainGuard(stp.currentChainGuard()), stp.confirmedLoserHandler(block),
			utxostore.WithConflictEvictor(stp.txMetaEvictor.Evict))

		// the store now says these are conflicting; subtree validation's txmeta cache must
		// forget them. On error this is what the failed run may have flipped.
		stp.txMetaEvictor.Evict(allMarkedConflicting)

		if err != nil {
			return nil, nil, errors.NewProcessingError("[moveForwardBlock][%s] error processing conflicting transactions", block.String(), err)
		}

		if len(allMarkedConflicting) > 0 {
			conflictingSet = make(map[chainhash.Hash]struct{}, len(allMarkedConflicting))
			for _, h := range allMarkedConflicting {
				conflictingSet[h] = struct{}{}
			}
		}

		if losingTxHashesMap.Length() > 0 {
			// mark all the losing txs in the subtrees in the blocks they were mined into as conflicting
			if err = stp.markConflictingTxsInSubtrees(ctx, losingTxHashesMap); err != nil {
				return nil, nil, errors.NewProcessingError("[moveForwardBlock][%s] error marking conflicting transactions", block.String(), err)
			}
		}
	}

	return losingTxHashesMap, conflictingSet, nil
}

// resetSubtreeState resets the current subtree state and returns the old state.
//
// For the in-memory currentTxMap path, we swap the active map with a
// pre-allocated shadow rather than allocating a fresh one. The newly-active
// (freshly-current) map is empty because moveForwardBlock's commit path
// Clear()ed it after the previous block was processed (or it was empty since
// constructor time). The just-deactivated map (now in currentTxMapShadow)
// still holds the previous block's contents, which is exactly what callers
// who captured a pointer before reset need to read from. The shadow is
// Clear()ed at moveForwardBlock commit, after readers are guaranteed to have
// finished — see swapCurrentTxMapBack for the rollback inverse.
// newDiskTxMap builds one half of the disk-backed currentTxMap over the
// configured txMapDirs. Each call creates its own generation of log files per disk,
// named "<prefix>-disk<N>-<UnixNano>-<pid>", so halves never share storage.
func (stp *SubtreeProcessor) newDiskTxMap(prefix string) (*DiskTxMap, error) {
	return NewDiskTxMap(DiskTxMapOptions{
		BasePaths: stp.txMapDirs,
		Prefix:    prefix,
	})
}

// finishReorgDiskTxMaps releases the disk maps a reorg allocated. By the time it
// runs the reorg has either committed or rolled back, so the surviving map is
// whichever currentTxMap now points at and every other one can go.
func (stp *SubtreeProcessor) finishReorgDiskTxMaps() {
	if stp.diskTxMap == nil {
		return
	}

	// Both the last iteration's map and the anchor are candidates, and exactly
	// one of them is what currentTxMap now points at: the anchor if a catch-up
	// rolled back or a fork reorg's step put its input back, the last map
	// otherwise. Retire both and let the
	// survivor filter in closeRetiredDiskTxMaps keep the right one — otherwise
	// the loser is in neither list and is closed by nobody, leaving its log
	// files and directories on disk.
	stp.diskTxMapRetired = append(stp.diskTxMapRetired, stp.diskTxMap)

	if stp.diskTxMapAnchor != nil {
		stp.diskTxMapRetired = append(stp.diskTxMapRetired, stp.diskTxMapAnchor)
		stp.diskTxMapAnchor = nil
	}

	if surviving, ok := stp.currentTxMap.(*DiskTxMap); ok {
		stp.diskTxMap = surviving
	}

	stp.closeRetiredDiskTxMaps()
}

// diskTxMapStats combines the gauges for the whole double buffer: index memory
// and bytes written are summed over both halves, since a half that still holds
// the previous block (until the commit point clears it) holds its RAM too.
// Entries come from the active half only: the shadow is empty by invariant,
// and double-counting it would make the entry gauge meaningless.
func (stp *SubtreeProcessor) diskTxMapStats() DiskMapStats {
	stats := stp.diskTxMap.Stats()

	if stp.diskTxMapShadow != nil {
		shadow := stp.diskTxMapShadow.Stats()
		stats.IndexMemBytes += shadow.IndexMemBytes
		stats.DiskBytesWritten += shadow.DiskBytesWritten
	}

	return stats
}

// closeRetiredDiskTxMaps closes and forgets every disk map displaced by the
// fresh-allocation path, releasing their log directories. Safe to call when
// none are outstanding.
//
// A retired map is being discarded either way, so any error it recorded (or
// hits during Close) cannot be undone by failing this call -
// there is nothing left to roll back to. Log and count it instead of
// recordErr-ing it onto the surviving map, which would let it resurface later
// misattributed to whatever operation next checks the map's pending error.
func (stp *SubtreeProcessor) closeRetiredDiskTxMaps() {
	for _, retired := range stp.diskTxMapRetired {
		if retired == nil || retired == stp.diskTxMap || retired == stp.diskTxMapShadow {
			continue
		}

		closeErr := retired.Close()
		takeErr := retired.TakeErr()

		// errors.Join here (not a []error slice) so build the argument list
		// ourselves, skipping nils: teranode/errors.Join calls Error() on
		// every argument after the first once the first is a non-nil *Error,
		// without a nil check, and panics if one of them is a nil error.
		var errs []error
		if takeErr != nil {
			errs = append(errs, takeErr)
		}

		if closeErr != nil {
			errs = append(errs, closeErr)
		}

		if mapErr := errors.Join(errs...); mapErr != nil {
			stp.logDiskTxMapErr("closeRetiredDiskTxMaps", mapErr)
		}
	}

	stp.diskTxMapRetired = nil
}

func (stp *SubtreeProcessor) resetSubtreeState(createProperlySizedSubtrees bool) (err error) {
	// Track whether the pool swap has already been performed in this call. If a
	// later step fails (notably stp.newSubtree below) we must roll the swap back
	// here, atomically, because moveForwardBlock's own rollback defer is not yet
	// registered when this function returns — and would not fire on an error
	// path that exits before that registration.
	var swappedHere bool

	defer func() {
		if err != nil && swappedHere {
			stp.swapCurrentTxMapBack()
		}
	}()

	if stp.diskTxMap != nil {
		reportDiskMapStats(stp.diskTxMapStats())

		if stp.disableCurrentTxMapPool {
			// Multi-block reorg: the same reasoning as the in-memory branch
			// below. A failed step puts back the map it read from, and a failed
			// catch-up the map from before the catch-up, which a two-buffer swap
			// cannot keep unchanged across more than one iteration. Allocate a
			// fresh map and keep the displaced one until it is known unused.
			freshMap, freshErr := stp.newDiskTxMap("ba-txmap-reorg")
			if freshErr != nil {
				return errors.NewProcessingError("[resetSubtreeState] error creating disk tx map for reorg", freshErr)
			}

			if stp.diskTxMapAnchor == nil {
				// The displaced map is the one this step reads its remainder
				// from, and it may hold the move-back's unflushed writes, so it
				// stays in the flush and error checks as the anchor. A fork
				// reorg releases it at this step's commit (clearCurrentTxMapShadow);
				// a catch-up keeps it to the end, and finishReorgDiskTxMaps
				// decides its fate once the outcome is known.
				stp.diskTxMapAnchor = stp.diskTxMap
			} else {
				stp.diskTxMapRetired = append(stp.diskTxMapRetired, stp.diskTxMap)
			}

			stp.diskTxMap = freshMap
			stp.currentTxMap = freshMap
		} else {
			// The incoming half is emptied at the previous block's commit point,
			// but DiskTxMap.Clear is best-effort: when it cannot open a fresh
			// generation of log files it leaves the map populated rather than
			// half-rotated. Verify instead of assuming — a populated half
			// installed as "fresh" answers Get with the previous block's
			// inpoints, which is silent corruption rather than a visible error.
			if stp.diskTxMapShadow.Length() != 0 {
				stp.diskTxMapShadow.Clear()
				stp.reportDiskTxMapCloseWarn(stp.diskTxMapShadow, "resetSubtreeState_clear")

				if remaining := stp.diskTxMapShadow.Length(); remaining != 0 {
					return errors.NewProcessingError("[resetSubtreeState] incoming disk tx map half still holds %d entries after clear, refusing to install it as the current map", remaining)
				}
			}

			// Swap the halves. The retired half keeps the entries the caller
			// captured before this call and stays readable until the commit
			// point empties it.
			stp.diskTxMap, stp.diskTxMapShadow = stp.diskTxMapShadow, stp.diskTxMap
			stp.currentTxMap = stp.diskTxMap
			swappedHere = true
		}

		clearDiskMapStats()
	} else if stp.disableCurrentTxMapPool {
		// Multi-block reorg in progress: fall back to fresh allocation so a
		// map a step or a catch-up captured keeps its data for a rollback.
		stp.currentTxMap = NewSplitTxInpointsMap(stp.splitMapBuckets)
	} else {
		stp.currentTxMap, stp.currentTxMapShadow = stp.currentTxMapShadow, stp.currentTxMap.(*SplitTxInpointsMap)
		swappedHere = true
	}

	subtreeSize := int(stp.currentItemsPerFile.Load())
	if !createProperlySizedSubtrees {
		// if we are moving forward blocks, we do not care about the subtree size
		// as we will create new subtrees anyway when moving forward so for simplicity and speed,
		// we create as few subtrees as possible when moving back, to avoid fragmentation and lots of small writes to disk
		subtreeSize = 1024 * 1024
	}

	newSubtree, err := stp.newSubtree(subtreeSize)
	if err != nil {
		return err
	}

	// Retired rather than closed: the caller still reads them, and puts them back
	// if the block fails. They are closed at the block's commit.
	stp.retireSubtrees(stp.currentSubtree.Load())
	stp.currentSubtree.Store(newSubtree)

	stp.retireChainedSubtrees()

	// Add first coinbase placeholder transaction
	_ = stp.currentSubtree.Load().AddCoinbaseNode()

	return nil
}

// processRemainderTransactionsAndDequeue processes remaining transactions from the block
func (stp *SubtreeProcessor) processRemainderTransactionsAndDequeue(ctx context.Context, params *RemainderTransactionParams) error {
	if params.TransactionMap != nil && params.TransactionMap.Length() > 0 {
		txCount := stp.TxCount()
		mapLen := uint64(params.TransactionMap.Length())
		var remainderCount uint64
		if txCount > mapLen {
			remainderCount = txCount - mapLen
		}

		_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "processRemainderTransactionsAndDequeue",
			tracing.WithParentStat(stp.stats),
			tracing.WithLogMessage(stp.logger, "[moveForwardBlock][%s] processing %d remainder tx hashes into subtrees", params.Block.String(), remainderCount),
		)

		defer deferFn()

		// Process external block transactions
		remainderSubtrees := make([]*subtreepkg.Subtree, 0, len(params.ChainedSubtrees)+1)
		remainderSubtrees = append(remainderSubtrees, params.ChainedSubtrees...)
		remainderSubtrees = append(remainderSubtrees, params.CurrentSubtree)

		remainderTxHashesStartTime := time.Now()

		stp.logger.Debugf("[moveForwardBlock][%s] processRemainderTxHashes with %d subtrees", params.Block.String(), len(params.ChainedSubtrees))

		if err := stp.processRemainderTxHashes(ctx, remainderSubtrees, params.TransactionMap, params.LosingTxHashesMap, params.ConflictingHashes, params.CurrentTxMap, params.SkipNotification); err != nil {
			return errors.NewProcessingError("[moveForwardBlock][%s] error getting remainder tx hashes", params.Block.String(), err)
		}

		stp.logger.Debugf("[moveForwardBlock][%s] processRemainderTxHashes with %d subtrees DONE in %s", params.Block.String(), len(params.ChainedSubtrees), time.Since(remainderTxHashesStartTime).String())

		// A second, cheaper pre-commit check before dequeueDuringBlockMovement
		// drains the queue: this narrows, but does not eliminate, the #852
		// exposure window. Two things ahead of this point are already
		// irreversible regardless: the UTXO conflict-resolution swap earlier
		// in moveForwardBlock, and (on the dispatcher path, skipNotification
		// false) any subtree announcements processRemainderTxHashes' own
		// subtree-building already sent via newSubtreeChan while completing a
		// subtree. Neither of those is undone by the rollback below. What this
		// check DOES still protect is the queue: a disk tx map error caught
		// here rolls back cleanly (the double-buffer swap defer applies, and
		// the queue is untouched), whereas the original check (moveForwardBlock,
		// after dequeue) catching the very same processRemainderTxHashes write
		// failure would do so only after dequeueDuringBlockMovement has
		// already drained matching batches out of the queue - rollback then
		// restores the in-memory subtree state but not the queue, permanently
		// losing them (see move_forward_drain_loss_test.go).
		stp.flushDiskTxMapWriters()

		if mapErr := stp.diskTxMapErr(); mapErr != nil {
			return errors.NewStorageError("[moveForwardBlock][%s] disk tx map storage error before dequeue", params.Block.String(), mapErr)
		}

		// Process queue
		dequeueStartTime := time.Now()

		stp.logger.Debugf("[moveForwardBlock][%s] processing queue while moveForwardBlock: %d", params.Block.String(), stp.queue.length())

		if !params.SkipDequeue {
			stp.phases.count("drain_queue", int(stp.QueueLength()))

			if err := stp.dequeueDuringReorg(ctx, params.TransactionMap, params.LosingTxHashesMap, params.ConflictingHashes, params.SkipNotification); err != nil {
				return errors.NewProcessingError("[moveForwardBlock][%s] error moving up block deQueue", params.Block.String(), err)
			}
		}

		stp.phases.done("forward_drain")

		stp.logger.Debugf("[moveForwardBlock][%s] processing queue while moveForwardBlock DONE in %s", params.Block.String(), time.Since(dequeueStartTime).String())
	} else {
		// Process our own block
		if err := stp.processOwnBlockNodes(ctx, params.Block, params.ChainedSubtrees, params.CurrentSubtree, params.CurrentTxMap, params.SkipNotification); err != nil {
			return err
		}

		stp.phases.skipRemainderCounts()

		// Unlike the foreign-block branch above, this path never dequeues:
		// processOwnBlockNodes only reads the old half and SetIfNotExists's
		// into the new one, so rollback here is fully safe and there is no
		// #852 queue-drain exposure to narrow around. This check is therefore
		// still pre-commit, not post-dequeue - flush this block's own writes
		// (which may still be below logBufferSize) and fail so the
		// caller's rollback restores the pre-reset state and can retry, the
		// same as the foreign-block pre-dequeue check above.
		stp.flushDiskTxMapWriters()

		if mapErr := stp.diskTxMapErr(); mapErr != nil {
			return errors.NewStorageError("[moveForwardBlock][%s] disk tx map storage error before commit (own block)", params.Block.String(), mapErr)
		}

		stp.phases.done("forward_own_block")
	}

	return nil
}

// processOwnBlockNodes processes nodes when this was most likely our own block
func (stp *SubtreeProcessor) processOwnBlockNodes(_ context.Context, block *model.Block, chainedSubtrees []*subtreepkg.Subtree, currentSubtree *subtreepkg.Subtree, currentTxMap TxInpointsMap, skipNotification bool) error {
	removeMapLength := stp.removeMap.Length()
	coinbaseID := block.CoinbaseTx.TxIDChainHash()

	// Process nodes from chained subtrees
	for _, subtree := range chainedSubtrees {
		if err := stp.processOwnBlockSubtreeNodes(block, subtree.Nodes, currentTxMap, removeMapLength, nil, skipNotification); err != nil {
			return err
		}
	}

	// Process nodes from current subtree
	if err := stp.processOwnBlockSubtreeNodes(block, currentSubtree.Nodes, currentTxMap, removeMapLength, coinbaseID, skipNotification); err != nil {
		return err
	}

	return nil
}

// processOwnBlockSubtreeNodes processes nodes from a subtree for our own block.
// For large node sets (>= ParallelSetIfNotExistsThreshold), uses parallel processing
// for Get and SetIfNotExists operations to improve performance.
func (stp *SubtreeProcessor) processOwnBlockSubtreeNodes(block *model.Block, nodes []subtreepkg.Node, currentTxMap TxInpointsMap, removeMapLength int, coinbaseID *chainhash.Hash, skipNotification bool) error {
	parallelThreshold := stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold

	if len(nodes) >= parallelThreshold {
		// Parallel path for large node sets
		wasInserted := make([]bool, len(nodes))

		// at shadow the copy hands back each tx's lane position, recorded as it joins the open
		// subtree
		var positions []uint64
		if stp.keepsLaneBitmaps() {
			positions = make([]uint64, len(nodes))
		}

		if err := stp.parallelGetAndSetIfNotExistsAt(nodes, currentTxMap, removeMapLength,
			stp.settings.BlockAssembly.ProcessRemainderTxHashesConcurrency, wasInserted, positions); err != nil {
			return errors.NewProcessingError("[processOwnBlockSubtreeNodes][%s] parallel error", block.String(), err)
		}

		capView := stp.laneCap.Load()

		// Sequential subtree insertion using wasInserted slice
		for idx, node := range nodes {
			if !wasInserted[idx] {
				// Skip nodes that weren't successfully inserted:
				// - Coinbase placeholder
				// - In removeMap
				// - Duplicate (SetIfNotExists returned wasSet=false)
				continue
			}

			if coinbaseID != nil && coinbaseID.Equal(node.Hash) {
				continue
			}

			var position uint64
			if positions != nil {
				position = positions[idx]
			}

			if err := stp.addNodePreValidated(node, position, skipNotification); err != nil {
				return errors.NewProcessingError("[processOwnBlockSubtreeNodes][%s] error adding node %s to subtree", block.String(), node.Hash.String(), err)
			}

			if capView != nil {
				stp.noteCapWalk(capView, node.Hash, stp.walkPosition(positions, idx, currentTxMap, node.Hash))
			}
		}
	} else {
		capView := stp.laneCap.Load()

		// Sequential path for small node sets (avoid goroutine overhead)
		for _, node := range nodes {
			if node.Hash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
				continue
			}

			// Skip coinbase if provided
			if coinbaseID != nil && coinbaseID.Equal(node.Hash) {
				continue
			}

			if removeMapLength > 0 && stp.removeMap.Exists(node.Hash) {
				if err := stp.removeMap.Delete(node.Hash); err != nil {
					stp.logger.Errorf("[moveForwardBlock][%s] error removing tx from remove map: %s", block.String(), err.Error())
				}
			} else {
				nodeParents, found := currentTxMap.Get(node.Hash)
				if !found {
					return errors.NewProcessingError("[moveForwardBlock][%s] error getting node txInpoints from currentTxMap for %s", block.String(), node.Hash.String())
				}

				// the tx's lane positions go into the new map with it, at utxostore_laneMigration shadow and lanes
				positions := stp.lanePositionsIn(currentTxMap, node.Hash)
				if err := stp.addNodeAt(node, nodeParents, positions, skipNotification); err != nil {
					return errors.NewProcessingError("[moveForwardBlock][%s] error adding node %s to subtree", block.String(), node.Hash.String(), err)
				}

				stp.noteCapWalk(capView, node.Hash, positions.Own)
			}
		}
	}

	return nil
}

// finalizeBlockProcessing performs final steps after processing block transactions
func (stp *SubtreeProcessor) finalizeBlockProcessing(ctx context.Context, block *model.Block) {
	// set the correct count of the current subtrees
	stp.setTxCountFromSubtrees()

	// set the current block header
	stp.currentBlockHeader.Store(block.Header)

	// When starting a new block, calculate the average interval per subtree
	// from the previous block and adjust the subtree size
	if stp.blockStartTime != (time.Time{}) {
		blockDuration := time.Since(stp.blockStartTime)

		if stp.subtreesInBlock > 0 && !stp.blockMaxSizeResizedInBlock {
			avgIntervalPerSubtree := blockDuration / time.Duration(stp.subtreesInBlock)
			stp.blockIntervals = append(stp.blockIntervals, avgIntervalPerSubtree)

			if len(stp.blockIntervals) > stp.maxBlockSamples {
				stp.blockIntervals = stp.blockIntervals[1:]
			}
		}
	}

	stp.adjustSubtreeSize()

	stp.blockMaxSizeResizedInBlock = false

	// Mark the block as processed
	if err := stp.blockchainClient.SetBlockProcessedAt(ctx, block.Header.Hash()); err != nil {
		// Don't return error here, as this is not critical for the operation
		stp.logger.Warnf("[moveForwardBlock][%s] error setting block processed_at timestamp: %v", block.String(), err)
	}

	// Update pre-computed mining data after block finalization
	stp.updatePrecomputedMiningData()

	// the block is committed and the snapshot above no longer references the subtrees that
	// resizes, rechains, removals and the block's reset replaced, so they can be unmapped.
	// In a catch-up, closeRetiredSubtrees keeps the subtrees from before it, which its
	// rollback puts back.
	stp.closeRetiredSubtrees()
}

// moveForwardBlock cleans out all transactions that are in the current subtrees and also in the block
// given. It is akin to moving up the blockchain to the next block.
func (stp *SubtreeProcessor) moveForwardBlock(ctx context.Context, block *model.Block, skipNotification bool,
	processedConflictingHashesMap map[chainhash.Hash]struct{}, skipDequeue bool, createProperlySizedSubtrees bool) (transactionMap *SortedHashSet, losingTxHashesMap txmap.TxMap, err error) {
	transactionMap, losingTxHashesMap, _, err = stp.moveForwardBlockDeferringDrain(ctx, block, skipNotification,
		processedConflictingHashesMap, skipDequeue, createProperlySizedSubtrees, false)

	return transactionMap, losingTxHashesMap, err
}

// moveForwardBlockDeferringDrain is moveForwardBlock that, when deferDrain is
// set, skips the queue drain and the retired tx map clear and returns them as
// a deferredBlockDrain for the caller to run with runDeferredBlockDrain. The
// drain then runs after the commit point, so a failure applying the block can
// no longer leave drained batches behind (#852).
func (stp *SubtreeProcessor) moveForwardBlockDeferringDrain(ctx context.Context, block *model.Block, skipNotification bool,
	processedConflictingHashesMap map[chainhash.Hash]struct{}, skipDequeue bool, createProperlySizedSubtrees bool,
	deferDrain bool) (transactionMap *SortedHashSet, losingTxHashesMap txmap.TxMap, drain *deferredBlockDrain, err error) {
	// A failed call must never leave its own disk tx map errors pending for
	// whatever succeeds next to have them misattributed.
	// Registered before the nil-block guard so even that early return drains.
	defer stp.joinDiskTxMapErrOnFailure(&err)

	if block == nil {
		return nil, nil, nil, errors.NewProcessingError("[moveForwardBlock] you must pass in a block to moveForwardBlock")
	}

	_, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "moveForwardBlock",
		tracing.WithAlwaysSample(),
		tracing.WithParentStat(stp.stats),
		tracing.WithCounter(prometheusSubtreeProcessorMoveForwardBlock),
		tracing.WithHistogram(prometheusSubtreeProcessorMoveForwardBlockDuration),
		tracing.WithLogMessage(stp.logger, "[moveForwardBlock][%s] with block", block.String()),
	)

	defer func() {
		deferFn()
	}()

	currentBlockHeader := stp.currentBlockHeader.Load()
	if !block.Header.HashPrevBlock.IsEqual(currentBlockHeader.Hash()) {
		return nil, nil, nil, errors.NewProcessingError("the block passed in does not match the current block header: [%s] - [%s]", block.Header.StringDump(), currentBlockHeader.StringDump())
	}

	// The walk below tests the pool against the newest running cap read (running_cap.go).
	stp.startCapWalk()

	if len(block.Subtrees) == 0 {
		// empty block, nothing to do
		stp.logger.Infof("[moveForwardBlock][%s] block has no subtrees, skipping processing", block.String())

		// create the coinbase after processing all other transaction operations
		if err = stp.applyCoinbaseUtxos(ctx, block, true, skipNotification); err != nil {
			return nil, nil, nil, errors.NewProcessingError("[moveForwardBlock][%s] error processing coinbase utxos", block.String(), err)
		}

		// mines no drop, but the cap's judge walks the recorded moves through this one
		stp.keepForCatchUpRollback(stp.forgetMinedCapDrops(nil, block.Height, block.Header.Hash(), block.Header.HashPrevBlock))

		// keeps nothing, but drops the expired kept sets, which a catch-up's dequeue loop cannot
		stp.keepMinedSet(block, nil)
		stp.phases.skipRemainderCounts()

		// walks nothing, but the next block's walk tests against this block's cap
		stp.noteCapRead(block)

		stp.phases.done("forward_empty_block")

		return nil, nil, nil, nil
	}

	stp.logger.Debugf("[moveForwardBlock][%s] resetting subtrees: %v", block.String(), block.Subtrees)

	// Process block subtrees and separate chained subtrees
	blockSubtreesMap, chainedSubtrees := stp.processBlockSubtrees(block)

	var conflictingNodes []chainhash.Hash

	// Create transaction map from remaining block subtrees
	transactionMap, conflictingNodes, err = stp.createTransactionMapIfNeeded(ctx, block, blockSubtreesMap)
	if err != nil {
		return nil, nil, nil, err
	}

	stp.phases.done("forward_set_build")

	// The block's mined drops are forgotten before the drain below, so their queued children are
	// admitted, and put back if the move fails after this: the block is then not applied.
	if forgotten := stp.forgetMinedDroppedTxs(transactionMap); len(forgotten) != 0 {
		defer func() {
			if err != nil {
				stp.restoreForgottenDroppedTxs(forgotten)
			}
		}()
	}

	// so are the running cap's: a mined drop's children may join the pool. Those in the subtrees the
	// block shares with the pool are forgotten before the move is recorded, so it holds their positions.
	forgotten := stp.forgetCapDropsMinedBy(transactionMap, block.Height)
	forgotten = stp.noteCapParentsInOwnSubtrees(forgotten, block)
	if forgotten = stp.recordCapMove(forgotten, block.Header.Hash(), block.Header.HashPrevBlock); forgotten != nil {
		defer func() {
			if err != nil {
				stp.restoreForgottenCapDrops(forgotten)
			} else {
				stp.keepForCatchUpRollback(forgotten)
			}
		}()
	}

	if stp.reorgForwardTxMapSubtrees != nil {
		for subtreeHash := range blockSubtreesMap {
			stp.reorgForwardTxMapSubtrees = append(stp.reorgForwardTxMapSubtrees, subtreeHash)
		}
	}

	// Process conflicting transactions
	var conflictingHashes map[chainhash.Hash]struct{}
	losingTxHashesMap, conflictingHashes, err = stp.processConflictingTransactions(ctx, block, conflictingNodes, processedConflictingHashesMap)
	if err != nil {
		return nil, nil, nil, err
	}

	stp.phases.done("forward_conflicts")

	originalChainedSubtrees := stp.chainedSubtrees
	originalCurrentSubtree := stp.currentSubtree.Load()
	originalCurrentTxMap := stp.currentTxMap

	// In a multi-block reorg the swap-back below does nothing, and nothing else
	// holds this block's input: a failure, or a panic, puts it back here. The
	// input is live for the whole step anyway, so this costs no memory, and it
	// is what a failed fork reorg's reset sweeps. Registered before
	// resetSubtreeState, which can fail (at newSubtree) after it has already
	// replaced the map. The in-place writes a move-back made to the map are not
	// undone: only a reset may run on a failed fork reorg, and it clears the map.
	stepCommitted := false

	if stp.disableCurrentTxMapPool {
		defer func() {
			if !stepCommitted {
				stp.currentTxMap = originalCurrentTxMap
				stp.restoreSubtrees(originalChainedSubtrees, originalCurrentSubtree)
			}
		}()
	}

	// Reset subtree state. After this, stp.currentTxMap is the freshly-empty
	// shadow and the previous content is in stp.currentTxMapShadow (== the
	// originalCurrentTxMap captured just above). If any subsequent step
	// fails, we must swap them back so callers see the pre-reset state and
	// the double-buffer invariant (current=active, shadow=empty) is restored.
	if err = stp.resetSubtreeState(createProperlySizedSubtrees); err != nil {
		return nil, nil, nil, errors.NewProcessingError("[moveForwardBlock][%s] error resetting subtree state", block.String(), err)
	}

	stp.phases.done("forward_reset_state")

	// From this point the double-buffer swap has happened. Any error return
	// before commit must swap back so the caller sees pre-reset state.
	defer func() {
		if err != nil {
			stp.swapCurrentTxMapBack()
		}
	}()

	// Process remainder transactions and dequeueDuringBlockMovement
	err = stp.processRemainderTransactionsAndDequeue(ctx, &RemainderTransactionParams{
		Block:             block,
		ChainedSubtrees:   chainedSubtrees,
		CurrentSubtree:    originalCurrentSubtree,
		TransactionMap:    transactionMap,
		LosingTxHashesMap: losingTxHashesMap,
		ConflictingHashes: conflictingHashes,
		CurrentTxMap:      originalCurrentTxMap,
		SkipDequeue:       skipDequeue || deferDrain,
		SkipNotification:  skipNotification,
	})
	if err != nil {
		return nil, nil, nil, err
	}

	// create the coinbase after processing all other transaction operations
	if err = stp.applyCoinbaseUtxos(ctx, block, true, skipNotification); err != nil {
		return nil, nil, nil, errors.NewProcessingError("[moveForwardBlock][%s] error processing coinbase utxos", block.String(), err)
	}

	// On the foreign-block path (the `if` branch above), this point is
	// reached only after dequeueDuringBlockMovement has already drained the
	// queue (when not skipped): rollback() does not requeue what it drained,
	// so a disk tx map error surfacing here can only be from that pass's own
	// writes (processCoinbaseUtxos does not touch the disk tx map, and every
	// earlier write - resetSubtreeState, the remainder pass - was already
	// flushed and checked pre-dequeue, above). Treat the dequeue drain as
	// this block's own commit point: log and count the error and request a
	// reset, the same as any other post-commit disk tx map error, instead of
	// failing the call and losing the drained batches (a new #852 trigger
	// this fix removes - see move_forward_drain_loss_test.go and the PR
	// review that flagged it).
	//
	// On the own-block path (the `else` branch), there is no dequeue and
	// nothing here can be post-commit: processOwnBlockNodes's own pre-commit
	// check, above, already failed and rolled back on any map error, so
	// nothing is pending by the time this runs - it is a no-op for that path.
	//
	// Flush first: dequeueDuringBlockMovement's own SetIfNotExists calls are
	// batched and may still be below logBufferSize, so a pending flush
	// failure for them would otherwise stay invisible here and
	// commit anyway - see flushDiskTxMapWriters.
	stp.flushDiskTxMapWriters()
	stp.drainAndLogDiskTxMapErr("moveForwardBlock_postDequeue")

	// Commit point of moveForwardBlock: any captured pointer to the old
	// currentTxMap (now in currentTxMapShadow) is guaranteed unused. Empty
	// the shadow in place so the next resetSubtreeState swap exposes a
	// clean slate - or, when deferring, hand that and the queue drain to the
	// caller, which runs them after it has answered (see deferredBlockDrain).
	stepCommitted = true
	stp.finishCapWalk(block)

	stp.phases.done("forward_commit")

	if deferDrain {
		drain = &deferredBlockDrain{
			drainQueue:         transactionMap != nil && transactionMap.Length() > 0,
			transactionMap:     transactionMap,
			losingTxHashesMap:  losingTxHashesMap,
			conflictingHashes:  conflictingHashes,
			ackConflictIntents: len(conflictingNodes) > 0,
		}
	} else {
		stp.clearCurrentTxMapShadow()
	}

	// The block is committed, so a failed acknowledgement must not fail the call: the deferred
	// swap-back above would install the cleared shadow over the applied block. It is only reported,
	// as in reset(). The finished intent stays pending, and the next startup replays and acknowledges
	// it. A reset would not help: block assembly is already at this block, so it acknowledges nothing.
	if !deferDrain && len(conflictingNodes) > 0 {
		if ackErr := utxostore.CompleteConflictIntentsForBlock(ctx, stp.utxoStore, *block.Hash()); ackErr != nil {
			stp.logger.Errorf("[moveForwardBlock][%s] conflict WAL acknowledgement failed after commit; the intent stays pending until startup recovery: %v", block.String(), ackErr)
		}
	}

	// Log memory stats after block processing if debug logging is enabled
	if stp.logger.LogLevel() <= 0 { // 0 is DEBUG level
		var memStats runtime.MemStats
		runtime.ReadMemStats(&memStats)
		stp.logger.Debugf("Memory after moveForwardBlock complete: Alloc=%d MB, TotalAlloc=%d MB, Sys=%d MB, NumGC=%d",
			memStats.Alloc/(1024*1024), memStats.TotalAlloc/(1024*1024),
			memStats.Sys/(1024*1024), memStats.NumGC)

		// Force garbage collection for large blocks if memory usage is high
		// This helps ensure transaction maps are cleaned up promptly
		if block.TransactionCount > 100000 && memStats.Alloc > 1024*1024*1024 { // Over 1GB allocated
			stp.logger.Debugf("Forcing GC after processing large block with %d transactions", block.TransactionCount)
			runtime.GC()
			runtime.ReadMemStats(&memStats)
			stp.logger.Debugf("Memory after GC: Alloc=%d MB", memStats.Alloc/(1024*1024))
		}
	}

	// Kept for late hand-offs of the transactions this block mined (recent_mined_sets.go).
	stp.keepMinedSet(block, transactionMap)

	return transactionMap, losingTxHashesMap, drain, nil
}

// swapCurrentTxMapBack restores currentTxMap to the value it held before
// resetSubtreeState was called (used on rollback paths). Applies to both the
// pooled in-memory path and the disk-backed path; no-op when the pool is
// disabled (multi-block reorg), where resetSubtreeState allocated a fresh map
// instead of swapping and the caller restores its captured pointer directly.
//
// IMPORTANT: the freshly-current map may have been partially populated by a
// failed moveForwardBlock attempt before the error was returned. If we simply
// swapped pointers, that partial data would survive as the shadow and re-
// emerge as "current" on the next reset — violating the
// "freshly-current map is always empty" invariant and silently dropping
// any tx whose hash happens to collide with a leftover entry (SetIfNotExists
// would report wasSet=false). Clear the partial-data map before the swap so
// the shadow ends up empty for the next cycle. Clearing on the error path
// adds work, but errors are rare and the alternative is corrupt state.
func (stp *SubtreeProcessor) swapCurrentTxMapBack() {
	if stp.disableCurrentTxMapPool {
		return
	}

	if stp.diskTxMap != nil {
		// Same contract as the in-memory path: clear the partially-populated
		// half before swapping so the retired half ends up empty for the next
		// cycle, then restore the pre-reset active map.
		stp.diskTxMap.Clear()
		stp.reportDiskTxMapCloseWarn(stp.diskTxMap, "swapCurrentTxMapBack_clear")

		stp.diskTxMap, stp.diskTxMapShadow = stp.diskTxMapShadow, stp.diskTxMap
		stp.currentTxMap = stp.diskTxMap

		return
	}

	stp.currentTxMap.(*SplitTxInpointsMap).Clear()

	stp.currentTxMap, stp.currentTxMapShadow = stp.currentTxMapShadow, stp.currentTxMap.(*SplitTxInpointsMap)
}

// clearCurrentTxMapShadow empties the inactive half of the double-buffered
// currentTxMap, leaving it ready to become "current" on the next reset. This is
// the commit point: it must not run until every captured pointer to the retired
// half is known to be unused, because that half is what processRemainderTxHashes
// reads. No-op when the pool is disabled (multi-block reorg).
// restoreCurrentTxMap puts back the map that was current before
// resetSubtreeState ran, for the rollback paths that captured it.
//
// It goes through swapCurrentTxMapBack rather than assigning currentTxMap
// directly, because resetSubtreeState swaps a PAIR — currentTxMap with its
// shadow, or the two DiskTxMap halves. Restoring only currentTxMap leaves the
// pair crossed, and the next block's reset then swaps the half that still holds
// this block's entries back in as the "fresh" map.
//
// A panic can also land before resetSubtreeState ran — the dispatcher registers
// its rollback ahead of the first deref of the incoming block — so the swap is
// undone only when one actually happened. Swapping unconditionally would
// install the empty shadow over the live map.
func (stp *SubtreeProcessor) restoreCurrentTxMap(original TxInpointsMap) {
	if stp.currentTxMap == original {
		return
	}

	stp.swapCurrentTxMapBack()

	// Under disableCurrentTxMapPool resetSubtreeState allocates rather than
	// swaps, so swapCurrentTxMapBack is a no-op and the captured pointer is
	// restored directly.
	stp.currentTxMap = original
}

func (stp *SubtreeProcessor) clearCurrentTxMapShadow() {
	if stp.disableCurrentTxMapPool {
		// Multi-block reorg: resetSubtreeState allocated a fresh map instead of
		// swapping, so there is no shadow to empty — but this is still the point
		// at which the map this block captured becomes unread, and for the disk
		// path that map is a retired one holding a full RAM index and a set of
		// log files per disk. Release it now rather
		// than letting one accumulate per moved-forward block until reorgBlocks
		// returns. On a fork reorg that includes the anchor, the map this block
		// read from: the step is committed, so a later failure goes back to this
		// block's output, not to its input. A catch-up keeps the anchor, which its
		// rollback restores.
		if stp.diskTxMap != nil {
			if stp.diskTxMapAnchor != nil && !stp.catchUpRollbackPinned {
				stp.diskTxMapRetired = append(stp.diskTxMapRetired, stp.diskTxMapAnchor)
				stp.diskTxMapAnchor = nil
			}

			stp.closeRetiredDiskTxMaps()
		}

		return
	}

	if stp.diskTxMap != nil {
		// Rotates the retired half to a fresh generation of log files and closes the
		// old one, so the volume returns to holding a single populated map.
		stp.diskTxMapShadow.Clear()
		stp.reportDiskTxMapCloseWarn(stp.diskTxMapShadow, "clearCurrentTxMapShadow_clear")

		if remaining := stp.diskTxMapShadow.Length(); remaining != 0 {
			stp.logger.Warnf("[clearCurrentTxMapShadow] retired disk tx map half still holds %d entries after clear, the next block reset will retry and fail the block if it cannot empty it", remaining)
		}

		return
	}

	stp.currentTxMapShadow.Clear()
}

func (stp *SubtreeProcessor) waitForBlockBeingMined(ctx context.Context, blockHash *chainhash.Hash) (bool, error) {
	ctx, _, deferFn := tracing.Tracer("subtreeprocessor").Start(ctx, "waitForBlockBeingMined",
		tracing.WithParentStat(stp.stats),
		tracing.WithLogMessage(stp.logger, "[moveForwardBlock][%s] waiting for block to be mined", blockHash.String()),
		tracing.WithContextTimeout(300*time.Second),
	)

	defer deferFn()

	for {
		select {
		case <-ctx.Done():
			return false, errors.NewProcessingError("[waitForBlockBeingMined] block not mined within 30 seconds", nil)
		default:
			blockMined, err := stp.blockchainClient.GetBlockIsMined(ctx, blockHash)
			if err != nil {
				return false, errors.NewProcessingError("[waitForBlockBeingMined] error getting block mined status", err)
			}

			// Beat only on an answer. See SetProgressHook for why an answered
			// "not yet" counts and a failed call does not.
			stp.reportProgress()

			if blockMined {
				return true, nil
			}

			stp.logger.Infof("[waitForBlockBeingMined] waiting for block %s to be mined", blockHash.String())
			time.Sleep(1 * time.Second)
		}
	}
}

// WaitForPendingBlocks waits for any pending blocks to be processed before loading unmined transactions.
// This method continuously polls the blockchain client to check if there are any blocks that have not been
// marked as mined yet. It will wait until GetBlocksMinedNotSet returns an empty list, indicating that all
// blocks have been processed and marked as mined.
//
// The method implements a polling loop with exponential backoff and includes logging to provide visibility
// into the waiting process. This ensures that the BlockAssembly service doesn't start loading unmined
// transactions until all pending blocks have been fully processed.
//
// Parameters:
//   - ctx: Context for cancellation and timeout support
//
// Returns:
//   - error: Any error encountered during the waiting process or blockchain client calls
func (stp *SubtreeProcessor) WaitForPendingBlocks(ctx context.Context) error {
	_, _, deferFn := tracing.Tracer("SubtreeProcessor").Start(ctx, "WaitForPendingBlocks",
		tracing.WithParentStat(stp.stats),
		tracing.WithLogMessage(stp.logger, "[WaitForPendingBlocks] checking for pending blocks"),
	)
	defer deferFn()

	// Use retry utility with infinite retries until no pending blocks remain
	_, err := retry.Retry(ctx, stp.logger, func() (interface{}, error) {
		blockNotMined, err := stp.blockchainClient.GetBlocksMinedNotSet(ctx)
		if err != nil {
			// No beat: a call that keeps failing is not progress, and an
			// infinite retry of one must go stale. See SetProgressHook.
			return nil, errors.NewProcessingError("error getting blocks with mined not set", err)
		}

		stp.reportProgress()

		if len(blockNotMined) == 0 {
			stp.logger.Infof("[WaitForPendingBlocks] no pending blocks found, ready to load unmined transactions")
			return nil, nil
		}

		for _, block := range blockNotMined {
			stp.logger.Debugf("[WaitForPendingBlocks] waiting for block %s to be processed, height %d, ID %d", block.Hash(), block.Height, block.ID)
		}

		// Return an error to trigger retry when blocks are still pending
		return nil, errors.NewProcessingError("waiting for %d blocks to be processed", len(blockNotMined))
	},
		retry.WithMessage("[WaitForPendingBlocks] blockchain service check"),
		retry.WithInfiniteRetry(),
		retry.WithExponentialBackoff(),
		retry.WithBackoffDurationType(1*time.Second),
		retry.WithBackoffFactor(2.0),
		retry.WithMaxBackoff(30*time.Second),
	)

	return err
}

// DrainQueue is the public entry point for BlockAssembler to flush in-flight
// children of conflicting or skipped parents from the input queue before the event-loop
// goroutine starts (BA.Start path) or before the existing post-postProcess
// drain runs (Reset path's postProcess closure).
//
// Internally calls dequeueDuringBlockMovementWithCutoff with the supplied
// transient drop set as the filter. Before the consumer starts it ignores the
// double-spend window (double_spend_window_millis), so the filter covers every
// queued batch: with a non-empty drop set, startup places queued batches that
// are still inside the window at once, while an empty drop set returns early
// and leaves them to wait out the window. After the consumer starts it keeps
// the window cutoff, so batches inside the window are left for the normal
// dequeue, which places them without the filter. Non-conflicting txs in the queue are added to the
// current subtree as part of the same drain — same routing as default-case
// dequeue would have used. skipNotification=true so this is safe to invoke
// before subtree-announcement listeners are wired up.
func (stp *SubtreeProcessor) DrainQueue(dropHashes map[chainhash.Hash]struct{}) {
	if len(dropHashes) == 0 {
		return
	}
	// Before Start, the filter is transient and the startup load must apply it
	// to every queued batch. After Start, preserve the double-spend window for
	// the post-block-movement drain.
	if err := stp.dequeueDuringBlockMovementWithCutoff(nil, nil, dropHashes, true, !stp.ConsumerStarted()); err != nil {
		stp.logger.Errorf("[SubtreeProcessor][DrainQueue] error: %v", err)
	}
}

// dequeueDuringBlockMovement processes the transaction queue during block movement.
//
// Parameters:
//   - transactionMap: Map of transactions that were in the block and need to be removed
//   - losingTxHashesMap: Map of transactions that were conflicting and need to be removed
//   - conflictingHashes: transient set of every tx hash flagged Conflicting=true
//     by the cascade that triggered this drain (immediate losers + every
//     descendant returned by MarkConflictingRecursively). May be nil/empty.
//     A queued tx is rejected if its own hash is in the set OR any hash in
//     its TxInpoints.ParentTxHashes is in the set; on rejection by parent
//     match the tx's own hash is added to the set so any later-in-batch
//     descendants are also caught. The set is scoped to this single drain
//     and discarded by the caller.
//   - skipNotification: Whether to skip notification of new subtrees
//
// Returns:
//   - error: Any error encountered during processing
func (stp *SubtreeProcessor) dequeueDuringBlockMovement(transactionMap *SortedHashSet, losingTxHashesMap txmap.TxMap, conflictingHashes map[chainhash.Hash]struct{}, skipNotification bool) (err error) {
	return stp.dequeueDuringBlockMovementWithCutoff(transactionMap, losingTxHashesMap, conflictingHashes, skipNotification, false)
}

func (stp *SubtreeProcessor) dequeueDuringBlockMovementWithCutoff(transactionMap *SortedHashSet, losingTxHashesMap txmap.TxMap, conflictingHashes map[chainhash.Hash]struct{}, skipNotification, ignoreWindow bool) (err error) {
	stp.drainingBlockSet = transactionMap
	defer func() { stp.drainingBlockSet = nil }()

	return stp.forEachDrainChunkWithCutoff(1, ignoreWindow, func(batches []*TxBatch) (int, error) {
		placed := 0

		for _, batch := range batches {
			// Process all transactions in this batch
			for i, node := range batch.nodes {
				txInpoints := batch.txInpoints[i]

				var held lane.TxPositions
				if batch.positions != nil {
					held = batch.positions[i]
				}

				if transactionMap != nil && transactionMap.Exists(node.Hash) {
					continue
				}
				if losingTxHashesMap != nil && losingTxHashesMap.Exists(node.Hash) {
					continue
				}

				if len(conflictingHashes) > 0 && rejectConflicting(node.Hash, txInpoints, conflictingHashes) {
					continue
				}

				wasPlaced, addErr := stp.placeNodeAt(node, txInpoints, held, skipNotification)
				if addErr != nil {
					stp.logger.Errorf("[SubtreeProcessor] error adding node %s during sequential remainder processing: %v", node.Hash.String(), addErr)
				}

				if wasPlaced {
					placed++
				}
			}

			prometheusSubtreeProcessorDequeuedTxs.Add(float64(len(batch.nodes)))
		}

		return placed, nil
	})
}

// forEachDrainChunk dequeues the batches a drain during or after block
// movement covers and hands them to fn in queue order, at most maxItems txs
// at a time (but always at least one batch). Dequeuing as it goes keeps the
// queue length, and the backpressure that reads it, honest during the
// drain, and bounds what a failure part-way through can lose. fn reports how
// many of the chunk's transactions it placed in subtrees, and that number is
// added to the subtrees count before the chunk is settled. Before the consumer
// starts, DrainQueue ignores the time cutoff so its transient drop filter covers
// the queue already present; after Start it keeps the double-spend window cutoff.
func (stp *SubtreeProcessor) forEachDrainChunk(maxItems int, fn func(batches []*TxBatch) (int, error)) error {
	return stp.forEachDrainChunkWithCutoff(maxItems, false, fn)
}

func (stp *SubtreeProcessor) forEachDrainChunkWithCutoff(maxItems int, ignoreWindow bool, fn func(batches []*TxBatch) (int, error)) error {
	// Bound the drain by the queue-length snapshot and, normally, a time cutoff:
	//
	//  1. Time (unless ignoreWindow): the millisecond of clock.Now() at function entry,
	//     inclusive, or clock.Now() - DoubleSpendWindow, exclusive, when
	//     that filter is enabled. The drain stops at the first queued batch
	//     the cutoff excludes (stamped after it with no window, at or after
	//     it with one), and that batch and everything behind it roll
	//     forward to the next state-transition cycle. With no window, a
	//     batch stamped in the drain's own millisecond can arrive during the
	//     drain and is taken too, which the item bound below caps. The
	//     gRPC ingest handlers admit through AddBatchBounded, which only
	//     refuses when blockassembly_maxQueueItems is positive; with the
	//     default of 0 ingest is not backpressured, and even when it is,
	//     the queue keeps filling up to its cap during the drain. So
	//     something other than backpressure must stop the loop from chasing
	//     ingest: this time cap with a window, and the item bound within
	//     the drain's own millisecond.
	//
	//  2. Items: queueLength snapshotted at entry, compared against items
	//     drained. It caps total work at the snapshot, plus at most one
	//     batch, whatever the time filter admits.
	//
	// Previous form left validFromMillis=0 when DoubleSpendWindow=0,
	// which disables the queue filter entirely (LockFreeQueue.dequeueBatch
	// short-circuits on `validFromMillis > 0`). And the items-bound compared
	// `nrBatchesProcessed` to `queueLength`, but queue.length() returns
	// total *items* (LockFreeQueue.enqueueBatch adds len(nodes)), not
	// batches. With ~1k items/batch and ingest at line-rate, neither bound
	// fired — the scaling-2 pod sat for 35+ minutes at 558 GB RSS inside
	// this loop.
	queueLength := stp.queue.length()
	if queueLength == 0 {
		return nil
	}

	// Take a single clock sample so both the zero-window and
	// non-zero-window branches anchor on the same moment — the
	// "function entry" semantic the docstring describes. Calling
	// stp.clock.Now() twice would let the second call admit batches
	// enqueued in the gap between the two samples.
	//
	// With no double-spend window the cutoff includes the drain's own
	// millisecond, so a batch stamped then and queued ahead of any later
	// one is filtered against the block this drain moves. An exclusive
	// cutoff held it back, and a later block's filter, or none, then let a
	// tx this block mined back into block assembly. A producer stamps a
	// batch before it links it, so a batch stamped in this millisecond can
	// still miss the drain: when a later-stamped batch links ahead of it,
	// or when it links after the drain ends. The steady-state dequeue loop or
	// the next block movement then places it, checked against the kept sets
	// of the blocks applied within blockassembly_minedTxSetRetention, plus
	// any double-spend window, this one included (recent_mined_sets.go), as
	// for any tx that arrives after its block's drain.
	now := stp.clock.Now()
	window := stp.settings.BlockAssembly.DoubleSpendWindow

	validFromMillis := now.UnixMilli()
	if window > 0 {
		validFromMillis = now.Add(-window).UnixMilli()
	}

	dequeue := func() (*TxBatch, bool) {
		if ignoreWindow {
			return stp.queue.dequeueBatch(0)
		}
		if window > 0 {
			return stp.queue.dequeueBatch(validFromMillis)
		}

		return stp.queue.dequeueBatchUntil(validFromMillis)
	}

	itemsProcessed := int64(0)
	chunk := make([]*TxBatch, 0, 1)
	chunkItems := 0

	for itemsProcessed < queueLength {
		batch, found := dequeue()
		if !found {
			break
		}

		chunk = append(chunk, batch)
		chunkItems += len(batch.nodes)
		itemsProcessed += int64(len(batch.nodes))

		if chunkItems >= maxItems {
			if err := stp.runDrainChunk(chunk, chunkItems, fn); err != nil {
				return err
			}

			chunk, chunkItems = chunk[:0], 0
		}
	}

	if len(chunk) > 0 {
		return stp.runDrainChunk(chunk, chunkItems, fn)
	}

	return nil
}

// runDrainChunk hands one dequeued chunk to fn, then adds what fn placed to txCount and settles
// the chunk. The add comes first: addNode does not add to txCount, so settling before it would
// leave the placed transactions in none of the queue length, the unsettled count or the
// subtrees count, and the held total would read low until the drain's final recount. The add is
// the reported number, not a walk of every chained subtree per chunk, so fn must report every
// node it put in a subtree, including one whose subtree then failed to complete, and no duplicate
// that placeNode skipped. The number fn reports is added even when fn returns an error, so the
// nodes it did place stay counted. The settle is deferred so a panic in fn, which
// runHandlerWithRecover absorbs, cannot leave the chunk counted as unsettled for good.
func (stp *SubtreeProcessor) runDrainChunk(chunk []*TxBatch, chunkItems int, fn func(batches []*TxBatch) (int, error)) (err error) {
	placed := 0

	defer func() {
		if placed > 0 {
			stp.txCount.Add(uint64(placed)) // nolint:gosec
		}

		stp.queue.settle(int64(chunkItems))
	}()

	// Before fn, in queue order, so descendants are found. chunkItems was counted before it,
	// as the queue handed the chunk out, so the settle above releases what was dropped too.
	// A transaction a block applied in the last blockassembly_minedTxSetRetention, plus any
	// double-spend window, mined is dropped first. fn checks the block this drain moves, if any, so its set is skipped here.
	capDropSeq := stp.capDropSeq.Load()

	stp.filterRecentlyMined(chunk, stp.drainingBlockSet)
	stp.filterTxEra(chunk)

	if stp.capDrainFilteredHook != nil {
		stp.capDrainFilteredHook()
	}

	// As in the dequeue loop: a hold recorded since filterTxEra refuses its children here, under
	// the round lock, and one recorded later waits for fn to have placed the chunk.
	unlockCapRound := stp.lockCapRound()
	defer unlockCapRound()

	stp.refuseChildrenOfCapDrops(chunk, capDropSeq)

	placed, err = fn(chunk)

	return err
}

// processCoinbaseUtxos processes UTXOs from coinbase transactions.
//
// Parameters:
//   - ctx: Context for cancellation
//   - block: Block containing the coinbase transaction
//
// Returns:
//   - error: Any error encountered during processing
func (stp *SubtreeProcessor) processCoinbaseUtxos(ctx context.Context, block *model.Block) error {
	startTime := time.Now()

	prometheusSubtreeProcessorProcessCoinbaseTx.Inc()

	if block == nil || block.CoinbaseTx == nil {
		return errors.NewProcessingError("[SubtreeProcessor][coinbase] block or coinbase transaction is nil")
	}

	utxos, err := utxostore.GetUtxoHashes(block.CoinbaseTx)
	if err != nil {
		return errors.NewProcessingError("[SubtreeProcessor][coinbase:%s] error extracting coinbase utxos", block.CoinbaseTx.TxIDChainHash(), err)
	}

	for _, u := range utxos {
		stp.logger.Debugf("[SubtreeProcessor][coinbase:%s] store utxo: %s", block.CoinbaseTx.TxIDChainHash(), u.String())
	}

	blockHeight := block.Height
	if blockHeight <= 0 {
		// lookup the block height for the current block from the blockchain service, we cannot rely on the block height
		// that is set in the utxo store, since that is the height of the current block in block assembly, which might
		// not be the same
		blockHeight = stp.utxoStore.GetBlockHeight()
		if blockHeight == 0 {
			return errors.NewServiceError("[SubtreeProcessor][coinbase:%s] error extracting coinbase height via utxo store", block.CoinbaseTx.TxIDChainHash())
		}
	}

	stp.logger.Debugf("[SubtreeProcessor][%s] height %d storeCoinbaseTx %s blockID %d", block.Header.Hash().String(), blockHeight, block.CoinbaseTx.TxIDChainHash().String(), block.ID)

	createOpts := []utxostore.CreateOption{
		utxostore.WithCreateOnly(),
		utxostore.WithCaller(utxostore.CallerBlockAssembly),
	}

	// At utxostore_laneMigration lanes the mined write stops, at create too: the coinbase's
	// position in the coinbase lane, which its block's rows list, says where it was mined.
	if stp.settings == nil || !stp.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		createOpts = append(createOpts, utxostore.WithMinedBlockInfo(
			utxostore.MinedBlockInfo{
				BlockID:     block.ID,
				BlockHeight: blockHeight,
				SubtreeIdx:  0, // Coinbase is always the first transaction in the first subtree
			}))
	}

	createOpts = stp.withCoinbaseLanePosition(createOpts, block.ID)

	// we pass in the block height we are working on here, since the utxo store will recognize the tx as
	// a coinbase and add the correct spending height, which should be + 99
	if _, _, err = stp.utxoStore.SpendAndCreate(ctx, block.CoinbaseTx, blockHeight, createOpts...); err != nil {
		if errors.Is(err, errors.ErrTxExists) {
			// This will also be called for the 2 coinbase transactions that are duplicated on the network
			// These transactions were created twice:
			//   e3bf3d07d4b0375638d5f1db5255fe07ba2c4cb067cd81b84ee974b6585fb468
			//   d5d27987d2a3dfc724e359870c6644b40e497bdc0589a033220fe15429d88599
			stp.logger.Warnf("[SubtreeProcessor] coinbase utxos for %s already exist. Skipping", block.CoinbaseTx.TxIDChainHash())
		} else {
			stp.logger.Errorf("[SubtreeProcessor] error storing utxos: %v", err)
			return err
		}
	}

	prometheusSubtreeProcessorProcessCoinbaseTxDuration.Observe(float64(time.Since(startTime).Microseconds()) / 1_000_000)

	return nil
}

// withCoinbaseLanePosition adds the coinbase-lane position of the coinbase of block blockID to
// opts, at utxostore_laneMigration shadow: the block's ID in the coinbase lane, never a leased one,
// so the record carries the position its block's mined step lists in the block's rows whichever of
// the two runs first, and a coinbase recreated after a reorg takes the same position again. A
// coinbase that already exists keeps the position it has. Block ID 0 has no coinbase position: it
// is counted and the coinbase takes an ordinary position, as before the coinbase lane. At off,
// opts are returned as they are.
func (stp *SubtreeProcessor) withCoinbaseLanePosition(opts []utxostore.CreateOption, blockID uint32) []utxostore.CreateOption {
	if stp.settings == nil || !stp.settings.UtxoStore.LaneMigration.Stamps() {
		return opts
	}

	position := lane.CoinbasePosition(blockID)
	if position == lane.None {
		lane.CountCoinbaseWithoutBlockID("blockassembly")

		return opts
	}

	return append(opts, utxostore.WithLanePosition(position))
}

// remainderWorkers is how many goroutines the lookup phase of the leftover
// pass runs at once: GOMAXPROCS less a tenth (at least one), and never more
// than configured (blockassembly_processRemainderTxHashesConcurrency, when
// set). The phase is CPU- and memory-bound, so more goroutines than Ps adds
// no throughput; it only makes every other runnable goroutine - the gRPC
// goroutines that ingest transactions above all - queue behind them. The Ps
// left free keep ingest running while a block is applied.
func remainderWorkers(configured int) int {
	procs := runtime.GOMAXPROCS(0)
	workers := max(1, procs-max(1, procs/10))

	if configured > 0 {
		workers = min(workers, configured)
	}

	return workers
}

// dropConflictingDescendants removes, in place, every remainder node that is
// in conflictingHashes or spends a tx in it, adding each one dropped by parent
// to the set. The inpoint lookups run in parallel, since on a disk tx map each
// one is a read; the walk itself is sequential in subtree order, which puts
// parents before children, so a dropped child takes its own descendants with it.
// Both run a window at a time, so the looked-up inpoints held at once stay
// bounded however large the remainder is.
func dropConflictingDescendants(ctx context.Context, remainderSubtrees [][]subtreepkg.Node,
	conflictingHashes map[chainhash.Hash]struct{}, currentTxMap TxInpointsMap, workers int) error {
	const lookupChunk = 16 << 10

	window := workers * lookupChunk
	inpoints := make([]*subtreepkg.TxInpoints, window)

	for idx, nodes := range remainderSubtrees {
		// kept never overtakes the node being read, and each window is
		// looked up before the walk writes into it.
		kept := nodes[:0]

		for start := 0; start < len(nodes); start += window {
			part := nodes[start:min(start+window, len(nodes))]

			g, _ := errgroup.WithContext(ctx)
			g.SetLimit(workers)

			for c := 0; c < len(part); c += lookupChunk {
				end := min(c+lookupChunk, len(part))

				g.Go(func() error {
					for i := c; i < end; i++ {
						txInpoints, ok := currentTxMap.Get(part[i].Hash)
						if !ok {
							return errors.NewProcessingError("[processRemainderTxHashes] error getting node txInpoints from currentTxMap for %s", part[i].Hash.String())
						}

						inpoints[i] = txInpoints
					}

					return nil
				})
			}

			if err := g.Wait(); err != nil {
				return err
			}

			for i, node := range part {
				if !rejectConflicting(node.Hash, inpoints[i], conflictingHashes) {
					kept = append(kept, node)
				}
			}
		}

		remainderSubtrees[idx] = kept
	}

	return nil
}

// rejectConflicting reports whether a tx must be kept out of the subtrees
// because it is in conflictingHashes or spends a tx in it. On a parent match
// it adds the tx itself to the set, so its own descendants are rejected too.
// txInpoints may be nil, in which case only the tx's own hash is checked.
func rejectConflicting(hash chainhash.Hash, txInpoints *subtreepkg.TxInpoints, conflictingHashes map[chainhash.Hash]struct{}) bool {
	if _, ok := conflictingHashes[hash]; ok {
		return true
	}

	if txInpoints == nil {
		return false
	}

	for _, parent := range txInpoints.ParentTxHashes {
		if _, ok := conflictingHashes[parent]; ok {
			conflictingHashes[hash] = struct{}{}
			return true
		}
	}

	return false
}

// processRemainderTxHashes processes remaining transaction hashes after reorganization.
//
// Parameters:
//   - ctx: Context for cancellation
//   - chainedSubtrees: List of subtrees to process
//   - transactionMap: Map of transactions that were in the block and need to be removed
//   - losingTxHashesMap: Map of transactions that were conflicting and need to be removed
//   - conflictingHashes: every tx the block's conflict cascade marked
//     conflicting (see dequeueDuringBlockMovement). May be nil. A remainder
//     tx in the set, or spending one, is removed, and on a parent match its
//     own hash is added, so its descendants go too and the drain that follows
//     rejects their queued children.
//   - skipNotification: Whether to skip notification of new subtrees
//
// Returns:
//   - error: Any error encountered during processing
func (stp *SubtreeProcessor) processRemainderTxHashes(ctx context.Context, chainedSubtrees []*subtreepkg.Subtree,
	transactionMap *SortedHashSet, losingTxHashesMap txmap.TxMap, conflictingHashes map[chainhash.Hash]struct{},
	currentTxMap TxInpointsMap, skipNotification bool) error {
	// clean out the transactions from the old current subtree that were in the block
	// and add the remainderSubtreeNodes to the new current subtree, in order.
	//
	// Pack the flags per element into a single byte array:
	// bit 0 = existedInTxMap, bit 1 = existsInLosingMap, bit 2 = isRemoveMap,
	// bit 3 = coinbase placeholder. A node remains exactly when its byte is 0.
	const (
		flagExistedInTxMap    = 1 << 0
		flagExistsInLosingMap = 1 << 1
		flagIsRemoveMap       = 1 << 2
		flagIsCoinbase        = 1 << 3

		// lookupChunk is how many nodes one lookup task covers: big enough to
		// keep task overhead negligible, small enough to spread a few large
		// subtrees over every worker.
		lookupChunk = 16 << 10
	)

	workers := remainderWorkers(stp.settings.BlockAssembly.ProcessRemainderTxHashesConcurrency)
	removeMapLength := stp.removeMap.Length()

	// Phase 1: parallel lookups, flagging each node and counting the nodes
	// that remain. All subtrees' chunks go through one pool of workers
	// goroutines; errgroup.Go blocks once the limit is reached, so no more
	// than that ever exist. Each chunk writes its count to its own slot.
	nodeFlags := make([][]byte, len(chainedSubtrees))
	chunkFirst := make([]int, len(chainedSubtrees)+1)

	for idx, st := range chainedSubtrees {
		chunkFirst[idx+1] = chunkFirst[idx] + (len(st.Nodes)+lookupChunk-1)/lookupChunk
	}

	chunkRemaining := make([]int, chunkFirst[len(chainedSubtrees)])

	// A chunk also counts the nodes the block mined (flagExistedInTxMap) and the position of the
	// last one, as an index into these subtrees in order (the chained subtrees the block shares are
	// already dropped, the current subtree is last), for the phase timer. Each chunk writes its own
	// slot, like chunkRemaining, and the slots merge after the wait.
	subtreeFirstPos := make([]int, len(chainedSubtrees))
	chunkHits := make([]int, len(chunkRemaining))
	chunkLastHit := make([]int, len(chunkRemaining))

	for idx := 1; idx < len(chainedSubtrees); idx++ {
		subtreeFirstPos[idx] = subtreeFirstPos[idx-1] + len(chainedSubtrees[idx-1].Nodes)
	}

	g, _ := errgroup.WithContext(ctx)
	g.SetLimit(workers)

	for idx, st := range chainedSubtrees {
		nodes := st.Nodes
		flags := make([]byte, len(nodes))
		nodeFlags[idx] = flags

		for start := 0; start < len(nodes); start += lookupChunk {
			end := min(start+lookupChunk, len(nodes))
			slot := chunkFirst[idx] + start/lookupChunk
			firstPos := subtreeFirstPos[idx]

			g.Go(func() error {
				remaining, hits, lastHit := 0, 0, -1

				for i := start; i < end; i++ {
					node := nodes[i]
					if node.Hash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
						flags[i] = flagIsCoinbase
						continue
					}

					if removeMapLength > 0 && stp.removeMap.Exists(node.Hash) {
						flags[i] = flagIsRemoveMap
						continue
					}

					if transactionMap.Exists(node.Hash) {
						flags[i] = flagExistedInTxMap
						hits++
						lastHit = firstPos + i
					} else if losingTxHashesMap != nil && losingTxHashesMap.Exists(node.Hash) {
						flags[i] = flagExistsInLosingMap
					} else {
						remaining++
					}
				}

				chunkRemaining[slot] = remaining
				chunkHits[slot] = hits
				chunkLastHit[slot] = lastHit

				return nil
			})
		}
	}

	if err := g.Wait(); err != nil {
		return errors.NewProcessingError("error getting remainder tx difference", err)
	}

	hits, lastHit := 0, -1
	for slot, h := range chunkHits {
		hits += h
		lastHit = max(lastHit, chunkLastHit[slot])
	}

	// Phase 2: copy each subtree's remainder, in order, into its own range of
	// one slice sized exactly to the total, subtrees in parallel on the same
	// bound. Sizing once matters in a reorg, where most nodes remain: a
	// per-subtree slice grown by append allocated about five times what it
	// kept, and a second full copy flattened them for the insert.
	// remainderSubtrees[idx] is a view of subtree idx's range, capped at its
	// end, so nothing written through it can reach the next range.
	offsets := make([]int, len(chainedSubtrees)+1)

	for idx := range chainedSubtrees {
		remaining := 0
		for _, n := range chunkRemaining[chunkFirst[idx]:chunkFirst[idx+1]] {
			remaining += n
		}

		offsets[idx+1] = offsets[idx] + remaining
	}

	remainder := make([]subtreepkg.Node, offsets[len(chainedSubtrees)])
	remainderSubtrees := make([][]subtreepkg.Node, len(chainedSubtrees))

	g, _ = errgroup.WithContext(ctx)
	g.SetLimit(workers)

	for idx, st := range chainedSubtrees {
		view := remainder[offsets[idx]:offsets[idx+1]:offsets[idx+1]]
		remainderSubtrees[idx] = view

		// Run even when the view is empty: removeMap entries are deleted here.
		g.Go(func() error {
			nodes, flags := st.Nodes, nodeFlags[idx]
			pos := 0

			for i, node := range nodes {
				f := flags[i]
				if f == 0 {
					if pos == len(view) {
						return errors.NewProcessingError("[processRemainderTxHashes] subtree %d keeps more nodes than the %d counted", idx, len(view))
					}

					view[pos] = node
					pos++

					continue
				}

				if f&flagIsRemoveMap != 0 {
					_ = stp.removeMap.Delete(node.Hash)
				}
			}

			if pos != len(view) {
				return errors.NewProcessingError("[processRemainderTxHashes] subtree %d kept %d nodes, counted %d", idx, pos, len(view))
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return errors.NewProcessingError("error collecting remainder txs", err)
	}

	if len(conflictingHashes) > 0 {
		if err := dropConflictingDescendants(ctx, remainderSubtrees, conflictingHashes, currentTxMap, workers); err != nil {
			return err
		}

		// dropConflictingDescendants shrank each view in place, leaving a gap
		// after each one. Move the views down, in order, so the remainder is
		// one contiguous prefix again. A view never moves past its old start,
		// and copy handles the overlap.
		end := 0

		for idx, nodes := range remainderSubtrees {
			n := copy(remainder[end:], nodes)
			remainderSubtrees[idx] = remainder[end : end+n : end+n]
			end += n
		}

		remainder = remainder[:end]
	}

	totalNodes := len(remainder)

	stp.phases.count("remainder", totalNodes)
	stp.phases.count("hits", hits)
	stp.phases.count("last_hit_position", lastHit)
	stp.phases.done("remainder_flag_copy")

	parallelThreshold := stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold

	if totalNodes >= parallelThreshold {
		// Parallel path: the remainder is already one slice in subtree order,
		// so process it in parallel, then add sequentially.
		flatNodes := remainder

		wasInserted := make([]bool, len(flatNodes))

		// at shadow the copy hands back each tx's lane position, for the rebuilt subtrees' bitmaps
		var positions []uint64
		if stp.keepsLaneBitmaps() {
			positions = make([]uint64, len(flatNodes))
		}

		// Note: removeMapLength is 0 here because removeMap was already processed in Phase 1
		if err := stp.parallelGetAndSetIfNotExistsAt(flatNodes, currentTxMap, 0,
			stp.settings.BlockAssembly.ProcessRemainderTxHashesConcurrency, wasInserted, positions); err != nil {
			return errors.NewProcessingError("[processRemainderTxHashes] parallel error", err)
		}

		// Compact flatNodes down to kept-only, preserving input order. The
		// sequential subtree-builder this replaces only invoked addNodePreValidated
		// when wasInserted[idx] was true, so leaf order in the resulting subtrees
		// is unchanged.
		kept := flatNodes[:0]
		keptPositions := positions[:0]
		capView := stp.laneCap.Load()

		for idx, node := range flatNodes {
			if wasInserted[idx] {
				kept = append(kept, node)

				if positions != nil {
					keptPositions = append(keptPositions, positions[idx])
				}

				if capView != nil {
					stp.noteCapWalk(capView, node.Hash, stp.walkPosition(positions, idx, currentTxMap, node.Hash))
				}
			}
		}

		stp.phases.done("remainder_map_insert")

		if err := stp.parallelBuildRemainderSubtrees(ctx, kept, keptPositions, skipNotification); err != nil {
			return errors.NewProcessingError("[processRemainderTxHashes] parallel build error", err)
		}

		stp.phases.done("remainder_build")
	} else {
		// Sequential path for small remainder sets (existing behavior)
		capView := stp.laneCap.Load()

		for _, subtreeNodes := range remainderSubtrees {
			for _, node := range subtreeNodes {
				parents, ok := currentTxMap.Get(node.Hash)
				if !ok {
					return errors.NewProcessingError("[processRemainderTxHashes] error getting node txInpoints from currentTxMap for %s", node.Hash.String())
				}

				// the tx's lane positions go into the new map with it, at utxostore_laneMigration shadow and lanes
				positions := stp.lanePositionsIn(currentTxMap, node.Hash)
				if addErr := stp.addNodeAt(node, parents, positions, skipNotification); addErr != nil {
					stp.logger.Errorf("[processRemainderTxHashes] error adding node %s: %v", node.Hash.String(), addErr)
				}

				stp.noteCapWalk(capView, node.Hash, positions.Own)
			}
		}

		stp.phases.done("remainder_add_nodes")
	}

	return nil
}

// parallelBuildRemainderSubtrees fills the existing currentSubtree and any
// subsequent fresh subtrees from `kept` in parallel, then sequentially applies
// the per-completed-subtree side effects (chain append, channel send, mining
// data refresh) in input order.
//
// Order invariants preserved against the sequential builder it replaces:
//   - Leaf order within each subtree is the same (chunks are contiguous slices
//     of kept[]).
//   - The sequence of subtrees appended to stp.chainedSubtrees is the same.
//   - newSubtreeChan sends, subtreeNodeCounts ring updates, subtreesInBlock
//     increments, and updatePrecomputedMiningData calls happen in the same
//     order, one per completed subtree.
//
// Concurrency: every chunk has a unique destination subtree, so the parallel
// goroutines never write to shared state. Channel sends, slice appends, and
// counter mutations stay on the SubtreeProcessor.Start goroutine — the same
// thread that owns chainedSubtrees writes in the rest of the file.
//
// On a 96-core pod processing a 56 M-node remainder (block height 307 on
// scaling-2), the sequential variant cost 42.6 s on a single core because each
// of the ~57 1 M-leaf subtree completions forced a serial RootHash() merkle
// build inside the per-node loop. Building all of them in parallel collapses
// that to ~max(per-subtree wall time) ≈ 1 s.
//
// ctx is propagated into the errgroup so a moveForwardBlock cancellation
// (shutdown, reorg abort) terminates pending workers promptly; running workers
// finish their current chunk (≤ leafCount inserts, bounded ≤ 100 ms) before
// the next gCtx-aware sibling returns.
//
// positions holds the lane position of each node in kept, 0 for none, or is nil when none has one.
// At utxostore_laneMigration shadow each full chunk's lane bitmaps are built in its worker from
// them, and kept before the subtree is chained.
func (stp *SubtreeProcessor) parallelBuildRemainderSubtrees(ctx context.Context, kept []subtreepkg.Node, positions []uint64, skipNotification bool) (err error) {
	if len(kept) == 0 {
		return nil
	}

	if len(positions) != len(kept) {
		positions = nil
	}

	currentSubtree := stp.currentSubtree.Load()
	if currentSubtree == nil {
		return errors.NewProcessingError("[parallelBuildRemainderSubtrees] currentSubtree is nil")
	}

	// a full open subtree is rotated, not failed: the chunks start in the new one
	if err := stp.rotateFullOpenSubtree(ctx, skipNotification); err != nil {
		return errors.NewProcessingError("[parallelBuildRemainderSubtrees] error rotating a full open subtree", err)
	}

	currentSubtree = stp.currentSubtree.Load()

	leafCount := subtreeLeafCount(currentSubtree)
	existingFill := currentSubtree.Length()
	firstChunkCap := leafCount - existingFill // positive: the rotation above left the open subtree with room

	// Pre-compute deterministic chunk boundaries. chunk 0 fills the rest of
	// the pre-existing currentSubtree (slot 0 already holds the coinbase
	// placeholder set up in resetSubtreeState). chunks 1..N-1 are fresh
	// leafCount-sized batches. The final chunk may be partial — it becomes the
	// new open currentSubtree.
	type buildChunk struct {
		subtree *subtreepkg.Subtree
		nodes   []subtreepkg.Node
		// positions holds the nodes' lane positions, or is nil when none has one
		positions []uint64
		// lanes records the lane positions of the subtree's members at utxostore_laneMigration
		// shadow, or is nil when they are not all recorded (lane_bitmaps.go). A full chunk's
		// worker turns it into bitmaps and drops it.
		lanes *laneFill
		// bitmaps are a full chunk's lane bitmaps, built in its worker, and unpositioned the
		// count of its members without a position
		bitmaps      *lane.SubtreeBitmaps
		unpositioned int
	}

	chunkPositions := func(from, to int) []uint64 {
		if positions == nil {
			return nil
		}

		return positions[from:to]
	}

	chunks := make([]buildChunk, 0, len(kept)/leafCount+2)

	// A failed build retires the subtrees it allocated and neither chained nor installed as the open
	// subtree, so closeRetiredSubtrees closes them. chunks[0] is the open subtree it started from.
	chainedChunks, openInstalled := 0, -1

	defer func() {
		if err == nil {
			return
		}

		for i := max(1, chainedChunks); i < len(chunks); i++ {
			if i != openInstalled {
				stp.retireSubtrees(chunks[i].subtree)
			}
		}
	}()

	pos := 0
	firstLen := firstChunkCap
	if firstLen > len(kept) {
		firstLen = len(kept)
	}
	chunks = append(chunks, buildChunk{subtree: currentSubtree, nodes: kept[pos : pos+firstLen], positions: chunkPositions(pos, pos+firstLen)})
	pos += firstLen

	for pos < len(kept) {
		take := leafCount
		if take > len(kept)-pos {
			take = len(kept) - pos
		}

		st, err := stp.newSubtree(leafCount)
		if err != nil {
			return errors.NewProcessingError("[parallelBuildRemainderSubtrees] error allocating new subtree", err)
		}

		chunks = append(chunks, buildChunk{subtree: st, nodes: kept[pos : pos+take], positions: chunkPositions(pos, pos+take)})
		pos += take
	}

	// Identify which chunks finished filling their subtree (and therefore
	// need RootHash() forced + the full processCompleteSubtree side-effect
	// chain). The last chunk completes only when it filled exactly to capacity.
	fullCount := len(chunks) - 1
	last := chunks[len(chunks)-1]
	if last.subtree.Length()+len(last.nodes) == leafCount {
		fullCount = len(chunks)
	}

	// At shadow each chunk records its members' lane positions. Chunk 0 continues the open
	// subtree's record when that record holds every member the subtree already has.
	if stp.keepsLaneBitmaps() {
		switch {
		case laneMembers(currentSubtree) == 0:
			fill := newLaneFill(currentSubtree)
			chunks[0].lanes = &fill
		case stp.laneFill.matches(currentSubtree):
			fill := stp.laneFill
			chunks[0].lanes = &fill
		}

		for i := 1; i < len(chunks); i++ {
			fill := newLaneFill(chunks[i].subtree)
			chunks[i].lanes = &fill
		}

		stp.laneFill = laneFill{}
	}

	// Parallel leaf insertion + eager merkle build. Each goroutine owns its
	// destination subtree, so AddSubtreeNodeWithoutLock is safe; merkle build
	// inside the worker amortises the cost across cores.
	//
	// errgroup carries the caller's ctx: once it is cancelled (shutdown, reorg
	// abort), workers that have not yet started exit immediately, and running
	// workers complete their bounded ≤ leafCount-leaf chunk before the next
	// scheduled worker sees the cancellation and returns. We do not poll ctx
	// inside the leaf-insert loop — at ~100 ns per leaf, the worst case is one
	// chunk's ~100 ms of post-cancel work, which is below the typical block-
	// movement wall-time floor.
	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(stp.logger, g, stp.settings.BlockAssembly.ProcessRemainderTxHashesConcurrency)

	for i := range chunks {
		i := i
		g.Go(func() error {
			if err := gCtx.Err(); err != nil {
				return err
			}

			c := chunks[i]
			for j := range c.nodes {
				if err := c.subtree.AddSubtreeNodeWithoutLock(c.nodes[j]); err != nil {
					return errors.NewProcessingError("[parallelBuildRemainderSubtrees] chunk %d AddSubtreeNodeWithoutLock", i, err)
				}
			}

			// A full chunk whose subtree holds only its own nodes has its bitmaps built straight
			// from the positions the copy carried, grouped by lane in place, with no per-lane lists.
			if i < fullCount && c.lanes != nil && c.lanes.added == 0 && laneMembers(c.subtree) == len(c.nodes) {
				_ = c.subtree.RootHash()

				var bitmaps lane.SubtreeBitmaps

				unpositioned := len(c.nodes)

				if c.positions != nil {
					bitmaps, unpositioned = bitmapsFromPositions(*c.subtree.RootHash(), c.positions)
				} else {
					bitmaps = lane.SubtreeBitmaps{SubtreeHash: *c.subtree.RootHash(), Lanes: lane.LaneBitmaps{}}
				}

				chunks[i].bitmaps = &bitmaps
				chunks[i].unpositioned = unpositioned
				chunks[i].lanes = nil

				return nil
			}

			// the positions the copy into the pool carried, recorded without a pool read
			if c.lanes != nil {
				for j := range c.nodes {
					var position uint64
					if c.positions != nil {
						position = c.positions[j]
					}

					c.lanes.add(position)
				}
			}

			if i < fullCount {
				// Force merkle materialisation inside the worker. Without this
				// the first reader (typically the sequential side-effect pass
				// below, via oldSubtree.RootHash()) would serialise the work
				// back onto one core and undo the parallel win.
				_ = c.subtree.RootHash()

				// a full chunk's bitmaps are built here, and its per-lane lists dropped
				if c.lanes != nil && c.lanes.matches(c.subtree) {
					bitmaps, unpositioned := c.lanes.bitmaps(*c.subtree.RootHash())
					chunks[i].bitmaps = &bitmaps
					chunks[i].unpositioned = unpositioned
				}

				chunks[i].lanes = nil
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	// Install the open subtree as the new currentSubtree. If every chunk
	// completed (the kept-count was an exact multiple of leafCount minus the
	// first chunk's free slots), allocate a fresh empty subtree so the
	// post-moveForward code path always has somewhere to add new tx. Done
	// before the side-effect pass, so a failure part-way through it cannot
	// leave currentSubtree pointing at a subtree already appended to
	// chainedSubtrees: the deferred drain after a block has no rollback.
	if fullCount < len(chunks) {
		stp.currentSubtree.Store(chunks[fullCount].subtree)
		openInstalled = fullCount

		if chunks[fullCount].lanes != nil {
			stp.laneFill = *chunks[fullCount].lanes
		}
	} else {
		newST, err := stp.newSubtree(leafCount)
		if err != nil {
			return errors.NewProcessingError("[parallelBuildRemainderSubtrees] error allocating trailing open subtree", err)
		}
		stp.currentSubtree.Store(newST)
	}

	// Sequential side-effect pass, one per completed subtree, in input order.
	// Mirrors processCompleteSubtree minus the inline newSubtree allocation
	// (already done above when the chunk was created) and minus the inline
	// stp.currentSubtree.Store flip (deferred to a single Store at the end).
	for i := 0; i < fullCount; i++ {
		oldSubtree := chunks[i].subtree
		oldSubtreeHash := oldSubtree.RootHash()

		// the subtree's lane bitmaps are kept before it is chained and sent to storage; a chunk
		// without them built has them built from the pool
		if stp.keepsLaneBitmaps() {
			if chunks[i].bitmaps != nil {
				stp.laneKeeper.KeepLaneBitmaps(*chunks[i].bitmaps, chunks[i].unpositioned)
				chunks[i].bitmaps = nil
			} else {
				stp.keepLaneBitmapsFromPool(oldSubtree)
			}
		}

		if !skipNotification {
			stp.logger.Debugf("[%s] append subtree", oldSubtreeHash.String())
		}

		actualNodeCount := len(oldSubtree.Nodes)
		if actualNodeCount > 0 && !stp.blockMaxSizeResizedInBlock {
			stp.subtreeNodeCounts.Value = actualNodeCount
			stp.subtreeNodeCounts = stp.subtreeNodeCounts.Next()
		}

		chainedIdx := len(stp.chainedSubtrees)
		stp.chainedSubtrees = append(stp.chainedSubtrees, oldSubtree)
		stp.chainedSubtreeCount.Add(1)
		stp.chainedSubtreesTotalSize.Add(oldSubtree.SizeInBytes)
		chainedChunks = i + 1

		if stp.diskTxMap != nil {
			stp.diskTxMap.recordErr(stp.diskTxMap.UpdateSubtreeIndexBatch(oldSubtree.Nodes, int16(chainedIdx+1)))
		}

		stp.subtreesInBlock++

		// Buffer the error channel (size 1) so the storage worker can always report its result
		// without blocking, even if the drain goroutine below has returned on shutdown.
		errCh := make(chan error, 1)

		req := NewSubtreeRequest{
			Subtree:           oldSubtree,
			ParentTxMap:       stp.currentTxMap,
			superseded:        stp.supersedeToken(),
			DeletedTxs:        stp.deletedTxs,
			SkipNotification:  skipNotification,
			ErrChan:           errCh,
			OnStorageComplete: func() { stp.cleanupDeletedTxs(oldSubtree) },
			Release:           stp.pinForStorage(oldSubtree),
		}

		// Respect context cancellation while sending: a full newSubtreeChan buffer during a large
		// reorg must not block this goroutine forever if the consumer has been cancelled.
		if err := stp.sendNewSubtree(ctx, req); err != nil {
			req.Done()

			return errors.NewProcessingError("[%s] cancelled while sending subtree to newSubtreeChan", oldSubtreeHash.String(), err)
		}

		go func(hash *chainhash.Hash) {
			select {
			case err := <-errCh:
				if err != nil {
					stp.logger.Errorf("[%s] error sending subtree to newSubtreeChan: %v", hash.String(), err)
				}
			case <-ctx.Done():
			}
		}(oldSubtreeHash)

		if !skipNotification {
			stp.resetAnnouncementTicker()
		}

		stp.updatePrecomputedMiningData()
	}

	return nil
}

// parallelGetAndSetIfNotExists processes nodes in parallel, performing Get from currentTxMap
// and SetIfNotExists on stp.currentTxMap. The wasInserted slice indicates which nodes
// were successfully inserted (not duplicates, not in removeMap, not coinbase placeholder).
//
// Parameters:
//   - nodes: Slice of nodes to process
//   - currentTxMap: Source map for parent data (read-only)
//   - removeMapLength: Cached length of removeMap (0 if empty)
//   - concurrencyLimit: Maximum number of concurrent goroutines
//   - wasInserted: Output slice (must be pre-allocated with len(nodes)) marking successful insertions
//
// Returns:
//   - error: First error encountered (if any), otherwise nil
func (stp *SubtreeProcessor) parallelGetAndSetIfNotExists(
	nodes []subtreepkg.Node,
	currentTxMap TxInpointsMap,
	removeMapLength int,
	concurrencyLimit int,
	wasInserted []bool,
) error {
	return stp.parallelGetAndSetIfNotExistsAt(nodes, currentTxMap, removeMapLength, concurrencyLimit, wasInserted, nil)
}

// parallelGetAndSetIfNotExistsAt is parallelGetAndSetIfNotExists that also sets positions[i] to
// the lane position (util/lane) it copies with each node it inserts, 0 for none, so a caller that
// records positions needs no pool read. A nil positions reads none; otherwise it has len(nodes).
func (stp *SubtreeProcessor) parallelGetAndSetIfNotExistsAt(
	nodes []subtreepkg.Node,
	currentTxMap TxInpointsMap,
	removeMapLength int,
	concurrencyLimit int,
	wasInserted []bool,
	positions []uint64,
) error {
	if len(nodes) == 0 {
		return nil
	}

	// Fast path: write target is the in-memory SplitTxInpointsMap. Use
	// bucket-affinity sharding so every destination bucket is touched by at
	// most one worker, eliminating cross-worker mutex contention on the
	// underlying per-bucket SyncedMap. Profiling showed that contention
	// previously cost ~17 % of every SetIfNotExists call.
	if splitMap, ok := stp.currentTxMap.(*SplitTxInpointsMap); ok {
		return stp.bucketShardedGetAndSetIfNotExists(splitMap, nodes, currentTxMap, removeMapLength, concurrencyLimit, wasInserted, positions)
	}

	// Fallback (e.g. DiskTxMap path): original per-node parallel scheme.
	return stp.legacyParallelGetAndSetIfNotExists(nodes, currentTxMap, removeMapLength, concurrencyLimit, wasInserted, positions)
}

// bucketShardedGetAndSetIfNotExists partitions nodes by destination bucket and
// dispatches one worker per non-empty bucket (subject to concurrencyLimit).
// Because each bucket has exactly one writer, the per-bucket RWMutex in the
// underlying SyncedMap is never contended across workers.
func (stp *SubtreeProcessor) bucketShardedGetAndSetIfNotExists(
	splitMap *SplitTxInpointsMap,
	nodes []subtreepkg.Node,
	currentTxMap TxInpointsMap,
	removeMapLength int,
	concurrencyLimit int,
	wasInserted []bool,
	outPositions []uint64,
) error {
	nrOfBuckets := splitMap.Buckets()

	// Phase 1 (sequential pre-filter): handle coinbase placeholder + removeMap
	// skips in a single pass. Cheap relative to the rest of the work.
	keep := make([]bool, len(nodes))
	bucket := make([]uint16, len(nodes))
	kept := 0

	for i := range nodes {
		hash := nodes[i].Hash

		if hash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
			wasInserted[i] = false
			continue
		}

		if removeMapLength > 0 && stp.removeMap.Exists(hash) {
			if err := stp.removeMap.Delete(hash); err != nil {
				stp.logger.Errorf("error removing tx from remove map: %s", err.Error())
			}

			wasInserted[i] = false

			continue
		}

		keep[i] = true
		bucket[i] = splitMap.BucketFor(hash)
		kept++
	}

	if kept == 0 {
		return nil
	}

	// Phase 2 (sequential bucket-partition): allocate per-bucket index slices
	// and place each kept node's original index in its bucket. Counting first
	// avoids slice growth during fill.
	counts := make([]int, nrOfBuckets)
	for i := range nodes {
		if keep[i] {
			counts[bucket[i]]++
		}
	}

	perBucket := make([][]int, nrOfBuckets)
	for b, c := range counts {
		if c > 0 {
			perBucket[b] = make([]int, 0, c)
		}
	}

	for i := range nodes {
		if keep[i] {
			perBucket[bucket[i]] = append(perBucket[bucket[i]], i)
		}
	}

	// Phase 3 (parallel per-bucket): each goroutine owns one bucket end-to-end:
	// gather parents from the old map, bulk-insert into the new map. No two
	// goroutines ever touch the same destination bucket.
	g, _ := errgroup.WithContext(context.Background())
	util.SafeSetLimit(stp.logger, g, concurrencyLimit)

	for b := uint16(0); b < nrOfBuckets; b++ {
		indices := perBucket[b]
		if len(indices) == 0 {
			continue
		}

		bucketIdx := b

		g.Go(func() error {
			// Between two in-memory maps the stored records are copied as they
			// are, instead of decoded by Get and encoded again by the insert.
			if srcSplit, ok := currentTxMap.(*SplitTxInpointsMap); ok {
				hashes := make([]chainhash.Hash, len(indices))
				for j, origIdx := range indices {
					hashes[j] = nodes[origIdx].Hash
				}

				moved := make([]bool, len(indices))

				// each position goes straight to its node's slot in outPositions
				if missing := splitMap.MoveBucketFromAt(srcSplit, bucketIdx, hashes, moved, outPositions, indices); missing >= 0 {
					return errors.NewProcessingError("node %s not found in currentTxMap", hashes[missing].String())
				}

				for j, origIdx := range indices {
					wasInserted[origIdx] = moved[j]
				}

				return nil
			}

			keys := make([]chainhash.Hash, len(indices))
			vals := make([]*subtreepkg.TxInpoints, len(indices))

			// The lane positions go with the inpoints at utxostore_laneMigration shadow and lanes.
			var positions []lane.TxPositions
			if stp.keepsLanePositions() {
				positions = make([]lane.TxPositions, len(indices))
			}

			for j, origIdx := range indices {
				hash := nodes[origIdx].Hash

				parents, found := currentTxMap.Get(hash)
				if !found {
					return errors.NewProcessingError("node %s not found in currentTxMap", hash.String())
				}

				keys[j] = hash
				vals[j] = parents

				if positions != nil {
					positions[j] = currentTxMap.Positions(hash)
				}
			}

			results := splitMap.PutMultiBucketTxInpointsAt(bucketIdx, keys, vals, positions)

			for j, origIdx := range indices {
				wasInserted[origIdx] = results[j]

				if outPositions != nil && positions != nil {
					outPositions[origIdx] = positions[j].Own
				}
			}

			return nil
		})
	}

	return g.Wait()
}

// legacyParallelGetAndSetIfNotExists is the original per-node parallel scheme,
// retained for the DiskTxMap path where bucket-affinity sharding is not
// available.
func (stp *SubtreeProcessor) legacyParallelGetAndSetIfNotExists(
	nodes []subtreepkg.Node,
	currentTxMap TxInpointsMap,
	removeMapLength int,
	concurrencyLimit int,
	wasInserted []bool,
	outPositions []uint64,
) error {
	batchSize := (len(nodes) + concurrencyLimit - 1) / concurrencyLimit
	if batchSize < 1 {
		batchSize = 1
	}

	// Between two disk maps the stored bytes are copied as they are, in one
	// grouped MoveFrom per worker, instead of decoded by Get and re-encoded by
	// SetIfNotExists per node.
	srcDisk, _ := currentTxMap.(*DiskTxMap)
	dstDisk, _ := stp.currentTxMap.(*DiskTxMap)

	g, _ := errgroup.WithContext(context.Background())

	for i := 0; i < len(nodes); i += batchSize {
		start := i
		end := i + batchSize
		if end > len(nodes) {
			end = len(nodes)
		}

		g.Go(func() error {
			var (
				moveHashes []chainhash.Hash
				moveIdxs   []int
			)

			if srcDisk != nil && dstDisk != nil {
				moveHashes = make([]chainhash.Hash, 0, end-start)
				moveIdxs = make([]int, 0, end-start)
			}

			for idx := start; idx < end; idx++ {
				node := nodes[idx]

				if node.Hash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
					wasInserted[idx] = false
					continue
				}

				if removeMapLength > 0 && stp.removeMap.Exists(node.Hash) {
					if err := stp.removeMap.Delete(node.Hash); err != nil {
						stp.logger.Errorf("error removing tx from remove map: %s", err.Error())
					}

					wasInserted[idx] = false

					continue
				}

				if srcDisk != nil && dstDisk != nil {
					// Moved below in one grouped pass.
					moveHashes = append(moveHashes, node.Hash)
					moveIdxs = append(moveIdxs, idx)

					continue
				}

				nodeParents, found := currentTxMap.Get(node.Hash)
				if !found {
					return errors.NewProcessingError("node %s not found in currentTxMap", node.Hash.String())
				}

				// The lane positions go with the inpoints at utxostore_laneMigration shadow and lanes.
				position := stp.lanePositionsIn(currentTxMap, node.Hash)

				_, wasSet := stp.currentTxMap.SetIfNotExistsAt(node.Hash, nodeParents, position)
				wasInserted[idx] = wasSet

				if outPositions != nil {
					outPositions[idx] = position.Own
				}

				if !wasSet {
					stp.logger.Debugf("duplicate transaction ignored: %s", node.Hash.String())
				}
			}

			if len(moveHashes) == 0 {
				return nil
			}

			moved := make([]bool, len(moveHashes))

			// each position goes straight to its node's slot in outPositions
			if missing, moveErr := dstDisk.MoveFromAt(srcDisk, moveHashes, moved, outPositions, moveIdxs); missing >= 0 {
				if moveErr != nil {
					return errors.NewProcessingError("error reading node %s from currentTxMap", moveHashes[missing].String(), moveErr)
				}

				return errors.NewProcessingError("node %s not found in currentTxMap", moveHashes[missing].String())
			}

			for j, idx := range moveIdxs {
				wasInserted[idx] = moved[j]

				if !moved[j] {
					stp.logger.Debugf("duplicate transaction ignored: %s", moveHashes[j].String())
				}
			}

			return nil
		})
	}

	return g.Wait()
}

// CreateTransactionMap creates a map of transactions from the provided subtrees.
//
// Parameters:
//   - ctx: Context for cancellation
//   - blockSubtreesMap: Map of subtree hashes to their indices
//   - totalSubtreesInBlock: Total number of subtrees in the block
//   - estimatedTxCount: Estimated transaction count from block (0 if unknown)
//
// Returns:
//   - util.TxMap: Created transaction map
//   - error: Any error encountered during map creation
func (stp *SubtreeProcessor) CreateTransactionMap(ctx context.Context, blockSubtreesMap map[chainhash.Hash]int, totalSubtreesInBlock int, estimatedTxCount uint64) (*SortedHashSet, []chainhash.Hash, error) {
	return stp.createTransactionMap(ctx, blockSubtreesMap, totalSubtreesInBlock, estimatedTxCount, txMapBuild{})
}

// txMapBuild changes how createTransactionMap builds. The zero value is CreateTransactionMap.
type txMapBuild struct {
	// workers bounds the readers, the inserters and the freeze, when it is above zero
	workers int
	// verifyToCheck recomputes the root of every subtree read from the to-check state
	verifyToCheck bool
}

func (stp *SubtreeProcessor) createTransactionMap(ctx context.Context, blockSubtreesMap map[chainhash.Hash]int, totalSubtreesInBlock int, estimatedTxCount uint64, build txMapBuild) (*SortedHashSet, []chainhash.Hash, error) {
	startTime := time.Now()

	prometheusSubtreeProcessorCreateTransactionMap.Inc()

	concurrentSubtreeReads := stp.settings.BlockAssembly.SubtreeProcessorConcurrentReads
	workers := runtime.GOMAXPROCS(0)

	if build.workers > 0 {
		concurrentSubtreeReads = min(concurrentSubtreeReads, build.workers)
		workers = build.workers
	}

	// Log memory stats before allocation if debug logging is enabled
	var memStatsBefore runtime.MemStats
	if stp.logger.LogLevel() <= 0 { // 0 is DEBUG level
		runtime.ReadMemStats(&memStatsBefore)
		stp.logger.Debugf("Memory before CreateTransactionMap: Alloc=%d MB, TotalAlloc=%d MB, Sys=%d MB",
			memStatsBefore.Alloc/(1024*1024), memStatsBefore.TotalAlloc/(1024*1024), memStatsBefore.Sys/(1024*1024))
	}

	stp.logger.Infof("CreateTransactionMap with %d subtrees, concurrency %d, estimated tx count %d",
		len(blockSubtreesMap), concurrentSubtreeReads, estimatedTxCount)

	// Calculate map size based on actual transaction count if available, otherwise use estimation
	var mapSize int
	if estimatedTxCount > 0 {
		// Add 10% buffer for hash collisions and growth
		mapSize = int(float64(estimatedTxCount) * 1.1)
	} else {
		// Fallback to old calculation but with more reasonable estimate
		// Average transactions per subtree is typically lower than max capacity
		avgTxPerSubtree := int(stp.currentItemsPerFile.Load()) * 3 / 4 // Assume 75% fill rate
		mapSize = len(blockSubtreesMap) * avgTxPerSubtree
	}

	// The set is built per block and frozen: its sorted layout needs every hash before
	// it can be laid out, so there is nothing to clear and reuse. The partition count
	// only follows mapSize; a wrong estimate costs speed, never correctness.
	transactionMap := NewSortedHashSet(mapSize)

	conflictingNodesPerSubtree := make([][]chainhash.Hash, totalSubtreesInBlock)

	// Single-writer-per-partition insert pipeline: the subtree goroutines below
	// only deserialize and submit; each partition is written by exactly one
	// inserter worker, so the per-partition mutex is never contended (the old
	// shape — every subtree goroutine spawning one goroutine per bucket —
	// serialized on the 1024 bucket mutexes and plateaued at ~15M inserts/s
	// on a 192-core node).
	// GOMAXPROCS(0), not NumCPU(): the inserter workers are CPU-bound, so size
	// the pool to runnable parallelism. Under a cgroup CPU quota (the normal
	// container/k8s deployment) NumCPU() reports host cores and would
	// oversubscribe. Matches map.go and the errgroup limit at line ~2292.
	inserter := newBucketInserter(ctx, transactionMap, workers)

	// the group's context ends with g.Wait: the caller's is the one that says the build was cancelled
	callerCtx := ctx

	g, ctx := errgroup.WithContext(ctx)
	util.SafeSetLimit(stp.logger, g, concurrentSubtreeReads)

	// get all the subtrees from the block that we have not yet cleaned out
	for subtreeHash, subtreeIdx := range blockSubtreesMap {
		st := subtreeHash

		g.Go(func() error {
			stp.logger.Debugf("getting subtree: %s", st.String())

			subtreeReader, err := stp.subtreeStore.GetIoReader(ctx, st[:], fileformat.FileTypeSubtree)
			if err != nil {
				subtreeReader, err = stp.subtreeStore.GetIoReader(ctx, st[:], fileformat.FileTypeSubtreeToCheck)
				if err != nil {
					return errors.NewServiceError("error getting subtree: %s", st.String(), err)
				}

				// A subtree in the subtree store was root-checked before subtree validation wrote it
				// there. One still to check was not, and its leaves are what the set is built from.
				if build.verifyToCheck {
					if subtreeReader, err = verifyToCheckSubtree(subtreeReader, st, stp.settings.SubtreeValidation.MaxIncomingSubtreeBytes); err != nil {
						return err
					}
				}
			}

			defer func() {
				_ = subtreeReader.Close()
			}()

			// Calculate expected bucket size with better distribution
			nBuckets := transactionMap.Partitions()

			// Estimate per-bucket fill from the block-level hint so we only
			// pre-allocate when the amortized cost is worth paying. The old
			// unconditional `make([]chainhash.Hash, 0, 512)` per bucket cost
			// 16 MiB per subtree (1024 buckets × 512 × 32 B) — almost entirely
			// wasted on early-mainnet legacy catchup where each block has
			// 1–2 transactions and 99.9% of buckets stay empty.
			expectedPerBucket := 0
			if estimatedTxCount > 0 && totalSubtreesInBlock > 0 {
				expectedPerSubtree := (int(estimatedTxCount) + totalSubtreesInBlock - 1) / totalSubtreesInBlock
				expectedPerBucket = expectedPerSubtree / nBuckets
			}

			txHashBuckets := make(map[uint16][]chainhash.Hash, nBuckets)
			if expectedPerBucket > 4 {
				// Big-block path: buckets will be meaningfully filled, so
				// pre-allocate exact size and skip the append-grow doublings.
				for i := 0; i < nBuckets; i++ {
					txHashBuckets[uint16(i)] = make([]chainhash.Hash, 0, expectedPerBucket)
				}
			}
			// else: leave map empty. append-to-nil-slice in the deserializer
			// handles per-bucket lazy creation. Saves 16 MiB / subtree on
			// the small-block legacy-catchup hot path; for any block with
			// >~4k txs the predicate above kicks back in.

			conflictingNodes := make([]chainhash.Hash, 0, 32)

			// read leaves
			if err = deserializeHashesIntoBuckets(
				subtreeReader,
				func(h chainhash.Hash) uint16 { return uint16(transactionMap.Partition(h)) }, //nolint:gosec // at most 65536 partitions
				stp.settings.SubtreeValidation.MaxIncomingSubtreeBytes,
				&txHashBuckets,
				&conflictingNodes,
			); err != nil {
				return errors.NewProcessingError("error deserializing subtree: %s", st.String(), err)
			}

			if err = inserter.submit(txHashBuckets); err != nil {
				return errors.NewProcessingError("error submitting hashes to transaction map inserter", err)
			}

			conflictingNodesPerSubtree[subtreeIdx] = conflictingNodes

			return nil
		})
	}

	// closeAndWait must run even when g.Wait() errors: the inserter workers
	// hold open channels and must be joined before the pooled map is reused.
	// All submitters have returned once g.Wait() returns, so closing is safe.
	err := g.Wait()
	insertErr := inserter.closeAndWait()

	if err != nil {
		return nil, nil, errors.NewProcessingError("error getting subtrees", err)
	}

	if insertErr != nil {
		return nil, nil, errors.NewProcessingError("error putting hashes into transaction map", insertErr)
	}

	// a cancelled build, a fork's that a reorg waits for, ends before the freeze, which takes seconds on a large set
	if err = callerCtx.Err(); err != nil {
		return nil, nil, errors.NewProcessingError("transaction map build cancelled", err)
	}

	// The set is fully built and has no further writers: freeze it, which lays
	// the hashes out sorted for the ~hundreds of millions of Exists probes in
	// processRemainderTxHashes and dequeueDuringBlockMovement.
	if err = transactionMap.FreezeContext(callerCtx, workers); err != nil {
		return nil, nil, errors.NewProcessingError("error freezing transaction map", err)
	}

	conflictingNodesPerSubtreeCount := 0
	for _, subtreeConflictingNodes := range conflictingNodesPerSubtree {
		conflictingNodesPerSubtreeCount += len(subtreeConflictingNodes)
	}

	conflictingNodes := make([]chainhash.Hash, 0, conflictingNodesPerSubtreeCount)

	for _, subtreeConflictingNodes := range conflictingNodesPerSubtree {
		if subtreeConflictingNodes != nil {
			conflictingNodes = append(conflictingNodes, subtreeConflictingNodes...)
		}
	}

	stp.logger.Infof("CreateTransactionMap with %d subtrees DONE, map has %d entries", len(blockSubtreesMap), transactionMap.Length())

	// Log memory stats after allocation if debug logging is enabled
	if stp.logger.LogLevel() <= 0 { // 0 is DEBUG level
		var memStatsAfter runtime.MemStats
		runtime.ReadMemStats(&memStatsAfter)
		memDelta := memStatsAfter.Alloc - memStatsBefore.Alloc
		stp.logger.Debugf("Memory after CreateTransactionMap: Alloc=%d MB (delta=%d MB), TotalAlloc=%d MB, Sys=%d MB",
			memStatsAfter.Alloc/(1024*1024), memDelta/(1024*1024),
			memStatsAfter.TotalAlloc/(1024*1024), memStatsAfter.Sys/(1024*1024))
	}

	prometheusSubtreeProcessorCreateTransactionMapDuration.Observe(float64(time.Since(startTime).Microseconds()) / 1_000_000)

	return transactionMap, conflictingNodes, nil
}

// verifyToCheckSubtree reads a subtree body, recomputes its merkle root from the leaves and returns the
// body again if the root is the key's and the root at the head of the file is too. The head alone is
// not enough: it is the claim, and a changed leaf would leave it as it is. It closes reader.
func verifyToCheckSubtree(reader io.ReadCloser, key chainhash.Hash, maxBytes int64) (io.ReadCloser, error) {
	defer func() { _ = reader.Close() }()

	data, err := io.ReadAll(io.LimitReader(reader, maxBytes+1))
	if err != nil {
		return nil, errors.NewProcessingError("error reading subtree %s", key.String(), err)
	}

	if int64(len(data)) > maxBytes {
		return nil, errors.NewProcessingError("subtree %s is larger than %d bytes", key.String(), maxBytes)
	}

	subtree := &subtreepkg.Subtree{}
	if err = subtree.DeserializeFromReader(bytes.NewReader(data)); err != nil {
		return nil, errors.NewProcessingError("error deserializing subtree %s", key.String(), err)
	}

	if err = model.ValidateSubtreeNodesMatchKeySerial(subtree, &key); err != nil {
		return nil, err
	}

	return io.NopCloser(bytes.NewReader(data)), nil
}

// keepLaneBitmapsWithSubtree extends subtree subtreeHash's lane bitmaps file to delete-at height dah,
// the height its rewritten subtree file was just given, at utxostore_laneMigration shadow and later,
// so the file is kept as long as the subtree file. It never shortens a later deletion or ends a
// permanent file's permanence. A subtree without the file is passed over. At lanes its lane positions
// and meta files, which a reorg reads, are extended the same way.
func (stp *SubtreeProcessor) keepLaneBitmapsWithSubtree(ctx context.Context, subtreeHash *chainhash.Hash, dah uint32) error {
	if stp.settings == nil || !stp.settings.UtxoStore.LaneMigration.Stamps() {
		return nil
	}

	err := stp.subtreeStore.SetDAH(ctx, subtreeHash[:], fileformat.FileTypeSubtreeLaneBitmaps, dah, options.WithExtendOnly())
	if err != nil && !errors.Is(err, errors.ErrNotFound) {
		return errors.NewServiceError("error extending the lane bitmaps of subtree %s to height %d", subtreeHash.String(), dah, err)
	}

	if !stp.settings.UtxoStore.LaneMigration.StoresReorgFiles() {
		return nil
	}

	for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtreeLanePositions, fileformat.FileTypeSubtreeMeta} {
		err = stp.subtreeStore.SetDAH(ctx, subtreeHash[:], fileType, dah, options.WithExtendOnly())
		if err != nil && !errors.Is(err, errors.ErrNotFound) {
			return errors.NewServiceError("error extending the %s file of subtree %s to height %d", fileType.String(), subtreeHash.String(), dah, err)
		}
	}

	return nil
}

// keepLaneProofWithSubtree extends block blockHash's proof file to delete-at height dah, the height
// one of its rewritten subtree files was just given, at utxostore_laneMigration shadow and later, as
// keepLaneBitmapsWithSubtree does for the subtree's lane bitmaps file. A block without the file is
// passed over.
func (stp *SubtreeProcessor) keepLaneProofWithSubtree(ctx context.Context, blockHash *chainhash.Hash, dah uint32) error {
	if stp.settings == nil || !stp.settings.UtxoStore.LaneMigration.Stamps() {
		return nil
	}

	err := stp.subtreeStore.SetDAH(ctx, blockHash[:], fileformat.FileTypeLaneProof, dah, options.WithExtendOnly())
	if err != nil && !errors.Is(err, errors.ErrNotFound) {
		return errors.NewServiceError("error extending the proof file of block %s to height %d", blockHash.String(), dah, err)
	}

	return nil
}

func (stp *SubtreeProcessor) markConflictingTxsInSubtrees(ctx context.Context, losingTxHashesMap txmap.TxMap) error {
	if losingTxHashesMap == nil || losingTxHashesMap.Length() == 0 {
		return nil
	}

	blockIdsMap, err := stp.getBLockIDsMap(ctx, losingTxHashesMap)
	if err != nil {
		return err
	}

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(stp.logger, g, stp.settings.BlockAssembly.MoveBackBlockConcurrency)

	// mark all the losing txs in the subtrees in the blocks they were mined into as conflicting
	for blockID, txHashes := range blockIdsMap {
		// get the block
		block, err := stp.blockchainClient.GetBlockByID(ctx, uint64(blockID))
		if err != nil {
			return errors.NewServiceError("error getting block %d", blockID)
		}

		// get the subtrees
		for _, subtreeHash := range block.Subtrees {
			subtreeHash := subtreeHash

			g.Go(func() error {
				subtree, conflictingTransactionsMap, err := stp.getSubtreeAndConflictingTransactionsMap(ctx, subtreeHash, txHashes)
				if err != nil {
					return err
				}

				// if we marked at least 1 node as conflicting, we should save the subtree again
				if len(conflictingTransactionsMap) > 0 {
					// create a slice of the conflicting nodes
					conflictingNodes := make([]chainhash.Hash, 0, len(conflictingTransactionsMap))
					for txHash := range conflictingTransactionsMap {
						conflictingNodes = append(conflictingNodes, txHash)
					}

					// sort the conflicting nodes by their index in the subtree
					slices.SortFunc(conflictingNodes, func(i, j chainhash.Hash) int {
						return conflictingTransactionsMap[i] - conflictingTransactionsMap[j]
					})

					// mark the transaction as conflicting in order of idx
					for _, txHash := range conflictingNodes {
						if err = subtree.AddConflictingNode(txHash); err != nil {
							return errors.NewProcessingError("error adding conflicting node %s to subtree %s", txHash.String(), subtreeHash.String(), err)
						}
					}

					subtreeBytes, err := subtree.Serialize()
					if err != nil {
						return errors.NewProcessingError("error serializing subtree %s", subtreeHash.String(), err)
					}

					dah := stp.utxoStore.GetBlockHeight() + stp.settings.GlobalBlockHeightRetention

					// The lane bitmaps file and the block's proof file are extended first, so a stop before the
					// subtree file's write leaves them kept longer than the subtree file, never shorter.
					if err = stp.keepLaneBitmapsWithSubtree(gCtx, subtreeHash, dah); err != nil {
						return err
					}

					if err = stp.keepLaneProofWithSubtree(gCtx, block.Hash(), dah); err != nil {
						return err
					}

					if err = stp.subtreeStore.Set(gCtx,
						subtreeHash[:],
						fileformat.FileTypeSubtree,
						subtreeBytes,
						options.WithAllowOverwrite(true),
						options.WithDeleteAt(dah),
					); err != nil {
						return errors.NewServiceError("error saving subtree %s", subtreeHash.String(), err)
					}
				}

				return nil
			})
		}
	}

	if err = g.Wait(); err != nil {
		return errors.NewProcessingError("error marking conflicting txs in subtrees", err)
	}

	return nil
}

func (stp *SubtreeProcessor) getSubtreeAndConflictingTransactionsMap(ctx context.Context, subtreeHash *chainhash.Hash, txHashes []chainhash.Hash) (*subtreepkg.Subtree, map[chainhash.Hash]int, error) {
	subtreeReader, err := stp.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
	if err != nil {
		subtreeReader, err = stp.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
		if err != nil {
			return nil, nil, errors.NewServiceError("error getting subtree %s", subtreeHash.String())
		}
	}

	defer func() {
		_ = subtreeReader.Close()
	}()

	subtree := &subtreepkg.Subtree{}
	if err = subtree.DeserializeFromReader(subtreeReader); err != nil {
		return nil, nil, errors.NewProcessingError("error deserializing subtree %s", subtreeHash.String(), err)
	}

	conflictingTransactionsMap := make(map[chainhash.Hash]int, len(txHashes))

	for _, txHash := range txHashes {
		idx := subtree.NodeIndex(txHash)
		if idx >= 0 {
			conflictingTransactionsMap[txHash] = idx
		}
	}

	return subtree, conflictingTransactionsMap, nil
}

func (stp *SubtreeProcessor) getBLockIDsMap(ctx context.Context, losingTxHashesMap txmap.TxMap) (map[uint32][]chainhash.Hash, error) {
	byLanes := stp.settings != nil && stp.settings.UtxoStore.LaneMigration.StopsMinedWrites()

	// get all the blocks these transactions were mined into
	blockIdsMap := make(map[uint32][]chainhash.Hash)
	blockIdsMapMu := sync.Mutex{}

	// At lanes, each loser's own lane position, for the fork chains the main index may not hold.
	var (
		lanePositions []uint64
		laneLosers    []chainhash.Hash
	)

	g, gCtx := errgroup.WithContext(ctx)

	for _, txHash := range losingTxHashesMap.Keys() {
		txHash := txHash

		g.Go(func() error {
			read := []fields.FieldName{fields.BlockIDs}
			if byLanes {
				read = append(read, fields.LanePosition)
			}

			txMeta, err := stp.utxoStore.Get(gCtx, &txHash, read...)
			if err != nil {
				return errors.NewServiceError("error getting utxos for tx %s", txHash.String())
			}

			blockIDs := txMeta.BlockIDs

			if byLanes {
				// At lanes the mined write has stopped: the blocks whose rows took the loser's own lane
				// position, on any chain, join the ones its record still lists from before the switch.
				taking, unjudged := lanereader.Current().BlocksTaking(txMeta.LanePosition)
				if unjudged != "" {
					return errors.NewServiceError("the lane index cannot list the blocks that mined conflicting tx %s (%s)", txHash.String(), unjudged)
				}

				blockIDs = unionBlockIDs(blockIDs, taking)
			}

			blockIdsMapMu.Lock()

			if byLanes {
				lanePositions = append(lanePositions, txMeta.LanePosition)
				laneLosers = append(laneLosers, txHash)
			}

			for _, blockID := range blockIDs {
				if _, ok := blockIdsMap[blockID]; !ok {
					blockIdsMap[blockID] = make([]chainhash.Hash, 0, 1024)
				}

				blockIdsMap[blockID] = append(blockIdsMap[blockID], txHash)
			}

			blockIdsMapMu.Unlock()

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, errors.NewProcessingError("error getting mined blocks for conflicting txs", err)
	}

	if len(lanePositions) > 0 {
		if err := stp.addForkTakers(ctx, blockIdsMap, laneLosers, lanePositions); err != nil {
			return nil, errors.NewProcessingError("error getting mined blocks for conflicting txs", err)
		}
	}

	return blockIdsMap, nil
}

// addForkTakers adds, at lanes, the block of the best chain and of each recent fork whose row took a
// loser's lane position: a record lists every block whose mined write ran, fork blocks included, and
// the main index may not hold a fork, nor a best block its follower has not reached. A fork whose tip
// is below the newest folded block is not asked. A fork's floor that settles a loser the main chain did
// not mine cannot name its block, so it fails the listing.
func (stp *SubtreeProcessor) addForkTakers(ctx context.Context, blockIdsMap map[uint32][]chainhash.Hash, losers []chainhash.Hash, positions []uint64) error {
	reader := lanereader.Current()

	snap := reader.Snapshot()
	if snap == nil {
		return errors.NewServiceError("the lane index is not ready to list the fork blocks that mined conflicting txs")
	}

	tips, err := stp.blockchainClient.GetChainTips(ctx)
	if err != nil {
		return errors.NewServiceError("error getting chain tips", err)
	}

	lister := newBlockLosers(blockIdsMap)

	for _, tip := range tips {
		if (tip.Status != "active" && tip.Status != "valid-fork") || tip.Height <= snap.AnchorHeight() {
			continue
		}

		tipHash, err := chainhash.NewHashFromStr(tip.Hash)
		if err != nil {
			return errors.NewProcessingError("chain tip %s is not a hash", tip.Hash, err)
		}

		for i, p := range reader.PlaceAllOnChain(ctx, *tipHash, positions) {
			switch {
			case p.Unjudged != "":
				return errors.NewServiceError("the lane index cannot say whether fork %s mined conflicting tx %s (%s)", tip.Hash, losers[i].String(), p.Unjudged)
			case p.Mined && p.BlockID == 0 && tip.Status != "active" && !reader.PlaceOnMain(positions[i]).Mined:
				return errors.NewServiceError("fork %s settled conflicting tx %s below its floor, where no block is named", tip.Hash, losers[i].String())
			case p.Mined && p.BlockID != 0:
				lister.add(p.BlockID, losers[i])
			}
		}
	}

	return nil
}

// blockLosers adds losers to a block's slice of byBlock once each. listed holds, per block, the losers
// its slice already lists, built on first use, so an add costs one map lookup rather than a scan.
type blockLosers struct {
	byBlock map[uint32][]chainhash.Hash
	listed  map[uint32]map[chainhash.Hash]struct{}
}

func newBlockLosers(byBlock map[uint32][]chainhash.Hash) *blockLosers {
	return &blockLosers{byBlock: byBlock, listed: map[uint32]map[chainhash.Hash]struct{}{}}
}

// add appends tx to blockID's slice unless the slice already lists it.
func (b *blockLosers) add(blockID uint32, tx chainhash.Hash) {
	set, ok := b.listed[blockID]
	if !ok {
		set = make(map[chainhash.Hash]struct{}, len(b.byBlock[blockID])+1)
		for _, h := range b.byBlock[blockID] {
			set[h] = struct{}{}
		}

		b.listed[blockID] = set
	}

	if _, ok = set[tx]; ok {
		return
	}

	set[tx] = struct{}{}
	b.byBlock[blockID] = append(b.byBlock[blockID], tx)
}

// unionBlockIDs is listed followed by each ID of more that listed does not hold.
func unionBlockIDs(listed, more []uint32) []uint32 {
	out := listed

	for _, id := range more {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}

	return out
}

// On-disk subtree layout, replicated here so reads stay independent of the
// writer's struct definitions:
//
//	[ 48-byte file header ]
//	[ 8-byte little-endian leaf count          ]   numLeaves
//	[ numLeaves * 48-byte leaf records         ]   (32-byte hash + 8B fee + 8B size)
//	[ 8-byte little-endian conflicting count   ]   numConflicting
//	[ numConflicting * 32-byte conflicting hashes ]
const (
	subtreeHeaderBytes        = 48
	subtreeLeafBytes          = 48
	subtreeHashBytes          = 32
	subtreeCountFieldBytes    = 8
	subtreeHeaderAndCountSize = subtreeHeaderBytes + subtreeCountFieldBytes
)

// leafDataPool reuses the leaf-data scratch slice across DeserializeHashes...
// calls. The pool's New is intentionally nil — first use allocates at the
// exact size requested (so we don't waste maxLeafDataBytes when subtrees
// are smaller), and the high-water-mark grows naturally as larger subtrees
// arrive. Steady-state memory is bounded by
//
//	concurrent_callers * max_observed_subtree_leaf_bytes
//
// where the second factor is itself bounded by the caller-supplied DoS cap.
var leafDataPool sync.Pool

func acquireLeafBuf(size int) []byte {
	if v := leafDataPool.Get(); v != nil {
		b := v.([]byte)
		if cap(b) >= size {
			return b[:size]
		}
		// Pooled buffer is smaller than required for this subtree. Drop it
		// on the floor — the next Put will replace it with the bigger one we
		// allocate below, which is the desired high-water-mark behaviour.
	}

	return make([]byte, size)
}

func releaseLeafBuf(b []byte) {
	// Reset to zero length, keep capacity. The next acquirer reslices
	// via [:size] up to the existing capacity.
	//nolint:staticcheck // SA6002: slice header copy into Pool is intentional;
	// using *[]byte would add a pointer indirection in the hot path. The 24-byte
	// header cost is dominated by the multi-MiB backing array we're reusing.
	leafDataPool.Put(b[:0])
}

// DeserializeHashesFromReaderIntoBuckets reads a subtree's leaf hashes from
// reader, sorts them into nBuckets per-bucket slices keyed by the high bits
// of the hash, and returns any conflicting-node hashes in the trailer.
//
// maxSubtreeBodyBytes bounds the total bytes of the on-disk subtree body —
// header + leaf-count + leaves + conflicting-count + conflicting-hashes.
// It is intended to be wired from the caller's DoS cap (e.g.
// settings.SubtreeValidation.MaxIncomingSubtreeBytes), which is documented
// as a whole-body cap. The function rejects any combination of numLeaves
// and numConflicting whose serialized size would exceed it, so a peer
// cannot pass by claiming `cap` bytes of leaves plus another `cap` bytes
// of conflicting hashes.
//
// A non-positive maxSubtreeBodyBytes is rejected before any read or
// allocation: the bound must be a real value, not a misconfigured 0 or a
// negative that would wrap to ~2^63 under unsigned conversion.
//
// conflictingNodes precondition: callers should pass either a nil/empty
// slice or one whose existing contents they are willing to lose. When the
// trailer count exceeds the slice's capacity, the function reallocates
// the backing array (length is reset to 0 before appending), which
// silently drops any prior contents. Its callers are tests (this package's and
// the long-test), which pass freshly-created empty slices; CreateTransactionMap
// uses deserializeHashesIntoBuckets.
func DeserializeHashesFromReaderIntoBuckets(
	reader io.Reader,
	nBuckets uint16,
	maxSubtreeBodyBytes int64,
	hashes *map[uint16][]chainhash.Hash,
	conflictingNodes *[]chainhash.Hash,
) (err error) {
	return deserializeHashesIntoBuckets(reader, func(h chainhash.Hash) uint16 {
		return txmap.Bytes2Uint16Buckets(h, nBuckets)
	}, maxSubtreeBodyBytes, hashes, conflictingNodes)
}

// deserializeHashesIntoBuckets is DeserializeHashesFromReaderIntoBuckets with the
// bucket of a hash chosen by bucketOf, which CreateTransactionMap uses to hand
// hashes to the SortedHashSet partition they belong to.
func deserializeHashesIntoBuckets(
	reader io.Reader,
	bucketOf func(chainhash.Hash) uint16,
	maxSubtreeBodyBytes int64,
	hashes *map[uint16][]chainhash.Hash,
	conflictingNodes *[]chainhash.Hash,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = errors.NewProcessingError("recovered in DeserializeHashesFromReaderIntoBuckets: %v", r)
		}
	}()

	// Reject misconfigured caps up front. A 0 or negative would wrap into
	// a huge uint64 below and disable every subsequent bound. This matches
	// the fail-closed behaviour of the existing io.LimitReader-based path
	// elsewhere in the subtree fetch surface.
	if maxSubtreeBodyBytes <= 0 {
		return errors.NewProcessingError(
			"invalid maxSubtreeBodyBytes %d: must be positive", maxSubtreeBodyBytes,
		)
	}

	// Read the 48-byte header + 8-byte numLeaves in one shot. The header is
	// not parsed here — readers of this format treat it as opaque — but it
	// is consumed off the stream so the leaf records align.
	var hdr [subtreeHeaderAndCountSize]byte
	if _, err = io.ReadFull(reader, hdr[:]); err != nil {
		return errors.NewProcessingError("unable to read header+leaf count", err)
	}

	numLeaves := binary.LittleEndian.Uint64(hdr[subtreeHeaderBytes:])

	// Compute the remaining budget for variable-size sections (leaves +
	// conflicting trailer), excluding what's already been read off the
	// stream (header + leaf-count) and reserving the conflicting-count
	// field that follows the leaves. Reserving the trailer-count field
	// here means an over-large numLeaves can't crowd it out.
	maxSubtreeBodyBytesU := uint64(maxSubtreeBodyBytes) // safe: > 0 verified above
	minFixedBytes := uint64(subtreeHeaderAndCountSize + subtreeCountFieldBytes)
	if maxSubtreeBodyBytesU < minFixedBytes {
		return errors.NewProcessingError(
			"maxSubtreeBodyBytes %d too small to hold even an empty subtree (need >= %d)",
			maxSubtreeBodyBytes, minFixedBytes,
		)
	}

	remainingBudget := maxSubtreeBodyBytesU - minFixedBytes

	// Bound numLeaves against the remaining budget before allocating. The
	// check uses the supplied budget divided by the per-record size;
	// doing it this way (instead of computing numLeaves*subtreeLeafBytes
	// first) makes the comparison overflow-safe regardless of how large
	// numLeaves is.
	maxLeaves := remainingBudget / uint64(subtreeLeafBytes)
	if numLeaves > maxLeaves {
		return errors.NewProcessingError(
			"subtree header claims %d leaves (%d bytes), exceeds max body %d bytes",
			numLeaves, numLeaves*subtreeLeafBytes, maxSubtreeBodyBytes,
		)
	}

	leafBytes := int(numLeaves) * subtreeLeafBytes

	if leafBytes > 0 {
		// Single-shot read of the entire leaf-data section into a pooled
		// buffer, then parse from memory. Previously this path wrapped the
		// reader in a bufio.NewReaderSize of numLeaves*48 bytes — a fresh
		// ~48 MiB allocation per subtree, multiplied by the concurrency
		// in CreateTransactionMap. The pool reuses that backing array.
		buf := acquireLeafBuf(leafBytes)
		defer releaseLeafBuf(buf)

		if _, err = io.ReadFull(reader, buf); err != nil {
			return errors.NewProcessingError("unable to read leaves", err)
		}

		for i := 0; i < int(numLeaves); i++ {
			off := i * subtreeLeafBytes
			// Hash occupies the first 32 bytes of each 48-byte leaf record;
			// the trailing 16 bytes (fee + size) are not needed for the
			// transaction-map build and are skipped via the slice index.
			h := chainhash.Hash(buf[off : off+subtreeHashBytes])
			bucket := bucketOf(h)
			(*hashes)[bucket] = append((*hashes)[bucket], h)
		}
	}

	// Conflicting trailer: 8-byte count + count*32-byte hashes. Bounded by
	// the *remaining* budget after the leaves section, so a subtree cannot
	// pass by claiming cap bytes of leaves plus another cap bytes of
	// conflicting hashes.
	var cntBuf [subtreeCountFieldBytes]byte
	if _, err = io.ReadFull(reader, cntBuf[:]); err != nil {
		return errors.NewProcessingError("unable to read number of conflicting txs", err)
	}

	numConflicting := binary.LittleEndian.Uint64(cntBuf[:])

	remainingForConflicting := remainingBudget - uint64(leafBytes)
	maxConflicting := remainingForConflicting / uint64(subtreeHashBytes)
	if numConflicting > maxConflicting {
		return errors.NewProcessingError(
			"subtree trailer claims %d conflicting txs (%d bytes), exceeds remaining body budget %d bytes",
			numConflicting, numConflicting*subtreeHashBytes, remainingForConflicting,
		)
	}

	// AddConflictingNode only takes a leaf of the subtree and deduplicates it, so a
	// subtree written by it never lists more conflicting nodes than leaves. The
	// same bound, and the same sentinel, as go-subtree's readers.
	if numConflicting > numLeaves {
		return errors.NewProcessingError(
			"subtree trailer claims %d conflicting txs, exceeds leaf count %d",
			numConflicting, numLeaves, subtreepkg.ErrConflictingCountExceedsLeaves,
		)
	}

	if numConflicting > 0 {
		if cap(*conflictingNodes) < int(numConflicting) {
			*conflictingNodes = make([]chainhash.Hash, 0, numConflicting)
		}

		var node [subtreeHashBytes]byte

		for i := uint64(0); i < numConflicting; i++ {
			if _, err = io.ReadFull(reader, node[:]); err != nil {
				return errors.NewProcessingError("unable to read conflicting node", err)
			}

			*conflictingNodes = append(*conflictingNodes, chainhash.Hash(node))
		}
	}

	return nil
}

// defaultStopWaitTimeout is how long Stop waits for the processor goroutine.
const defaultStopWaitTimeout = 5 * time.Second

// Stop gracefully shuts down the SubtreeProcessor.
// It cancels the processor context, which triggers the main goroutine to stop
// and properly clean up resources including the announcement ticker.
// This method is safe to call multiple times.
//
// Parameters:
//   - ctx: Context for the stop operation (currently unused, for future extensibility)
func (stp *SubtreeProcessor) Stop(ctx context.Context) {
	stp.stopOnce.Do(func() {
		h := stp.cancelPtr.Swap(nil)
		if h != nil && h.f != nil {
			h.f()
			// Wait for the main goroutine to exit before cleaning up chainedSubtrees
			// to avoid data race with retireChainedSubtrees()
			timeout := stp.stopWaitTimeout
			if timeout <= 0 {
				timeout = defaultStopWaitTimeout
			}

			deadline := time.Now().Add(timeout)
			for !stp.stopped.Load() {
				if time.Now().After(deadline) {
					// A handler (a long moveForwardBlock, a reset's reload) is
					// still running and still using the subtrees and disk tx
					// maps: closing them under it panics its next map write
					// ("send on closed channel") or unmaps a subtree it is
					// reading. Leave them for process exit.
					stp.logger.Warnf("[SubtreeProcessor] Stop timeout waiting for goroutine to exit; leaving subtrees and disk tx maps open for process exit")
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
		// Clean up mmap-backed subtrees (hold mutex to avoid race with retireChainedSubtrees).
		// Every retired subtree goes too, including any the mining snapshot still points
		// at: nothing reads them after Stop, and only Close removes their mmap files. A
		// subtree a failed block movement put back is both installed and retired, so each
		// one is closed once.
		stp.chainedSubtreesMu.Lock()
		toClose := stp.chainedSubtrees
		stp.chainedSubtrees = nil
		stp.chainedSubtreesMu.Unlock()

		toClose = append(toClose, stp.currentSubtree.Load())
		toClose = append(toClose, stp.retiredSubtrees...)
		stp.retiredSubtrees = nil

		closed := make(map[*subtreepkg.Subtree]struct{}, len(toClose))
		for _, st := range toClose {
			if _, ok := closed[st]; ok || st == nil {
				continue
			}

			closed[st] = struct{}{}
			st.Close()
		}
		// Clean up DiskTxMap. Both halves of the double buffer own log
		// directories, as does anything still retired from an interrupted reorg,
		// and only Close() removes them — see closeRetiredDiskTxMaps.
		if stp.diskTxMap != nil {
			reportDiskMapStats(stp.diskTxMapStats())
			if err := stp.diskTxMap.Close(); err != nil {
				stp.logger.Errorf("[SubtreeProcessor][Stop] error closing disk tx map: %v", err)
			}
			clearDiskMapStats()
		}

		if stp.diskTxMapShadow != nil {
			if err := stp.diskTxMapShadow.Close(); err != nil {
				stp.logger.Errorf("[SubtreeProcessor][Stop] error closing shadow disk tx map: %v", err)
			}
		}

		// Storage errors still pending at shutdown have no operation left to fail.
		stp.drainAndLogDiskTxMapErr("stop")

		stp.closeRetiredDiskTxMaps()
	})
}

// newSubtree creates a new subtree with the given leaf count.
// Uses mmap-backed storage when mmapDir is configured, with heap fallback.
func (stp *SubtreeProcessor) newSubtree(leafCount int) (*subtreepkg.Subtree, error) {
	if stp.mmapDir != "" {
		st, err := subtreepkg.NewTreeByLeafCountMmap(leafCount, stp.mmapDir)
		if err != nil {
			stp.logger.Warnf("mmap subtree creation failed, falling back to heap: %v", err)
			return subtreepkg.NewTreeByLeafCount(leafCount)
		}
		return st, nil
	}
	return subtreepkg.NewTreeByLeafCount(leafCount)
}

// MarkRecoveredConflicts finishes durable subtree updates during startup,
// before the caller drains its input queue and acknowledges WAL completion.
func (stp *SubtreeProcessor) MarkRecoveredConflicts(ctx context.Context, hashes []chainhash.Hash) error {
	losers := txmap.NewSplitSwissMap(len(hashes))
	for _, h := range hashes {
		_ = losers.Put(h, 1)
	}
	return stp.markConflictingTxsInSubtrees(ctx, losers)
}

// currentChainGuard protects transactions confirmed on the current chain during conflict recovery.
// It resolves block IDs so a forward rollback accepts the winners' own block.
func (stp *SubtreeProcessor) currentChainGuard() utxostore.CurrentChainGuard {
	return CurrentChainGuard(stp.blockchainClient, stp.settings)
}

// lanePositionIn returns the lane position m keeps for hash when the pool keeps positions, or 0. A
// copy of a tx from one half of the double buffer to the other passes it on with the tx.
func (stp *SubtreeProcessor) lanePositionIn(m TxInpointsMap, hash chainhash.Hash) uint64 {
	if !stp.keepsLanePositions() {
		return 0
	}

	return m.Position(hash)
}

// lanePositionsIn is lanePositionIn with the parents' positions too, for a copy of a tx that
// re-encodes its record.
func (stp *SubtreeProcessor) lanePositionsIn(m TxInpointsMap, hash chainhash.Hash) lane.TxPositions {
	if !stp.keepsLanePositions() {
		return lane.TxPositions{}
	}

	return m.Positions(hash)
}

// getWithLanePosition is currentTxMap.Get that also returns the tx's lane positions when the pool
// keeps positions, read with its inpoints from one disk-map record, or the zero value. A disk-map
// read error is recorded on the map, as Get records it.
func (stp *SubtreeProcessor) getWithLanePosition(hash chainhash.Hash) (*subtreepkg.TxInpoints, lane.TxPositions, bool) {
	if !stp.keepsLanePositions() {
		parents, found := stp.currentTxMap.Get(hash)

		return parents, lane.TxPositions{}, found
	}

	if disk, ok := stp.currentTxMap.(*DiskTxMap); ok {
		parents, positions, found, err := disk.GetAtWithErr(hash)
		if err != nil {
			disk.recordErr(err)

			return nil, lane.TxPositions{}, false
		}

		return parents, positions, found
	}

	parents, found := stp.currentTxMap.Get(hash)

	return parents, stp.currentTxMap.Positions(hash), found
}

// requestLaneReset asks block assembly for a reset after the strict lane position read of a
// block's restored txs failed, so the reset's unmined reload requeues them. It uses the failed
// drain's request (TakeDrainResetRequested): txs left in no subtree, not a storage fault, so the
// reset runs even while the disk tx map is degraded.
func (stp *SubtreeProcessor) requestLaneReset(block *model.Block) {
	stp.logger.Warnf("[applyCoinbaseUtxos][%s] the lane positions of the txs restored for this block could not be read; requesting a block assembly reset so its unmined reload requeues them", block.String())
	stp.drainResetRequested.Store(true)
}

// laneStrictService is the service label the processor counts its strict lane refusals under
// (lane.CountStrictRefusal).
const laneStrictService = "blockassembly"

// laneStrict reports whether lane input is strict (settings.UtxoStoreSettings.LaneStrict): at rows
// and lanes, and at shadow once the historical conversion has finished. A tx then never enters the
// pool without a valid lane position.
func (stp *SubtreeProcessor) laneStrict() bool {
	return stp.settings != nil && stp.settings.UtxoStore.LaneStrict()
}

// keepsLanePositions reports whether the pool keeps each transaction's own lane position (util/lane)
// with its inpoints, at utxostore_laneMigration shadow, so the lane bitmaps of every subtree block
// assembly seals, and of every subtree it rebuilds, hold its members' positions.
func (stp *SubtreeProcessor) keepsLanePositions() bool {
	return stp.settings != nil && stp.settings.UtxoStore.LaneMigration.Stamps()
}

// keepsParentPositions reports whether the pool keeps each tx's parents' lane positions too, which
// it does at utxostore_laneMigration lanes.
func (stp *SubtreeProcessor) keepsParentPositions() bool {
	return stp.settings != nil && stp.settings.UtxoStore.LaneMigration.StoresReorgFiles()
}

// AncestryGuard builds conflict resolution's ancestry guard. At utxostore_laneMigration lanes, where
// the mined write has stopped, it also judges each loser its block list does not refuse by its own
// lane position on the applying block's chain (lanesOnChain).
func AncestryGuard(client blockchain.ClientI, tSettings *settings.Settings) utxostore.AncestryGuard {
	guard := utxostore.NewAncestryGuard(client.CheckBlockIsAncestorOfBlock)
	if tSettings == nil || !tSettings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return guard
	}

	return guard.WithLanes(func(ctx context.Context, positions []uint64, blockHash *chainhash.Hash) ([]bool, error) {
		places, err := lanesOnChain(ctx, *blockHash, positions)
		if err != nil {
			return nil, err
		}

		mined := make([]bool, len(places))
		for i, place := range places {
			mined[i] = place.Mined
		}

		return mined, nil
	})
}

// lanesOnChain answers whether the chain ending at block hash mined each lane position of positions,
// and in which block (0 for a settled block below the lane floor), from the process's lane index,
// loading that chain once. A position the index cannot judge is an error: a guard that read it as
// unconfirmed could demote a mined transaction. A block of the chain whose mined step has not
// inserted its rows yet reads not mined, as a record's block list does not name it before its mined
// write lands.
func lanesOnChain(ctx context.Context, hash chainhash.Hash, positions []uint64) ([]utxostore.LanePlace, error) {
	places := make([]utxostore.LanePlace, len(positions))

	for i, p := range lanereader.Current().PlaceAllOnChain(ctx, hash, positions) {
		if p.Unjudged != "" {
			return nil, errors.NewServiceError("the lane index cannot say whether the chain of block %s mined lane position %d (%s)", hash.String(), positions[i], p.Unjudged)
		}

		places[i] = utxostore.LanePlace{BlockID: p.BlockID, Mined: p.Mined}
	}

	return places, nil
}

// CurrentChainGuard builds the guard that protects transactions confirmed on the current chain
// during conflict recovery. It resolves block IDs so a forward rollback accepts the winners' own
// block. A header without meta resolves to an error, so the rollback takes no exemption from it. At
// utxostore_laneMigration lanes it also judges each transaction its block list does not confirm by
// its own lane position on the best chain's rows.
func CurrentChainGuard(client blockchain.ClientI, tSettings *settings.Settings) utxostore.CurrentChainGuard {
	guard := currentChainGuard(client)
	if tSettings == nil || !tSettings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return guard
	}

	return guard.WithLanes(func(ctx context.Context, positions []uint64) ([]utxostore.LanePlace, error) {
		best, _, err := client.GetBestBlockHeader(ctx)
		if err != nil {
			return nil, err
		}

		return lanesOnChain(ctx, *best.Hash(), positions)
	})
}

func currentChainGuard(client blockchain.ClientI) utxostore.CurrentChainGuard {
	return utxostore.NewCurrentChainGuard(client.CheckBlockIsInCurrentChain).WithBlockID(func(ctx context.Context, hash chainhash.Hash) (uint32, error) {
		_, meta, err := client.GetBlockHeader(ctx, &hash)
		if err != nil {
			return 0, err
		}

		if meta == nil {
			return 0, errors.NewProcessingError("block %s has no header meta", hash.String())
		}

		return meta.ID, nil
	})
}
