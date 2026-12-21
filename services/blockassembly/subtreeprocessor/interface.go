// Package subtreeprocessor provides functionality for processing and managing transaction subtrees in Teranode.
//
// The subtreeprocessor is a critical component of the block assembly system that organizes
// transactions into efficient subtree structures for block creation. It handles:
//   - Transaction organization into subtrees based on dependencies and relationships
//   - Subtree completion detection and management
//   - Block reorganization handling with subtree state management
//   - Transaction queue management and processing
//   - Integration with UTXO store for transaction validation
//
// The subtree-based approach enables efficient parallel processing of transactions
// and optimizes the block assembly process for high-throughput Bitcoin operations.
package subtreeprocessor

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/model"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// Interface defines the contract for subtree processor implementations.
// This interface abstracts the subtree processing operations, enabling different
// implementations while maintaining a consistent API for the block assembly system.
//
// The interface provides methods for:
//   - Adding and removing transactions from the processing queue
//   - Managing subtree state and completion detection
//   - Handling blockchain reorganizations and resets
//   - Retrieving completed subtrees for mining candidates
//   - Monitoring processor state and performance metrics
//
// Implementations of this interface are responsible for organizing transactions
// into efficient subtree structures and maintaining consistency during blockchain
// state changes.
type Interface interface {
	// AddBatch adds a batch of transaction nodes to the subtree processor for processing.
	// The transactions will be organized into appropriate subtrees based on
	// their dependencies and relationships with other transactions. This path is
	// unconditional: it bypasses any configured capacity bound and does not
	// uphold the queueLength >= published-outstanding invariant.
	//
	// Parameters:
	//   - nodes: The transaction nodes to add to processing
	//   - txInpoints: Transaction input points for each node for dependency tracking
	AddBatch(nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints)

	// AddBatchBounded offers a batch under the configured capacity bounds and reports which
	// bound refused it, if one did. When no bound is configured it never refuses and behaves
	// identically to AddBatch. inBlock marks transactions that arrived inside a block: the
	// in-memory transaction limit does not refuse them; the ingest queue bound still does.
	//
	// Parameters:
	//   - nodes: The transaction nodes to add to processing
	//   - txInpoints: Transaction input points for each node for dependency tracking
	//   - inBlock: Whether the transactions arrived inside a block
	//
	// Returns:
	//   - Admission: Admitted, or the bound that refused the batch
	AddBatchBounded(nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints, inBlock bool, validatedHeights []uint32) Admission

	// AddPositionedBatchBounded is AddBatchBounded for a batch that carries each transaction's own
	// lane position (util/lane), positions[i] for nodes[i] and 0 for none, at
	// utxostore_laneMigration shadow. A nil positions is AddBatchBounded.
	AddPositionedBatchBounded(nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints, inBlock bool, validatedHeights []uint32, positions []uint64) Admission

	// HeldCount returns the transactions held in memory: queued, dequeued but not yet counted,
	// already in subtrees, and kept dropped by the running cap.
	//
	// Returns:
	//   - int64: Transactions held in memory
	HeldCount() int64

	// SetUnminedLoading marks the start (true) or end (false) of a load or reload of the unmined
	// transactions. While any is in progress the held count reads at least the in-memory limit,
	// because the transactions being loaded raise the subtree count one at a time and a partial
	// count would admit mempool ingest that the load then adds to. Calls nest.
	//
	// Parameters:
	//   - loading: true when a load starts, false when it ends
	SetUnminedLoading(loading bool)

	// UnminedLoading reports whether a load or reload of the unmined transactions holds the held
	// count full, see SetUnminedLoading.
	//
	// Returns:
	//   - bool: true while the hold is active
	UnminedLoading() bool

	// SetTxEra sets the transaction rules the template admits to those of the next
	// block's height. See tx_era.go.
	SetTxEra(nextHeight uint32)

	// TxEra returns the range of validated heights the template admits, ok false when it
	// admits every height.
	TxEra() (lo, hi uint32, ok bool)

	// FilterUnminedTxEra returns the reloaded transactions the template admits, given the
	// height each was validated at.
	FilterUnminedTxEra(txs []*utxostore.UnminedTransaction, validatedHeights []uint32) []*utxostore.UnminedTransaction

	// NothingToReload reports whether the template holds no transaction besides the coinbase
	// and none is recorded as kept out, so a reload would change nothing.
	NothingToReload() bool

	// RestartDroppedTxs starts a reload's own record of the transactions kept out, and takes the
	// dequeue's recheck request, which the reload meets; finish keeps the record when the reload
	// succeeded and restores the previous one, and the request, when it did not.
	RestartDroppedTxs() (finish func(reloaded bool))

	// RecordReloadCap publishes the running cap a reload judged its records by, read for the block at
	// tip, and keeps as dropped the transactions it skipped for it, each as the reload read it; one
	// the store declined to lock is kept whatever its lock state. mined are the records its lock found
	// mined, noted so their dropped children are judged at the next block. See running_cap.go.
	RecordReloadCap(tip uint32, c *lane.Cap, dropped map[chainhash.Hash]*utxostore.UnminedTransaction, mined ...chainhash.Hash)

	// HoldChildrenOfCappedParents keeps out of the pool, where the cap acts, each arriving
	// transaction with a parent still unmined on the longest chain whose lane position is over the
	// running cap, recording the holds only when admit queued the rest. See running_cap.go.
	HoldChildrenOfCappedParents(ctx context.Context, wait time.Duration, nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints, positions []uint64,
		unminedParents [][]uint64, admit func(held []bool) bool) (bool, error)

	// Start starts the main processing goroutine for the SubtreeProcessor.
	// This should be called after loading unmined transactions at startup to avoid race conditions.
	// Uses sync.Once internally, so multiple calls are safe (only starts once).
	//
	// Parameters:
	//   - ctx: Context for the processing goroutine
	Start(ctx context.Context)

	// AddDirectly adds a transaction node directly to the processor without
	// using the queue. This is typically used for block assembly startup.
	// It allows immediate processing of transactions without waiting for
	// the queue to process them.
	//
	// Parameters:
	//   - node: The transaction node to add directly
	//   - txInpoints: Transaction input points for dependency tracking
	//
	// Returns:
	//   - error: Any error encountered during the addition
	//
	// Note: This method bypasses the normal queue processing and should be used
	AddDirectly(node *subtreepkg.Node, txInpoints *subtreepkg.TxInpoints, skipNotification bool) error

	// AddDirectlyReportOnly behaves like AddDirectly, except a disk tx map
	// error pending after the node has otherwise been placed successfully is
	// logged and counted rather than failing the call. Use this instead of
	// AddDirectly when the caller runs after a commit that cannot be rolled
	// back (e.g. reset's postProcess reload), where failing on a pending map
	// error would incorrectly report an already-committed operation as failed.
	AddDirectlyReportOnly(node *subtreepkg.Node, txInpoints *subtreepkg.TxInpoints, skipNotification bool) error

	// AddDirectlyAt is AddDirectly, or with reportOnly AddDirectlyReportOnly, keeping the
	// transaction's own lane position (util/lane) with its inpoints, at utxostore_laneMigration
	// shadow. Position 0 keeps none.
	AddDirectlyAt(node *subtreepkg.Node, txInpoints *subtreepkg.TxInpoints, position uint64, skipNotification, reportOnly bool) error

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
	AddNodesDirectly(txs []*utxostore.UnminedTransaction, skipNotification bool) error

	// AddNodesDirectlyReportOnly is the batch counterpart of
	// AddDirectlyReportOnly: same load, but a pending disk tx map error is
	// logged and counted instead of failing the call.
	AddNodesDirectlyReportOnly(txs []*utxostore.UnminedTransaction, skipNotification bool) error

	// FlushDiskTxMapForLoad flushes the disk tx map writers and reports any
	// pending storage error. Callers doing a bulk load (loadUnminedTransactions,
	// loadUnminedTransactionsWithDiskSort) must call this once after the whole
	// load has finished: AddDirectly/AddNodesDirectly's own per-call boundary
	// check only sees errors an earlier automatic flush already surfaced, so
	// writes still below the writer's flush threshold - which every load's
	// tail leaves unflushed - are otherwise never checked.
	//
	// isReload has the same meaning as elsewhere: false fails the call (the
	// startup load); true only logs and counts (reset's report-only reload).
	FlushDiskTxMapForLoad(where string, isReload bool) error

	// GetCurrentRunningState returns the current operational state of the processor.
	// This provides visibility into whether the processor is running, stopped,
	// resetting, or in another operational state.
	//
	// Returns:
	//   - State: Current operational state of the processor
	GetCurrentRunningState() State

	// GetCurrentLength returns the current number of items in the processing queue.
	// This metric helps monitor the processor's workload and performance.
	//
	// Returns:
	//   - int: Number of items currently in the processing queue
	GetCurrentLength() int

	// CheckSubtreeProcessor performs a health check on the processor state.
	// This method validates that the processor is operating correctly and
	// identifies any issues that might affect processing.
	//
	// Returns:
	//   - error: Any error indicating processor health issues, nil if healthy
	CheckSubtreeProcessor() error

	// MoveForwardBlock processes a new block addition to the blockchain.
	// This updates the processor state to reflect the new blockchain tip
	// and handles any necessary subtree state changes.
	//
	// Parameters:
	//   - block: The new block being added to the blockchain
	//
	// Returns:
	//   - error: Any error encountered during block processing
	MoveForwardBlock(block *model.Block) error

	// PrepareBlock starts building the transaction map of a block on the current tip that is
	// still being validated, for MoveForwardBlock to use once that block is added.
	//
	// Parameters:
	//   - block: The block being validated; nothing about it is trusted
	PrepareBlock(block *model.Block)

	// DrainPendingInvalidations returns and clears the blocks whose conflict
	// resolution was refused because demoting a losing transaction would have
	// reversed a spend confirmed on that block's own ancestry. Such a block is
	// an ancestor double spend and must be invalidated — but only after block
	// movement has completed, which is why the hashes are parked rather than
	// acted on inline.
	DrainPendingInvalidations() []chainhash.Hash

	// QueueInvalidation records a block that must be invalidated because its
	// conflict resolution would have reversed a spend confirmed in its own
	// ancestry, or re-queues one whose invalidation attempt failed.
	QueueInvalidation(blockHash chainhash.Hash)

	// Reorg handles blockchain reorganization by processing blocks that need
	// to be removed and added during the reorganization process.
	//
	// Parameters:
	//   - moveBackBlocks: Blocks to be removed from the chain
	//   - modeUpBlocks: Blocks to be added to the chain
	//   - opts: Optional request information, such as WithTipSeenAt
	//
	// Returns:
	//   - error: Any error encountered during reorganization
	Reorg(moveBackBlocks []*model.Block, modeUpBlocks []*model.Block, opts ...ReorgOption) error

	// Reset performs a complete reset of the processor state to a specific block.
	// This is used during major reorganizations or when recovering from errors.
	//
	// Parameters:
	//   - blockHeader: Target block header to reset to
	//   - moveBackBlocks: Blocks to be removed during reset
	//   - moveForwardBlocks: Blocks to be added during reset
	//   - useFastForwardReset: Whether to use fast-forward reset (coinbase-only UTXO processing) for checkpoint-trusted blocks
	//
	// Returns:
	//   - ResetResponse: Response containing reset operation results
	Reset(blockHeader *model.BlockHeader, moveBackBlocks []*model.Block, moveForwardBlocks []*model.Block, useFastForwardReset bool, postProcess func() error) ResetResponse

	// TakeResetRequested reports, and clears, whether a post-commit disk tx
	// map storage error requested a reset since the last call. A post-commit
	// storage error cannot fail the operation that observed it (the write is
	// already applied), but it may have left the filter claiming an entry
	// whose data never reached disk (a phantom); a reset reloads from the
	// UTXO store, the source of truth, curing it. BlockAssembler polls this
	// once per heartbeat tick of its main loop, rather than after any single
	// call, since any operation (MoveForwardBlock, Reorg, an async removeTx
	// or Stop) can be the one that observes the error.
	TakeResetRequested() bool

	// TakeDrainResetRequested reports, and clears, whether a queue drain failed
	// part-way: the one the processor runs after answering MoveForwardBlock, or
	// a catch-up's (the backlog before its first block, the queue on its last). The txs
	// it had taken off the queue are then in no subtree, and only a reset,
	// which reloads unmined transactions from the UTXO store, brings them
	// back. Unlike TakeResetRequested this is not a storage fault, so it is
	// acted on even while the disk tx map is degraded.
	TakeDrainResetRequested() bool

	// TakeTxEraRecheckRequested reports, and clears, whether the dequeue kept a transaction out
	// for being validated under an earlier era's rules since the last call or reload. BlockAssembler
	// polls it once per heartbeat tick and answers with a reload, which rechecks the transaction.
	TakeTxEraRecheckRequested() bool

	// TxEraVerdicts returns block assembly's recheck verdicts for the current era, which the
	// dequeue reads: a transaction validated below the era that passed is admitted, and one that
	// failed is dropped without asking for another recheck.
	TxEraVerdicts() *TxEraVerdicts

	// Remove removes a specific transaction from the processor by its hash.
	// This is used when transactions become invalid or need to be excluded.
	//
	// Parameters:
	//   - ctx: Context for the removal operation
	//   - hash: Hash of the transaction to remove
	//
	// Returns:
	//   - error: Any error encountered during transaction removal
	Remove(ctx context.Context, hash chainhash.Hash) error

	// DrainQueue drains the input queue and routes valid txs the same way the
	// during-block-movement drain does, with one filter: any tx whose own hash
	// is in dropHashes, or whose TxInpoints.ParentTxHashes contains a hash in
	// dropHashes, is dropped on the floor. On parent match the dropped tx's
	// own hash is added to dropHashes so any later-in-batch descendants are
	// also caught without an extra store round-trip.
	//
	// Used by BlockAssembler after loadUnminedTransactions has flagged a set
	// of txs as conflicting in the UTXO store (and cascaded their descendants).
	// AddTx is already enqueueing on the gRPC side at that point, so by the
	// time the event-loop goroutine is started (or resumed, for the Reset
	// path) the queue can hold in-flight children whose parents were just
	// flagged. Without this drain those children land in the next mining
	// candidate.
	//
	// The set is scoped to a single drain and discarded by the caller.
	DrainQueue(dropHashes map[chainhash.Hash]struct{})

	// GetCompletedSubtreesForMiningCandidate returns completed subtrees ready for mining.
	// These subtrees contain validated transactions that can be included in a block.
	//
	// Returns:
	//   - []*util.Subtree: Array of completed subtrees ready for mining
	GetCompletedSubtreesForMiningCandidate() []*subtree.Subtree

	// GetCurrentBlockHeader returns the current block header the processor is working with.
	// This represents the blockchain tip from the processor's perspective.
	//
	// Returns:
	//   - *model.BlockHeader: Current block header
	GetCurrentBlockHeader() *model.BlockHeader

	// SetCurrentBlockHeader sets the current block header in the processor.
	// This is used to update the processor's view of the blockchain tip.
	//
	// Parameters:
	//   - blockHeader: New block header to set as current
	SetCurrentBlockHeader(blockHeader *model.BlockHeader)

	// InitCurrentBlockHeader updates the current block header in the processor.
	// This is used to synchronize the processor with blockchain state changes.
	//
	// Parameters:
	//   - blockHeader: New block header to set as current
	InitCurrentBlockHeader(blockHeader *model.BlockHeader)

	// GetCurrentSubtree returns the subtree currently being processed.
	// This provides visibility into the active processing state.
	//
	// Returns:
	//   - *util.Subtree: Currently active subtree, nil if none
	GetCurrentSubtree() *subtree.Subtree

	// GetCurrentSubtreeSize returns the size of the current subtree being processed.
	// This metric helps monitor subtree growth and processing state.
	//
	// Returns:
	//   - int: Size of the current subtree
	GetCurrentSubtreeSize() int

	// GetCurrentTxMap returns the current transaction map with input points.
	// This provides access to the processor's transaction tracking state.
	//
	// Returns:
	//   - TxInpointsMap: Current transaction map
	GetCurrentTxMap() TxInpointsMap

	// GetRemoveMap returns the map of transactions scheduled for removal.
	// This map contains transactions that have been marked for removal
	// but not yet processed.
	//
	// Returns:
	//   - txmap.TxMap: Map of transactions to be removed
	GetRemoveMap() txmap.TxMap

	// GetRemoveMapLength returns the number of transactions scheduled for removal.
	//
	// Returns:
	//   - int: Number of transactions in the removal map
	GetRemoveMapLength() int

	// GetChainedSubtrees returns subtrees that are chained together.
	// These represent transaction dependencies and processing order.
	//
	// Returns:
	//   - []*util.Subtree: Array of chained subtrees
	GetChainedSubtrees() []*subtree.Subtree

	// GetSubtreeHashes returns the hashes of all subtrees currently managed by the processor.
	// This provides a quick reference to the subtrees without needing to access their full structures.
	//
	// Returns nil if ctx is cancelled before the SubtreeProcessor's main
	// loop services the request. Callers should pass a context with a
	// timeout so a busy main loop (e.g. in moveForwardBlock) does not park
	// the caller indefinitely.
	//
	// Parameters:
	//   - ctx: Cancellation context; returning early on cancel never leaks
	//     a goroutine because the underlying response channel is buffered.
	//
	// Returns:
	//   - []chainhash.Hash: Array of subtree hashes (nil if cancelled)
	GetSubtreeHashes(ctx context.Context) []chainhash.Hash

	// GetTransactionHashes returns the hashes of all transactions currently being processed.
	// This provides a complete list of transactions in the processor's queue.
	// NOTE: This can be a very large list, so use with caution.
	//
	// Returns nil if ctx is cancelled before the SubtreeProcessor's main loop
	// services the request.
	//
	// Parameters:
	//   - ctx: Cancellation context; returning early on cancel never leaks
	//     a goroutine because the underlying response channel is buffered.
	//
	// Returns:
	//   - []chainhash.Hash: Array of transaction hashes (nil if cancelled)
	GetTransactionHashes(ctx context.Context) []chainhash.Hash

	// GetUtxoStore returns the UTXO store used by the processor.
	// This provides access to the underlying UTXO validation system.
	//
	// Returns:
	//   - utxostore.Store: UTXO store instance
	GetUtxoStore() utxostore.Store

	// SetCurrentItemsPerFile configures the number of items per file for storage.
	// This affects how subtrees are organized and stored.
	//
	// Parameters:
	//   - v: Number of items per file to configure
	SetCurrentItemsPerFile(v int)

	// TxCount returns the total number of transactions processed.
	// This metric helps monitor processor throughput and performance.
	//
	// Returns:
	//   - uint64: Total transaction count
	TxCount() uint64

	// QueueLength returns the number of transactions currently queued, not
	// the number of batches. This indicates the processor's current workload.
	// For items added through the bounded AddBatchBounded path it counts
	// reserved-or-published items and never reads below the published-outstanding
	// count; the unbounded AddBatch path now reserves before publishing too, so it
	// upholds that same guarantee and additionally does not participate in the cap.
	//
	// Returns:
	//   - int64: Current queue length, in transactions
	QueueLength() int64

	// QueueMaxItems returns the enforced (normalized) ingest-queue item cap, or
	// a value <= 0 when the queue is unbounded. It is the cap the reservation
	// path actually enforces, reported in the queue-full shed message.
	//
	// Returns:
	//   - int64: The enforced item cap (<= 0 when unbounded)
	QueueMaxItems() int64

	// MaxTransactionsInMemory returns the enforced (normalized) limit on
	// transactions held in memory, queued plus already in subtrees, or a value
	// <= 0 when there is no limit. It is reported in the shed message.
	//
	// Returns:
	//   - int64: The enforced limit (<= 0 when unlimited)
	MaxTransactionsInMemory() int64

	// QueueHeadAge returns how long the oldest queued batch has been waiting.
	// It is a diagnostic gauge for dispatcher-stall visibility and returns 0
	// when the queue is empty.
	//
	// Returns:
	//   - time.Duration: Age of the oldest queued batch, or 0 if empty
	QueueHeadAge() time.Duration

	// LastDequeueTime returns the wall-clock time the consumer goroutine last
	// passed through the queue's dequeue branch. Combined with QueueLength,
	// this reveals a stalled consumer sitting on a non-empty queue, which a
	// depth reading alone cannot distinguish from a queue that is merely
	// growing under normal load.
	//
	// Returns:
	//   - time.Time: last time the dequeue branch ran
	LastDequeueTime() time.Time

	// ConsumerStarted reports whether the consumer goroutine has been started.
	// A stale LastDequeueTime means a wedged consumer only once this is true;
	// before then it simply means Start has not reached the consumer yet, which
	// is the ordinary state while BlockAssembler.Start loads unmined
	// transactions with ingest already running.
	//
	// Returns:
	//   - bool: true once the consumer goroutine has been started
	ConsumerStarted() bool

	// ConsumerExited reports whether the consumer goroutine has exited. A
	// stale LastDequeueTime means a wedged consumer only while one still
	// exists; once this is true the queue will never drain again, which is a
	// different fault with a different remedy.
	//
	// Returns:
	//   - bool: true once the consumer goroutine has exited
	ConsumerExited() bool

	// SubtreeCount returns the total number of subtrees managed by the processor.
	// This metric provides visibility into the processor's organizational state.
	//
	// Returns:
	//   - int: Total number of subtrees
	SubtreeCount() int

	// GetChainedSubtreesTotalSize returns the total size in bytes of all chained subtrees.
	// This uses atomic access and is safe to call from any context without channel-based
	// synchronization, avoiding potential deadlocks in scenarios where the worker is blocked.
	//
	// Returns:
	//   - uint64: Total size in bytes of all chained subtrees
	GetChainedSubtreesTotalSize() uint64

	// GetPrecomputedMiningData returns the pre-computed mining data for lock-free reads.
	// This can be called from any goroutine without synchronization.
	GetPrecomputedMiningData() *PrecomputedMiningData

	// GetIncompleteSubtreeMiningData requests a snapshot of the incomplete subtree
	// from the processing goroutine. Called on-demand when no complete subtrees exist.
	// The context is used for cancellation/timeout to prevent blocking indefinitely.
	GetIncompleteSubtreeMiningData(ctx context.Context) *PrecomputedMiningData

	// DrainingAfterBlock reports whether the processor is still running the
	// work it deferred past a MoveForwardBlock response: the drain of the
	// queue that built up while the block was applied. Mining data taken
	// while it is true misses those transactions.
	DrainingAfterBlock() bool

	// WaitForPendingBlocks waits for any pending block operations to complete.
	// This ensures that all block-related processing is finalized before proceeding.
	//
	// Returns:
	//   - error: Any error encountered while waiting
	WaitForPendingBlocks(ctx context.Context) error

	// RequestBlockMaxSizeCheck asks the processing goroutine to check the first queued
	// subtree against blockmaxsize on its next iteration, resizing the queued subtrees if
	// it no longer fits. Used after subtrees were built outside the processing loop.
	RequestBlockMaxSizeCheck()

	// Stop gracefully shuts down the SubtreeProcessor.
	// This method cancels the processor's internal context, which triggers the main
	// processing goroutine to stop and clean up resources (such as the announcement ticker).
	// It should be called when the processor is no longer needed to prevent resource leaks.
	//
	// Parameters:
	//   - ctx: Context for the stop operation
	Stop(ctx context.Context)

	// ReconcileCoinbases creates the canonical coinbase UTXOs for the given gap
	// blocks (ascending height). It is coinbase-only and idempotent, and never
	// touches any other in-memory processor state (no reset, no unmined-tx
	// reload), which keeps its cost O(len(gapBlocks)) rather than O(mempool
	// size). Used by the coinbase-divergence recovery orchestration to repair
	// a scoped gap of missing coinbases.
	//
	// Parameters:
	//   - ctx: Context for cancellation of the underlying UTXO store calls
	//   - gapBlocks: Canonical gap blocks, ascending height, needing coinbase UTXOs
	//
	// Returns:
	//   - error: The first error encountered creating a gap block's coinbase, if any
	ReconcileCoinbases(ctx context.Context, gapBlocks []*model.Block) error

	// MarkRecoveredConflicts marks the given transactions as conflicting nodes in
	// the stored subtrees of the blocks that mined them, and saves those subtrees
	// again. Block assembly calls it at startup for the losers of a recovered
	// conflict intent, before it drains its input queue and completes the intent.
	//
	// Parameters:
	//   - ctx: Context for cancellation of the block and subtree store calls
	//   - hashes: Hashes of the losing transactions to mark as conflicting
	//
	// Returns:
	//   - error: Any error encountered while reading or saving a subtree
	MarkRecoveredConflicts(ctx context.Context, hashes []chainhash.Hash) error
}

// TxInpointsMap defines the interface for transaction inpoints storage with hash keys.
// Implementations provide concurrent-safe operations for storing and retrieving transaction inpoints.
type TxInpointsMap interface {
	// Delete removes a transaction hash and its inpoints from the map.
	// Returns true if the hash was found and deleted, false otherwise.
	Delete(hash chainhash.Hash) bool

	// Exists checks if a transaction hash exists in the map.
	// Returns true if the hash exists, false otherwise.
	Exists(hash chainhash.Hash) bool

	// Get retrieves the inpoints for a given transaction hash.
	// Returns the inpoints and true if found, empty inpoints and false otherwise.
	Get(hash chainhash.Hash) (*subtreepkg.TxInpoints, bool)

	// Length returns the total number of entries in the map.
	Length() int

	// Set stores or updates the inpoints for a given transaction hash.
	Set(hash chainhash.Hash, inpoints *subtreepkg.TxInpoints)

	// SetIfNotExists stores the inpoints only if the hash doesn't already exist.
	// Returns the inpoints (existing or newly inserted) and true if inserted, false if already existed.
	SetIfNotExists(hash chainhash.Hash, inpoints *subtreepkg.TxInpoints) (*subtreepkg.TxInpoints, bool)

	// Clear removes all entries from the map.
	Clear()

	// SetAt is Set keeping the transaction's own lane position (util/lane) with its inpoints, at
	// utxostore_laneMigration shadow. Position 0 keeps none and is exactly Set.
	SetAt(hash chainhash.Hash, inpoints *subtreepkg.TxInpoints, position uint64)

	// SetIfNotExistsAt is SetIfNotExists keeping the transaction's own lane position with its
	// inpoints. Position 0 keeps none and is exactly SetIfNotExists. A hash already in the map
	// keeps the position it has.
	SetIfNotExistsAt(hash chainhash.Hash, inpoints *subtreepkg.TxInpoints, position uint64) (*subtreepkg.TxInpoints, bool)

	// Position returns the lane position kept with hash, or 0 when the map does not hold hash or
	// keeps no position for it. The lane bitmaps of a subtree block assembly seals are built from
	// these positions, and a transaction whose subtree is rebuilt keeps its position through them.
	Position(hash chainhash.Hash) uint64
}
