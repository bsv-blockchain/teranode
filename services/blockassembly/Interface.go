// Package blockassembly provides functionality for assembling Bitcoin blocks in Teranode.
//
// This file defines the interfaces used by clients to interact with the blockassembly service.
// These interfaces abstract the implementation details of block assembly operations,
// providing a clean API for transaction submission, mining operations, and service status checks.
// Both production and mock implementations are provided to support various usage scenarios.
// The interfaces follow a consistent pattern aligned with other Teranode services.

package blockassembly

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
)

// QueueStats is a native-types snapshot of the block-assembly ingest queue,
// returned by GetBlockAssemblyQueueStats.
//
// It is a struct rather than a tuple of return values deliberately: HeadAge and
// DoubleSpendWindow are both durations with entirely different meanings, and as
// adjacent positional returns they would be silently swappable at every call
// site. Naming them costs a type declaration and removes that class of bug.
type QueueStats struct {
	// Count is the current ingest-queue depth in items.
	//
	// Depth alone is not a usable control input: it cannot tell a queue that is
	// draining from one that is stalled, since a large but falling depth needs no
	// intervention while a small but static one does. Depth as a FRACTION of MaxItems
	// is, and that is how the backpressure controller uses it — alongside HeadAge,
	// which stays blind to the regime where a queue is pinned at its ceiling while
	// each batch still waits only until the next drain pass.
	Count int64

	// MaxItems is the enforced (normalized) item ceiling the reporting process
	// applies, or <= 0 when its queue is unbounded. It is the denominator for Count
	// and, like DoubleSpendWindow, is reported rather than read from the reader's own
	// settings: the two live in independent settings contexts and cannot be assumed
	// equal. A reported value <= 0 makes any fill-based decision meaningless, so
	// readers must treat it as "no fill signal available" rather than as zero
	// capacity.
	MaxItems int64

	// HeldCount is the transactions the reporting process holds in memory: queued, already in
	// subtrees, and kept dropped by the running cap. The ingest queue alone reads near empty while the in-memory limit is the
	// bound that is full, so the fill predicate reads this next to Count.
	HeldCount int64

	// MaxHeld is the enforced in-memory transaction limit the reporting process applies, or
	// <= 0 when there is none. It is the denominator for HeldCount, reported for the same
	// reason as MaxItems.
	MaxHeld int64

	// HeadAge is how long the oldest queued batch has waited (0 when empty).
	// It is the raw age, hold-back included.
	HeadAge time.Duration

	// DoubleSpendWindow is the drain floor the reporting process applies before
	// a queued batch becomes eligible to dequeue. Under load HeadAge
	// structurally includes it, so a reader deciding on the age must subtract
	// this reported value rather than its own setting: the two live in
	// independent settings contexts and cannot be assumed equal.
	DoubleSpendWindow time.Duration
}

// ProcessedBlock is the block block assembly last finished moving to, read from
// GetBlockAssemblyState by ReadProcessedBlock. With GenerationKnown false it is block
// assembly's current block instead, from a block assembly that does not report one.
type ProcessedBlock struct {
	// Hash is the hash of the block. It is zero when GenerationKnown is false.
	Hash chainhash.Hash

	// Height is the height of the block.
	Height uint32

	// Generation changes whenever a reorg or reset takes blocks off block assembly's
	// chain, and starts at a random value each time block assembly starts.
	Generation uint64

	// GenerationKnown is false when the answer came from a block assembly that does not
	// report a processed block, which has no generation.
	GenerationKnown bool
}

// ClientI defines the interface for block assembly client operations.
// This interface provides methods for external components to interact with the block assembly service,
// including transaction submission, mining operations, and service management functions.
// Implementations of this interface handle the communication details with the underlying service,
// whether through direct in-process calls or remote procedure calls.

type ClientI interface {
	// Health checks the health status of the block assembly service.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//   - checkLiveness: Whether to perform liveness check
	//
	// Returns:
	//   - int: HTTP status code indicating health state
	//   - string: Health status message
	//   - error: Any error encountered during health check
	Health(ctx context.Context, checkLiveness bool) (int, string, error)

	// Store stores a transaction in block assembly.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//   - hash: Transaction hash
	//   - fee: Transaction fee in satoshis
	//   - size: Transaction size in bytes
	//   - validatedHeight: Block height the transaction was validated at, or 0 when unknown;
	//     block assembly drops a transaction validated under other rules than its next block's
	//   - lanePosition: The transaction's own lane position (util/lane), or 0 for none; non-zero
	//     only at utxostore_laneMigration shadow and lanes
	//   - parentLanePositions: The lane position of each distinct parent, in TxInpoints parent
	//     order; nil below utxostore_laneMigration lanes
	//   - unminedParentLanePositions: The lane position of each distinct parent still unmined on
	//     the longest chain, in TxInpoints parent order, 0 for the others; nil when lane input is not
	//     strict or no parent is still unmined. Where the running cap acts block assembly
	//     holds the transaction if such a parent is over the cap
	//
	// Returns:
	//   - bool: True if storage was successful
	//   - error: Any error encountered during storage
	Store(ctx context.Context, hash *chainhash.Hash, fee, size uint64, txInpoints subtree.TxInpoints, validatedHeight uint32, lanePosition uint64, parentLanePositions, unminedParentLanePositions []uint64) (bool, error)

	// RemoveTx removes a transaction from block assembly.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//   - hash: Hash of transaction to remove
	//
	// Returns:
	//   - error: Any error encountered during removal
	RemoveTx(ctx context.Context, hash *chainhash.Hash) error

	// GetMiningCandidate retrieves a candidate block for mining.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//
	// Returns:
	//   - *model.MiningCandidate: Mining candidate block
	//   - error: Any error encountered during retrieval
	GetMiningCandidate(ctx context.Context, includeSubtreeHashes ...bool) (*model.MiningCandidate, error)

	// GetCurrentDifficulty retrieves the current mining difficulty.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//
	// Returns:
	//   - float64: Current difficulty value
	//   - error: Any error encountered during retrieval
	GetCurrentDifficulty(ctx context.Context) (float64, error)

	// SubmitMiningSolution submits a solution for a mined block.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//   - solution: Mining solution to submit
	//
	// Returns:
	//   - error: Any error encountered during submission
	SubmitMiningSolution(ctx context.Context, solution *model.MiningSolution) error

	// GenerateBlocks generates a specified number of blocks.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//   - req: Block generation request parameters
	//
	// Returns:
	//   - error: Any error encountered during generation
	GenerateBlocks(ctx context.Context, req *blockassembly_api.GenerateBlocksRequest) error

	// ResetBlockAssembly resets the block assembly state.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//
	// Returns:
	//   - error: Any error encountered during reset
	ResetBlockAssembly(ctx context.Context) error

	// ResetBlockAssemblyFully fully resets the block assembly state.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//
	// Returns:
	//   - error: Any error encountered during reset
	ResetBlockAssemblyFully(ctx context.Context) error

	// ResetBlockAssemblyValidateInputs performs a full reset with UTXO input validation.
	// Verifies each unmined tx's inputs are still spent by this tx, marks invalid ones as conflicting.
	ResetBlockAssemblyValidateInputs(ctx context.Context) error

	// CheckBlockAssemblyValidateInputs checks unmined tx inputs for validity without modifying state.
	// Returns an error if any unmined transactions have inputs spent by different transactions.
	CheckBlockAssemblyValidateInputs(ctx context.Context) error

	// GetBlockAssemblyState retrieves the current state of block assembly.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//
	// Returns:
	//   - *blockassembly_api.StateMessage: Current state
	//   - error: Any error encountered during retrieval
	GetBlockAssemblyState(ctx context.Context) (*blockassembly_api.StateMessage, error)

	// GetBlockAssemblyQueueStats retrieves a slim view of the ingest queue
	// (depth, head-batch age, and the drain floor the age is measured against)
	// for high-frequency control reads. It never blocks on the subtree-processor
	// main loop. Native Go return types keep the protobuf
	// inside the client.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//
	// Returns:
	//   - QueueStats: Queue depth, head-batch age and the reported double-spend window
	//   - error: Any error encountered during retrieval
	GetBlockAssemblyQueueStats(ctx context.Context) (QueueStats, error)

	// GetBlockAssemblyBlockCandidate retrieves the block candidate for block assembly.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//
	// Returns:
	//   - *model.Block: Block candidate
	//   - error: Any error encountered during retrieval
	GetBlockAssemblyBlockCandidate(ctx context.Context) (*model.Block, error)

	// GetCandidateBlock retrieves block metadata for an existing mining candidate.
	// Returns the 80-byte header, coinbase tx, subtree hashes, and tx count
	// needed to assemble a standard Bitcoin wire format block.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//   - candidateID: The mining candidate ID (from a prior GetMiningCandidate call)
	//
	// Returns:
	//   - *blockassembly_api.GetCandidateBlockResponse: Block metadata for wire format assembly
	//   - error: NotFound if candidate has expired or ID is invalid
	GetCandidateBlock(ctx context.Context, candidateID []byte) (*blockassembly_api.GetCandidateBlockResponse, error)

	// GetTransactionHashes retrieves all transaction hashes in block assembly.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//
	// Returns:
	//   - []*chainhash.Hash: List of transaction hashes
	//   - error: Any error encountered during retrieval
	GetTransactionHashes(ctx context.Context) ([]string, error)

	// PrepareBlock tells block assembly about a block on its tip that is being validated, so it
	// can build the block's transaction map before the block is added. It is only a hint: block
	// assembly binds the block's subtree list to its header itself.
	PrepareBlock(ctx context.Context, block *model.Block) error
}

// Store defines the interface for block assembly storage operations.
// This interface abstracts the storage mechanism used for transactions in the block assembly process,
// providing methods for storing and removing transactions from the assembly queue.
// It isolates the storage implementation details from the client code and enables
// different storage backends to be used without changing the client code.

type Store interface {
	// Store stores a transaction in the storage system.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//   - hash: Transaction hash
	//   - fee: Transaction fee in satoshis
	//   - size: Transaction size in bytes
	//   - validatedHeight: Block height the transaction was validated at, or 0 when unknown;
	//     block assembly drops a transaction validated under other rules than its next block's
	//   - lanePosition: The transaction's own lane position (util/lane), or 0 for none; non-zero
	//     only at utxostore_laneMigration shadow and lanes
	//   - parentLanePositions: The lane position of each distinct parent, in TxInpoints parent
	//     order; nil below utxostore_laneMigration lanes
	//   - unminedParentLanePositions: The lane position of each distinct parent still unmined on
	//     the longest chain, in TxInpoints parent order, 0 for the others; nil when lane input is not
	//     strict or no parent is still unmined. Where the running cap acts block assembly
	//     holds the transaction if such a parent is over the cap
	//
	// Returns:
	//   - bool: True if storage was successful
	//   - error: Any error encountered during storage
	Store(ctx context.Context, hash *chainhash.Hash, fee, size uint64, txInpoints subtree.TxInpoints, validatedHeight uint32, lanePosition uint64, parentLanePositions, unminedParentLanePositions []uint64) (bool, error)

	// RemoveTx removes a transaction from storage.
	//
	// Parameters:
	//   - ctx: Context for cancellation
	//   - hash: Hash of transaction to remove
	//
	// Returns:
	//   - error: Any error encountered during removal
	RemoveTx(ctx context.Context, hash *chainhash.Hash) error
}
