// Package blockchain provides functionality for managing the Bitcoin blockchain within the Teranode system.
//
// The blockchain package is responsible for maintaining the blockchain data structure and state,
// processing new blocks, and providing access to blockchain data through well-defined interfaces.
// This file specifically defines the client interfaces that enable other services to interact
// with the blockchain service in a decoupled manner.
package blockchain

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// Subscriber source identifiers passed to Subscribe(). Services use these
// constants so that callers of GetSubscribers() can reliably detect which
// services are currently connected.
const (
	SubscriberLegacy              = "legacy/manager"
	SubscriberP2P                 = "p2pServer"
	SubscriberUTXOStore           = "UTXOStore"
	SubscriberBlockAssembler      = "BlockAssembler"
	SubscriberBlockValidation     = "blockvalidation"
	SubscriberSubtreeValidation   = "subtreevalidation"
	SubscriberPruner              = "Pruner"
	SubscriberProbe               = "probe"
	SubscriberAssetService        = "AssetService"
	SubscriberUTXOPersister       = "utxo-persister"
	SubscriberFileBlockHeight     = "File BlockHeight"
	SubscriberAssetMainChainCache = "asset-mainchain-cache"
)

// ClientI defines the interface for blockchain client operations.
//
// This interface abstracts the communication with the blockchain service, allowing clients
// to perform operations like adding blocks, retrieving blockchain data, and monitoring the
// blockchain state without directly coupling to the underlying implementation details.
//
// The interface provides methods for:
// - Health checking and monitoring
// - Block addition and retrieval
// - Blockchain statistics and visualization data
// - Notification handling
// - Mining support operations
//
// Implementations of this interface handle the communication details (e.g., gRPC, direct calls)
// while presenting a consistent API to clients.
type ClientI interface {
	// Health checks the health status of the blockchain service.
	//
	// This method performs health checks for both liveness (whether the service is running)
	// and readiness (whether the service and its dependencies are ready to accept requests).
	// The behavior is determined by the checkLiveness parameter.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - checkLiveness: If true, checks only internal service state; if false, checks dependencies too
	//
	// Returns:
	// - HTTP status code (200 for healthy, 503 for unhealthy)
	// - Human-readable status message with health details
	// - Error if the health check encounters an unexpected failure
	Health(ctx context.Context, checkLiveness bool) (int, string, error)

	// AddBlock adds a new block to the blockchain.
	//
	// This method submits a new block to be added to the blockchain, converting the
	// internal model representation to the format required by the blockchain service.
	// It handles serialization of the block data, including header, transactions, and metadata.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - block: The block to be added, containing header, transactions, and metadata
	// - peerID: Identifier of the peer that provided this block (for tracking purposes)
	// - opts: Optional parameters to customize block storage behavior (e.g., mined status, invalid flag)
	//
	// Returns:
	// - Error if the block addition fails, nil on success
	AddBlock(ctx context.Context, block *model.Block, peerID string, opts ...options.StoreBlockOption) error

	// GetNextBlockID retrieves the next available block ID.
	//
	// This method fetches the next block ID that will be assigned to a new block when it is
	// added to the blockchain. This is useful for clients that need to know the upcoming
	// block ID for tracking or logging purposes.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - The next block ID as a uint64
	// - Error if the retrieval fails
	GetNextBlockID(ctx context.Context) (uint64, error)

	// AssignBlockID returns a stable block ID for a given block hash (idempotent per hash).
	AssignBlockID(ctx context.Context, blockHash *chainhash.Hash) (uint64, error)

	// OpenLaneLease opens a lease on a free lane, never 254 or 255, with its first grant. It returns
	// an error when no lane is free, and the caller retries.
	OpenLaneLease(ctx context.Context, holder string) (lane.LeaseID, lane.Grant, error)

	// RenewLaneLease renews a lease and, with WantGrant, records the next grant. A closed lease is
	// answered with Closed set, not an error, and the holder opens a new lease.
	RenewLaneLease(ctx context.Context, r lane.Renewal) (lane.RenewResult, error)

	// ReleaseLaneLease closes a lease cleanly. alreadyClosed reports a lease that was closed before.
	ReleaseLaneLease(ctx context.Context, r lane.Release) (alreadyClosed bool, err error)

	// LaneMapRows returns one block's lane map rows, by lane and first position, each checked by
	// the store; none for a block the map holds no row of. Readers at utxostore_laneMigration
	// shadow load them into their index.
	LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error)

	// InsertLaneMapRows stores the lane map rows of a block already stored, under the ID the store
	// gave it. It refuses a block it does not find stored, or finds stored as invalid. The insert
	// is insert-only: rows that say what is stored write nothing, and rows that differ fail.
	InsertLaneMapRows(ctx context.Context, blockHash *chainhash.Hash, rows []lane.MapRow) error

	// LaneMapRowsEndingAbove returns every lane map row of a lane whose last position is above the
	// position above, from every stored block at maxHeight or below, by block and first position,
	// each checked. A reader passes a lane floor's position minus one, so the rows covering the floor
	// itself come back. above is at most lane.MaxPosition+1; a larger one is refused.
	LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error)

	// LaneHasRowsAtOrBelow reports whether a lane has any lane map row of a stored block at maxHeight
	// or below.
	LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error)

	// InsertLaneFloors stores the lane floors computed at an anchor block already stored. It refuses
	// an anchor it does not find stored, or finds stored as invalid. The insert is insert-only by
	// lane and anchor: a floor that says what is stored writes nothing, and one that differs fails.
	// lateRows is LaneLateRows as read before the floors were computed; a different count now
	// refuses them, since a late row insert may have changed what they fold.
	InsertLaneFloors(ctx context.Context, anchorHash *chainhash.Hash, lateRows uint64, floors []lane.Floor) error

	// LaneLateRows returns how many lane map row inserts so far were for a block at least 100 below
	// the highest stored block. A floor writer reads it before it computes floors.
	LaneLateRows(ctx context.Context) (uint64, error)

	// LaneFloorAnchors returns the lane and anchor of every lane floor whose anchor block is stored
	// at minAnchorHeight or above, without the floors, by lane and newest anchor first. A reader
	// picks each lane's floor from these and reads it with LaneFloor.
	LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error)

	// LaneFloor returns a lane's floor at an anchor block, with its anchor, checked; nil when none is
	// stored or its anchor block is not stored.
	LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error)

	// NewestLaneFloors returns each lane's newest floor anchored below belowHeight, with its anchor,
	// checked, in one call: where a floor calculation starts when each is on its anchor's chain.
	NewestLaneFloors(ctx context.Context, belowHeight uint32) ([]lane.StoredFloor, error)

	// LaneMapRowsEndingAboveFloors returns what LaneMapRowsEndingAbove returns for each of several
	// lanes, in one call, by lane, then block and first position.
	LaneMapRowsEndingAboveFloors(ctx context.Context, bounds []lane.RowsAbove) ([]lane.BlockMapRow, error)

	// LaneCap returns where block assembly's restart window starts for a reload against target with
	// the cap at height (lane.Cap): the cap time, each lane's cap grant chosen by it, the lanes whose
	// hand-outs could not be read, and where utxoset's scan starts. Block assembly's restart dry run at
	// utxostore_laneMigration shadow reads its window from there.
	LaneCap(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error)

	// LaneConversionFinished reports whether the newest recorded historical lane conversion segment
	// is complete, false when none is recorded. At utxostore_laneMigration shadow it makes a
	// process's lane input strict (settings.UtxoStoreSettings.LaneStrict).
	LaneConversionFinished(ctx context.Context) (bool, error)

	// RecordFreshLaneConversion records the historical lane conversion complete, with an empty
	// segment at the genesis block, for a node starting from nothing. It fails while the blockchain
	// store holds any block above genesis or another conversion segment. The caller must first prove
	// the UTXO store holds no record.
	RecordFreshLaneConversion(ctx context.Context) error

	// SendNotification broadcasts a notification to subscribers.
	//
	// This method publishes a notification message to all active subscribers of the
	// blockchain service. Notifications can include events like new blocks, state changes,
	// or other significant blockchain events.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - notification: The notification message to broadcast
	//
	// Returns:
	// - Error if the notification dispatch fails, nil on success
	SendNotification(ctx context.Context, notification *blockchain_api.Notification) error

	// GetBlock retrieves a block by its hash.
	//
	// This method fetches a complete Bitcoin block identified by its hash. The returned
	// block includes the header, transactions, and all associated metadata.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: The hash identifying the target block
	//
	// Returns:
	// - A complete model.Block if found
	// - Error if the block retrieval fails or if no block exists with that hash
	GetBlock(ctx context.Context, blockHash *chainhash.Hash) (*model.Block, error)

	// GetBlocks retrieves multiple blocks starting from a specific hash.
	//
	// This method fetches a sequence of Bitcoin blocks, starting from the block
	// identified by the provided hash. It allows retrieving a batch of consecutive
	// blocks in a single call, which is more efficient than making multiple GetBlock calls.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: The hash of the starting block
	// - numberOfBlocks: Maximum number of blocks to retrieve
	//
	// Returns:
	// - An array of model.Block objects in chain order
	// - Error if the block retrieval fails
	GetBlocks(ctx context.Context, blockHash *chainhash.Hash, numberOfBlocks uint32) ([]*model.Block, error)

	// GetBlockByHeight retrieves a block at a specific height.
	//
	// This method fetches a Bitcoin block at the specified height in the blockchain
	// (distance from the genesis block). This is useful when you need to access a block
	// at a specific position in the chain rather than by its hash.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - height: The target block height (0 = genesis block)
	//
	// Returns:
	// - A complete model.Block if a block exists at the specified height
	// - Error if the block retrieval fails or if no block exists at that height
	GetBlockByHeight(ctx context.Context, height uint32) (*model.Block, error)

	// GetBlockByID retrieves a block by its ID.
	//
	// This method fetches a Bitcoin block using its internal database ID. The ID is a
	// unique identifier assigned by the blockchain service when the block is stored,
	// and is different from the block hash or height.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - id: The database ID of the target block
	//
	// Returns:
	// - A complete model.Block if found
	// - Error if the block retrieval fails or if no block exists with that ID
	GetBlockByID(ctx context.Context, id uint64) (*model.Block, error)

	// GetBlockStats retrieves statistical information about the blockchain.
	//
	// This method collects and returns aggregate statistics about the current state of the
	// blockchain, including information like current height, total blocks, difficulty,
	// and other relevant metrics. This provides a high-level overview of the blockchain
	// state without needing to retrieve individual blocks.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - BlockStats structure containing aggregate blockchain statistics
	// - Error if statistics retrieval fails
	GetBlockStats(ctx context.Context) (*model.BlockStats, error)

	// GetBlockGraphData retrieves data points for blockchain visualization.
	//
	// This method provides time-series data for visualizing blockchain metrics over time,
	// such as block rates, sizes, or transaction counts. The data is sampled according to
	// the specified period to provide an appropriate resolution for graphing.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - periodMillis: Time period in milliseconds between data points
	//
	// Returns:
	// - BlockDataPoints structure containing time-series data for visualization
	// - Error if data retrieval fails
	GetBlockGraphData(ctx context.Context, periodMillis uint64) (*model.BlockDataPoints, error)

	// GetLastNBlocks retrieves the most recent N blocks.
	//
	// This method fetches the most recent blocks in the blockchain, with options to include
	// orphaned blocks and start from a specific height. This is useful for displaying
	// recent blockchain activity or for analysis of recent blocks.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - n: Number of blocks to retrieve
	// - includeOrphans: Whether to include orphaned/invalid blocks in the results
	// - fromHeight: Starting height to retrieve blocks from (0 means from the tip)
	//
	// Returns:
	// - Array of BlockInfo structures with summarized block information
	// - Error if block retrieval fails
	GetLastNBlocks(ctx context.Context, n int64, includeOrphans bool, fromHeight uint32) ([]*model.BlockInfo, error)

	// GetLastNInvalidBlocks retrieves the most recent N blocks that have been marked as invalid.
	//
	// This method fetches the most recent blocks that have been marked as invalid, which can
	// be useful for monitoring and debugging purposes. Invalid blocks are those that were
	// rejected due to consensus rule violations or other validation failures.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - n: Number of invalid blocks to retrieve
	//
	// Returns:
	// - Array of BlockInfo structures with summarized information about invalid blocks
	// - Error if block retrieval fails
	GetLastNInvalidBlocks(ctx context.Context, n int64) ([]*model.BlockInfo, error)

	// GetSuitableBlock finds a suitable block for mining purposes.
	//
	// This method identifies a block that is suitable as a base for mining operations,
	// typically finding the best block to build upon in the current blockchain state.
	// It considers factors like chain position, difficulty, and validity.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block to evaluate or start search from (may be nil to use best block)
	//
	// Returns:
	// - SuitableBlock structure containing information needed for mining
	// - Error if suitable block identification fails
	GetSuitableBlock(ctx context.Context, blockHash *chainhash.Hash) (*model.SuitableBlock, error)

	// GetHashOfAncestorBlock retrieves the hash of an ancestor block at a specific depth.
	//
	// This method traverses the blockchain backward from a specified block to find the hash
	// of an ancestor block at the given depth. This is useful for identifying blocks a specific
	// number of confirmations back from a reference point.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - hash: Hash of the starting block to traverse back from
	// - depth: Number of blocks to go back in the chain (1 = immediate parent)
	//
	// Returns:
	// - Hash of the ancestor block at the specified depth
	// - Error if ancestor lookup fails or if depth exceeds chain length
	GetHashOfAncestorBlock(ctx context.Context, hash *chainhash.Hash, depth int) (*chainhash.Hash, error)

	// GetNextWorkRequired calculates the required proof of work for the next block.
	//
	// This method computes the difficulty target (nBits) that should be used for the next
	// block in the chain based on the difficulty adjustment algorithm. It uses the hash
	// parameter to identify the current tip of the chain to base this calculation on.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - hash: Hash of the current tip block to base the calculation on
	//
	// Returns:
	// - NBit structure containing the difficulty target for the next block
	// - Error if the calculation fails
	GetNextWorkRequired(ctx context.Context, hash *chainhash.Hash, currentBlockTime int64) (*model.NBit, error)

	// GetBlockExists checks if a block exists in the blockchain.
	//
	// This method performs a lightweight existence check for a block with the specified hash,
	// without retrieving the full block data. This is useful for efficient validation of
	// whether a block is already known to the blockchain service.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block to check for existence
	//
	// Returns:
	// - Boolean indicating whether the block exists (true) or not (false)
	// - Error if the check operation fails
	GetBlockExists(ctx context.Context, blockHash *chainhash.Hash) (bool, error)

	// GetBestBlockHeader retrieves the current best block header.
	//
	// This method returns the header of the current tip of the main chain, which represents
	// the most recent valid block with the highest cumulative work. This is a lightweight
	// alternative to retrieving the full best block.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - BlockHeader containing the header data of the best block
	// - BlockHeaderMeta containing additional metadata about the header
	// - Error if the retrieval fails
	GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)

	// GetBestBlockHeaderUncached is GetBestBlockHeader with the blockchain store's response cache
	// left out on both sides, and with the block id filled in on the meta. The cached call can
	// be one block stale in the moment between a block's commit and the cache clear that
	// follows it. The pruner's stamp reads the tip between every store call of a drain, hands
	// the height to a permanent completion record, and asks whether its anchor is still an
	// ancestor of the tip by id, so it takes this call.
	GetBestBlockHeaderUncached(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)

	// GetBlockHeader retrieves a specific block header.
	//
	// This method fetches just the header portion of a block identified by its hash, without
	// retrieving the full block data including transactions. This is a lightweight operation
	// useful for validation and chain navigation purposes.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block whose header should be retrieved
	//
	// Returns:
	// - BlockHeader containing the header data
	// - BlockHeaderMeta containing additional metadata about the header
	// - Error if the header retrieval fails
	GetBlockHeader(ctx context.Context, blockHash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error)

	// GetBlockHeaders retrieves multiple block headers.
	//
	// This method fetches a sequence of block headers starting from the specified hash,
	// retrieving up to the requested number of headers. This is useful for efficiently
	// validating portions of the blockchain without transferring full block data.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the starting block
	// - numberOfHeaders: Maximum number of headers to retrieve
	//
	// Returns:
	// - Array of BlockHeader objects in chain order
	// - Array of corresponding BlockHeaderMeta objects with additional metadata
	// - Error if the header retrieval fails
	GetBlockHeaders(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// GetBlockHeadersByParentLinks retrieves up to numberOfHeaders headers by walking parent links
	// back from blockHash, newest first. It never selects rows by the main-chain flag and never
	// reads or fills a cache. It is the fetch the pruner's stamp builds its chain answer from,
	// because a stale flag must not be able to stall or steer a pass that writes permanent facts.
	GetBlockHeadersByParentLinks(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// GetBlockHeadersToCommonAncestor retrieves headers from target hash back to a common ancestor.
	//
	// This method fetches block headers starting from the target hash and moving backward
	// until it finds a common ancestor with one of the provided locator hashes. This is
	// essential for blockchain synchronization between nodes that may have diverged.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - hashTarget: Hash of the starting block to trace back from
	// - blockLocatorHashes: Array of checkpoint hashes to find a common ancestor with
	//
	// Returns:
	// - Array of BlockHeader objects from target to common ancestor (inclusive)
	// - Array of corresponding BlockHeaderMeta objects with additional metadata
	// - Error if the header retrieval or ancestor finding fails
	GetBlockHeadersToCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []*chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// GetBlockHeadersFromCommonAncestor retrieves headers from a common ancestor to a target hash.
	//
	// This method fetches block headers starting from a common ancestor identified in the block locator
	// on the chain that contains the target hash, moving forward to the target hash.
	// This is useful for retrieving headers in a forward direction from a known point in the chain.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - hashTarget: Hash of the target block to retrieve headers up to
	// - blockLocatorHashes: Array of hashes representing the block locator to find the common ancestor
	// - maxHeaders: Maximum number of headers to retrieve
	//
	// Returns:
	// - Array of BlockHeader objects from common ancestor to target (inclusive)
	// - Array of corresponding BlockHeaderMeta objects with additional metadata
	// - Error if the header retrieval or ancestor finding fails
	GetBlockHeadersFromCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// GetBlockHeadersFromHeight retrieves block headers from a specific height.
	//
	// This method fetches a sequence of block headers starting from the specified height
	// and continuing for the specified limit number of blocks. This allows efficient
	// retrieval of headers based on blockchain position rather than specific hashes.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - height: Starting block height to retrieve headers from
	// - limit: Maximum number of headers to retrieve
	//
	// Returns:
	// - Array of BlockHeader objects in chain order
	// - Array of corresponding BlockHeaderMeta objects with additional metadata
	// - Error if the header retrieval fails
	GetBlockHeadersFromHeight(ctx context.Context, height, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// BlocksBetterThan returns the valid blocks that sort better than after in the order the
	// store picks its best tip by (most chain work, then lowest block id),
	// worst first, at or above minHeight, at most limit of them. When from is not nil it also
	// returns the valid blocks that sort better than or level with from.
	//
	// Without an invalidation the best tip only ever moves to a block that sorts better, so a
	// reader that keeps the key of the last block it handled finds every later best tip here,
	// even one that lost again before it looked. A drop of the tip is recorded in the low-water
	// mark under state key model.BestTipLowWaterStateKey, which the reader passes as from.
	//
	// Returns headers and metadata as slices of the same length, and whether more blocks sort
	// better than the last one returned. Without more, the last block is the best tip at the
	// time of the read, so the reader needs no separate read of the best block header. A page
	// that comes back full reports more, also from a server too old to say.
	BlocksBetterThan(ctx context.Context, after model.BestTipKey, from *model.BestTipKey, minHeight, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, bool, error)

	// ClearBestTipLowWater deletes the best tip's low-water mark if it still holds expected, the
	// bytes the caller read with GetState. A drop recorded since changes the mark, and the delete
	// is then a no-op.
	ClearBestTipLowWater(ctx context.Context, expected []byte) error

	// GetBlockHeadersByHeight retrieves block headers between two heights.
	//
	// This method fetches a sequence of block headers within a specified height range,
	// inclusive of both the start and end heights. This provides an efficient way to
	// retrieve a specific section of the blockchain based on positions rather than hashes.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - startHeight: Lower bound height to start retrieving headers from (inclusive)
	// - endHeight: Upper bound height to retrieve headers until (inclusive)
	//
	// Returns:
	// - Array of BlockHeader objects in ascending height order
	// - Array of corresponding BlockHeaderMeta objects with additional metadata
	// - Error if the header retrieval fails
	GetBlockHeadersByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// GetBlocksByHeight retrieves full blocks between two heights.
	//
	// This method fetches a sequence of complete blocks within a specified height range,
	// inclusive of both the start and end heights. Unlike GetBlockHeadersByHeight which
	// only returns header data, this method provides full block information including
	// subtrees, transactions metadata, and coinbase data needed for operations like
	// subtree searching and detailed block analysis.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - startHeight: Lower bound height to start retrieving blocks from (inclusive)
	// - endHeight: Upper bound height to retrieve blocks until (inclusive)
	//
	// Returns:
	// - Array of complete Block objects in ascending height order
	// - Error if the block retrieval fails
	GetBlocksByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.Block, error)

	// FindBlocksContainingSubtree finds all blocks that contain the specified subtree hash.
	//
	// This method searches through the blockchain to find blocks whose subtree arrays contain
	// the given subtree hash. It's useful for merkle proof construction and subtree tracking.
	// The search is optimized using SQL queries to efficiently scan through blocks.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - subtreeHash: Hash of the subtree to search for
	// - maxBlocks: Maximum number of blocks to search (0 means no limit)
	//
	// Returns:
	// - Array of Block objects containing the specified subtree
	// - Error if the search fails
	FindBlocksContainingSubtree(ctx context.Context, subtreeHash *chainhash.Hash, maxBlocks uint32) ([]*model.Block, error)

	// InvalidateBlock marks a block as invalid.
	//
	// This method flags a block as invalid in the blockchain, which prevents it from being
	// considered part of the main chain. This is used when a block is determined to violate
	// consensus rules or other validation criteria. Invalidating a block also invalidates
	// all of its descendants.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block to mark as invalid
	//
	// Returns:
	// - Error if the invalidation fails, nil on success
	InvalidateBlock(ctx context.Context, blockHash *chainhash.Hash) ([]chainhash.Hash, error)

	// RevalidateBlock restores a previously invalidated block.
	//
	// This method removes the invalid flag from a block that was previously marked as invalid,
	// allowing it to be reconsidered for inclusion in the main chain. This is useful for
	// recovery from false invalidations or after rule changes. Note that revalidating a block
	// does not automatically revalidate its descendants.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block to restore to valid status
	//
	// Returns:
	// - Error if the revalidation fails, nil on success
	RevalidateBlock(ctx context.Context, blockHash *chainhash.Hash) error

	// GetBlockHeaderIDs retrieves block header IDs.
	//
	// This method fetches the internal database IDs for a sequence of block headers starting
	// from the specified hash. These IDs can be used for efficient referencing of blocks
	// in subsequent operations without requiring the full hash.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the starting block
	// - numberOfHeaders: Maximum number of header IDs to retrieve
	//
	// Returns:
	// - Array of uint32 IDs corresponding to the requested blocks
	// - Error if the retrieval fails
	GetBlockHeaderIDs(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]uint32, error)

	// Subscribe creates a subscription to blockchain notifications.
	//
	// This method establishes a subscription for real-time notifications about blockchain
	// events such as new blocks, state changes, and other significant events. The client
	// can process these notifications asynchronously through the returned channel.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - source: Identifier for the subscribing client (for logging and tracking)
	//
	// Returns:
	// - Channel of Notification objects that will receive blockchain events
	// - Error if the subscription creation fails
	Subscribe(ctx context.Context, source string) (chan *blockchain_api.Notification, error)

	// GetSubscribers returns the list of currently active subscriber source strings.
	GetSubscribers(ctx context.Context) ([]string, error)

	// GetState retrieves state data by key.
	//
	// This method fetches arbitrary state data stored under the specified key in the
	// blockchain service's state database. This provides a generic key-value store
	// mechanism for maintaining application state alongside the blockchain.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - key: String identifier for the state data to retrieve
	//
	// Returns:
	// - Byte array containing the stored state data
	// - Error if the state retrieval fails or if the key doesn't exist
	GetState(ctx context.Context, key string) ([]byte, error)

	// SetState stores state data with a key.
	//
	// This method stores arbitrary data under the specified key in the blockchain service's
	// state database. This provides a generic key-value store mechanism for maintaining
	// application state alongside the blockchain. If the key already exists, its value
	// will be overwritten.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - key: String identifier under which to store the data
	// - data: Byte array containing the state data to store
	//
	// Returns:
	// - Error if the state storage fails, nil on success
	SetState(ctx context.Context, key string, data []byte) error

	// SetBlockMinedSet marks a block as mined.
	//
	// This method updates the blockchain database to indicate that a specific block has
	// been successfully mined. This status can affect how the block is treated in consensus
	// and can trigger related processes like block propagation and reward accounting.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block to mark as mined
	// - minedSetGeneration: BlockHeaderMeta.MinedSetGeneration read from GetBlockHeader
	//   when the caller's tagging run started. The write is refused if it has moved since,
	//   because ClearBlockMinedSet, InvalidateBlock or RevalidateBlock cleared mined_set so
	//   the block is processed again.
	//
	// Returns:
	// - errors.ErrStateError if the block's mined_set generation no longer equals minedSetGeneration
	// - Error if the operation fails, nil on success
	SetBlockMinedSet(ctx context.Context, blockHash *chainhash.Hash, minedSetGeneration uint64) error

	// ClearBlockMinedSet resets the mined_set flag to false for a block.
	//
	// This method resets a block's mined_set flag, triggering background job processing
	// to re-evaluate and update transaction states. Used during fork handling when blocks
	// move from the main chain to a side chain, ensuring transactions are correctly marked
	// as unmined and allowing the background job to re-process them based on current chain state.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block to reset
	//
	// Returns:
	// - Error if the operation fails, nil on success
	ClearBlockMinedSet(ctx context.Context, blockHash *chainhash.Hash) error

	// GetBlockIsMined retrieves whether a block has been marked as mined
	//
	// This method checks if a specific block has been flagged as successfully mined
	// in the blockchain database. This status information is useful for mining coordination
	// and validation processes.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block to check mining status for
	//
	// Returns:
	// - Boolean indicating whether the block has been mined (true) or not (false)
	// - Error if the status check fails
	GetBlockIsMined(ctx context.Context, blockHash *chainhash.Hash) (bool, error)

	// GetBlocksMinedNotSet retrieves blocks not marked as mined.
	//
	// This method fetches information about blocks that are present in the blockchain
	// but have not yet been flagged as successfully mined. This is useful for identifying
	// blocks that may need mining status updates or for mining coordination.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - Array of Block structures containing blocks not marked as mined
	// - Error if the retrieval fails
	GetBlocksMinedNotSet(ctx context.Context) ([]*model.Block, error)

	// SetBlockSubtreesSet marks a block as having its subtrees set
	//
	// This method updates the blockchain database to indicate that the subtree hash structure
	// for a specific block has been properly set. Subtree hashes are important for efficient
	// validation and transaction lookup in the BSV Blockchain architecture.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block to mark as having subtrees set
	//
	// Returns:
	// - Error if the operation fails, nil on success
	SetBlockSubtreesSet(ctx context.Context, blockHash *chainhash.Hash) error

	// SetBlockProcessedAt sets or clears the processed_at timestamp for a block.
	//
	// This method updates the timestamp indicating when a block was fully processed by the system.
	// This information is useful for tracking processing latency and debugging. The optional clear
	// parameter allows removing the timestamp instead of setting it.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block to update the processed_at timestamp for
	// - clear: Optional boolean parameter - if true, clears the timestamp instead of setting it
	//
	// Returns:
	// - Error if the timestamp update fails, nil on success
	SetBlockProcessedAt(ctx context.Context, blockHash *chainhash.Hash, clear ...bool) error

	// SetBlockPersistedAt sets the persisted_at timestamp for a block.
	//
	// This method updates the timestamp indicating when a block was persisted to blob storage.
	// This information is used by the block persister to track which blocks have been persisted.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHash: Hash of the block to update the persisted_at timestamp for
	//
	// Returns:
	// - Error if the timestamp update fails, nil on success
	SetBlockPersistedAt(ctx context.Context, blockHash *chainhash.Hash) error

	// GetBlocksNotPersisted retrieves blocks that haven't been persisted to blob storage yet.
	//
	// This method fetches blocks where persisted_at IS NULL and invalid = false, ordered by
	// height ascending. The limit parameter controls the maximum number of blocks returned
	// per call, which is useful for batching persistence operations.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - limit: Maximum number of blocks to retrieve
	//
	// Returns:
	// - Array of Block structures containing blocks not yet persisted
	// - Error if the retrieval fails
	GetBlocksNotPersisted(ctx context.Context, limit int) ([]*model.Block, error)

	// GetBlocksSubtreesNotSet retrieves blocks with unset subtrees.
	//
	// This method fetches information about blocks for which the subtree hash structure
	// has not yet been established. This is useful for identifying blocks that need
	// subtree processing as part of maintaining the blockchain's advanced data structures.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - Array of Block structures containing blocks with unset subtrees
	// - Error if the retrieval fails
	GetBlocksSubtreesNotSet(ctx context.Context) ([]*model.Block, error)

	// GetBestHeightAndTime retrieves the current best height and time.
	//
	// This method returns the current best block height and its timestamp in the blockchain.
	// This information is essential for determining the current state of the blockchain
	// and for synchronization processes.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - The height of the current best block as a uint32
	// - The timestamp of the current best block as a uint32 (Unix time)
	// - Error if the retrieval fails
	GetBestHeightAndTime(ctx context.Context) (uint32, uint32, error)

	// CheckBlockIsInCurrentChain checks if blocks are in the current chain.
	//
	// This method determines whether blocks with the specified IDs are part of the
	// current active blockchain (main chain) or if they belong to a side chain or are invalid.
	// This is important for validation and for determining the canonical state of the blockchain.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockIDs: Array of block IDs to check
	//
	// Returns:
	// - Boolean indicating whether ANY of the blocks is in the main chain (true) or none is (false).
	//   Callers rely on this any-of semantics; an empty blockIDs slice returns false.
	// - Error if the check operation fails
	CheckBlockIsInCurrentChain(ctx context.Context, blockIDs []uint32) (bool, error)

	// CheckBlockIsAncestorOfBlock checks if any of the given block IDs are ancestors of the block with the given hash.
	//
	// This is used for double-spend detection on fork blocks where we need to check against
	// the fork's ancestor chain rather than the main chain. When processing a fork block,
	// we need to verify that transactions were not already mined in ancestor blocks of that
	// specific fork, not the main chain. This allows the same transaction to legitimately
	// exist in blocks on different competing chains.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockIDs: Array of block IDs to check for ancestry
	// - blockHash: Hash of the block to check ancestry against
	//
	// Returns:
	// - Boolean indicating whether any of the block IDs are ancestors of the specified block
	// - Error if the check operation fails
	CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error)

	// GetChainTips retrieves information about all known tips in the block tree.
	//
	// This method returns a list of all chain tips, including the main chain tip and any
	// orphaned branches. For each tip, it provides the height, hash, branch length from
	// the main chain, and validation status. This is essential for fork detection and
	// blockchain monitoring.
	//
	// The main chain tip will have branchlen=0 and status="active". Side chain tips
	// will have branchlen>0 indicating how many blocks back the fork occurred, with
	// status indicating their validation state ("valid-fork", "valid-headers",
	// "headers-only", or "invalid").
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - Array of ChainTip structures containing information about each tip
	// - Error if the retrieval fails
	GetChainTips(ctx context.Context) ([]*model.ChainTip, error)

	// FSM related endpoints
	//
	// GetFSMCurrentState retrieves the current state of the Finite State Machine.
	//
	// This method returns the current state of the blockchain's Finite State Machine (FSM),
	// which governs the operational state and transitions of the blockchain service.
	// The FSM represents different states such as initialization, normal operation,
	// synchronization, or recovery.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - Pointer to FSMStateType representing the current state of the blockchain FSM
	// - Error if the state retrieval fails
	GetFSMCurrentState(ctx context.Context) (*FSMStateType, error)
	// IsFSMCurrentState checks if the FSM is in a specific state.
	//
	// This method compares the current state of the blockchain FSM with the provided state
	// to determine if they match. This is useful for conditional logic based on the FSM state.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - state: The FSMStateType to check against the current state
	//
	// Returns:
	// - Boolean indicating whether the FSM is in the specified state (true) or not (false)
	// - Error if the state check fails
	IsFSMCurrentState(ctx context.Context, state FSMStateType) (bool, error)

	// WaitForFSMtoTransitionToGivenState blocks until the FSM transitions to the specified state.
	//
	// This method waits synchronously until the blockchain FSM reaches the specified state.
	// It is useful for coordinating operations that depend on specific blockchain states.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - state: The FSMStateType to wait for
	//
	// Returns:
	// - Error if the wait operation fails or times out
	WaitForFSMtoTransitionToGivenState(context.Context, FSMStateType) error

	// GetFSMCurrentStateForE2ETestMode retrieves the current FSM state for E2E testing.
	//
	// This method returns the current state of the blockchain FSM specifically for use in
	// end-to-end testing scenarios. It may bypass certain checks or validations that
	// would be performed in production environments.
	//
	// Returns:
	// - FSMStateType representing the current state of the blockchain FSM
	GetFSMCurrentStateForE2ETestMode() FSMStateType

	// WaitUntilFSMTransitionFromIdleState blocks until the FSM transitions from idle state.
	//
	// This method waits synchronously until the blockchain FSM transitions out of the idle state
	// to any other state. This is useful for operations that should only proceed after the
	// blockchain service has become active.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - Error if the wait operation fails or times out
	WaitUntilFSMTransitionFromIdleState(ctx context.Context) error

	// IsFullyReady checks if the blockchain service is fully operational.
	//
	// This method verifies that the blockchain service is ready for normal operations,
	// which includes both the FSM being in a non-IDLE state and the subscription
	// infrastructure being fully initialized. Services should use this method to
	// determine if they can safely proceed with blockchain operations and establish
	// reliable subscriptions.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - Boolean indicating whether the blockchain service is fully ready (true) or not (false)
	// - Error if the readiness check fails
	IsFullyReady(ctx context.Context) (bool, error)

	// Run initiates the normal operation of the blockchain service.
	//
	// This method starts the blockchain service in its standard operational mode,
	// processing blocks, validating transactions, and maintaining the blockchain state.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - source: Identifier for the source requesting the service to run
	//
	// Returns:
	// - Error if the service fails to start or encounters a critical issue
	Run(ctx context.Context, source string) error

	// CatchUpBlocks requests automatic synchronization with peer nodes.
	// It refuses operator IDLE; explicit resume uses SendFSMEvent(CATCHUPBLOCKS).
	//
	// This method initiates a process to catch up with the latest blocks from the network,
	// downloading and validating any blocks that are missing from the local blockchain.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - Error if the catch-up process fails
	CatchUpBlocks(ctx context.Context) error

	// ReportPeerFailure notifies the blockchain service about peer download failures.
	//
	// This method allows other services (like block validation, subtree validation) to report
	// when a peer fails to provide data correctly. The blockchain service broadcasts this to
	// subscribers (like P2P) who can take action such as switching to a different peer.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - hash: Hash of the block/subtree/tx being processed when the failure occurred
	// - peerID: Identifier of the failing peer
	// - failureType: Type of failure (e.g., "catchup", "subtree", "block")
	// - reason: Description of the failure
	//
	// Returns:
	// - Error if the notification fails
	ReportPeerFailure(ctx context.Context, hash *chainhash.Hash, peerID string, failureType string, reason string) error

	// Idle transitions the blockchain service to an idle state.
	//
	// This method puts the blockchain service into an idle state where it maintains
	// minimal activity and resource usage while still being responsive to commands.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	//
	// Returns:
	// - Error if the transition to idle state fails
	Idle(ctx context.Context) error
	// SendFSMEvent sends an event to the FSM to trigger a state transition.
	//
	// This method sends the specified event to the blockchain's Finite State Machine,
	// potentially causing a state transition according to the FSM's rules. This is used
	// to control the lifecycle and behavior of the blockchain service.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - event: The event to trigger, which should be a valid FSM event for the current state
	//
	// Returns:
	// - Error if the event triggering fails or if the event is invalid for the current state
	SendFSMEvent(ctx context.Context, event FSMEventType) error

	//
	// Legacy endpoints
	//

	// GetBlockLocator retrieves a block locator for blockchain synchronization.
	//
	// This method generates a block locator, which is a compact representation of the
	// blockchain's structure used for efficient synchronization between nodes. The locator
	// contains hashes spaced exponentially further apart moving from the tip backward,
	// allowing quick identification of common ancestors.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blockHeaderHash: Hash of the starting block header for locator generation
	// - blockHeaderHeight: Height of the starting block header
	//
	// Returns:
	// - Array of hashes forming the block locator sequence
	// - Error if the locator generation fails
	GetBlockLocator(ctx context.Context, blockHeaderHash *chainhash.Hash, blockHeaderHeight uint32) ([]*chainhash.Hash, error)

	// LocateBlockHeaders locates block headers using a block locator.
	//
	// This method uses a block locator to efficiently find where two blockchain states
	// diverge, and then returns headers starting from that point. This is essential for
	// blockchain synchronization protocols that need to identify and retrieve only
	// the missing or divergent portions of the chain.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - locator: Array of block hashes forming a locator sequence
	// - hashStop: Hash at which to stop returning headers, or nil to return maximum allowed
	// - maxHashes: Maximum number of headers to return
	//
	// Returns:
	// - Array of BlockHeader objects from divergence point to hashStop or chain tip
	// - Error if the header location or retrieval fails
	LocateBlockHeaders(ctx context.Context, locator []*chainhash.Hash, hashStop *chainhash.Hash, maxHashes uint32) ([]*model.BlockHeader, error)

	//
	// Blob deletion scheduling methods
	//

	// ScheduleBlobDeletion schedules a blob for deletion at a specific block height.
	//
	// This method registers a blob to be deleted when the blockchain reaches the specified
	// height. The pruner service will query for pending deletions and execute them.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blobKey: The key identifying the blob to delete
	// - fileType: The file type (e.g., "tx", "subtree", "block")
	// - storeType: The blob store type (TXSTORE, SUBTREESTORE, etc.)
	// - deleteAtHeight: The blockchain height at which to delete the blob
	//
	// Returns:
	// - Deletion ID and success status
	// - Error if scheduling fails
	ScheduleBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType, deleteAtHeight uint32) (int64, bool, error)

	// CancelBlobDeletion cancels a previously scheduled blob deletion.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - blobKey: The key of the blob
	// - fileType: The file type of the blob
	// - storeType: The type of blob store
	//
	// Returns:
	// - cancelled: True if the deletion was found and cancelled
	// - Error if cancellation fails
	CancelBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType) (bool, error)

	// ExtendBlobDeletion moves the blob's scheduled deletion to deleteAtHeight, unless it is already due
	// later, when it keeps that height. Unlike ScheduleBlobDeletion it never schedules one, so a blob
	// made permanent with CancelBlobDeletion stays permanent.
	//
	// Returns:
	// - extended: True if the blob has a scheduled deletion, moved or kept; false if it has none
	// - Error if the update fails
	ExtendBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType, deleteAtHeight uint32) (bool, error)

	// ListScheduledDeletions lists scheduled blob deletions with optional filtering.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - minHeight: Minimum delete-at height (0 = no minimum)
	// - maxHeight: Maximum delete-at height (0 = no maximum)
	// - storeType: Filter by store type (only applied if filterByStore is true)
	// - filterByStore: Whether to filter by store type
	// - limit: Maximum number of results (0 = default)
	// - offset: Number of results to skip
	//
	// Returns:
	// - Array of scheduled deletions
	// - Total count of matching deletions
	// - Error if query fails
	ListScheduledDeletions(ctx context.Context, minHeight, maxHeight uint32, storeType storetypes.BlobStoreType, filterByStore bool, limit, offset int) ([]*blockchain_api.ScheduledDeletion, int, error)

	// GetPendingBlobDeletions retrieves blob deletions ready for processing at a specific height.
	//
	// This method is used by the pruner service to query for blobs that are ready to be deleted.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - height: The current blockchain height
	// - limit: Maximum number of deletions to retrieve
	//
	// Returns:
	// - Array of scheduled deletions ready for processing
	// - Error if query fails
	GetPendingBlobDeletions(ctx context.Context, height uint32, limit int) ([]*blockchain_api.ScheduledDeletion, error)

	// RemoveBlobDeletion removes a blob deletion from the schedule.
	//
	// This method is called after a blob has been successfully deleted.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - deletionID: The ID of the deletion to remove
	//
	// Returns:
	// - Error if removal fails
	RemoveBlobDeletion(ctx context.Context, deletionID int64) error

	// IncrementBlobDeletionRetry increments the retry counter for a failed blob deletion.
	//
	// This method is called when a blob deletion fails, to track retry attempts.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - deletionID: The ID of the deletion that failed
	// - maxRetries: Maximum number of retries allowed
	//
	// Returns:
	// - shouldRemove: True if max retries exceeded and deletion should be abandoned
	// - newRetryCount: The updated retry count
	// - Error if update fails
	IncrementBlobDeletionRetry(ctx context.Context, deletionID int64, maxRetries int) (bool, int, error)

	// CompleteBlobDeletions completes multiple blob deletions in a single batch call.
	//
	// This is more efficient than calling RemoveBlobDeletion multiple times,
	// reducing network overhead when processing many deletions.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - completedIDs: IDs of successfully deleted blobs
	// - failedIDs: IDs of deletions that failed (will increment retry count)
	// - maxRetries: Maximum retries for failed deletions
	//
	// Returns:
	// - removedCount: Number of deletions removed from queue
	// - retryIncrementedCount: Number of deletions with incremented retry count
	// - Error if operation fails
	CompleteBlobDeletions(ctx context.Context, completedIDs []int64, failedIDs []int64, maxRetries int) (int, int, error)

	// AcquireBlobDeletionBatch acquires a batch of deletions with locking.
	//
	// This method uses SELECT...FOR UPDATE SKIP LOCKED to ensure only one
	// pruner processes each batch, preventing duplicate deletion attempts.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - height: Current blockchain height
	// - limit: Maximum number of deletions to acquire
	// - lockTimeoutSeconds: How long to hold the lock (0 = default 300s)
	// - excludeStoreTypes: store types to leave out of the batch (nil = none); a service that predates this parameter ignores it, so a caller must still cope with rows of an excluded type
	//
	// Returns:
	// - batchToken: Token to use when completing the batch
	// - deletions: Array of scheduled deletions to process
	// - Error if acquisition fails
	AcquireBlobDeletionBatch(ctx context.Context, height uint32, limit int, lockTimeoutSeconds int, excludeStoreTypes []storetypes.BlobStoreType) (string, []*blockchain_api.ScheduledDeletion, error)

	// CompleteBlobDeletionBatch completes a previously acquired batch.
	//
	// This reports all results for a batch acquired via AcquireBlobDeletionBatch.
	//
	// Parameters:
	// - ctx: Context for the operation with timeout and cancellation support
	// - batchToken: Token from AcquireBlobDeletionBatch
	// - completedIDs: IDs of successfully deleted blobs
	// - failedIDs: IDs of deletions that failed
	// - maxRetries: Maximum retries for failed deletions
	//
	// Returns:
	// - Error if completion fails or token is invalid
	CompleteBlobDeletionBatch(ctx context.Context, batchToken string, completedIDs []int64, failedIDs []int64, maxRetries int) error

	// GetMedianTimePastForHeights returns the Median Time Past (MTP) for one or more block heights.
	// MTP is defined as the median of the timestamps of the previous 11 blocks (BIP113).
	//
	// BIP113 (Median Time Past) was activated as part of the CSV softfork at a specific block height
	// on each network (mainnet: 419328, testnet3: 770112, etc.). Before this activation height,
	// MTP was not used and this function returns 0 for those heights.
	//
	// Parameters:
	// - ctx: Context for the operation
	// - heights: Array of block heights to get MTP for
	//
	// Returns:
	// - []uint32: Array of MTP values corresponding to input heights (0 for height < CSVHeight or height < 11)
	// - error: Error if block headers cannot be retrieved or MTP cannot be calculated
	//
	// Note: MTP of block N is the median of timestamps from blocks [N-11, N-1] (previous 11 blocks).
	GetMedianTimePastForHeights(ctx context.Context, heights []uint32) ([]uint32, error)

	// GetMedianTimePastRange returns the MTP values for all blocks in [fromHeight, toHeight].
	// Returns a dense slice where result[i] = MTP for height (fromHeight + i),
	// so len(result) == toHeight - fromHeight + 1.
	//
	// This is more efficient than GetMedianTimePastForHeights for contiguous ranges
	// because it avoids constructing and transmitting a full heights array.
	// Used for bulk pre-loading the in-memory MTP store at validator startup and
	// for extending it when new block heights are encountered.
	//
	// Parameters:
	// - ctx: Context for the operation
	// - fromHeight: Start of the height range (inclusive)
	// - toHeight: End of the height range (inclusive); must be >= fromHeight
	//
	// Returns:
	// - []uint32: Dense slice of MTP values indexed from fromHeight
	// - error: Error if block headers cannot be retrieved
	GetMedianTimePastRange(ctx context.Context, fromHeight, toHeight uint32) ([]uint32, error)
}

const notImplemented = "not implemented"
