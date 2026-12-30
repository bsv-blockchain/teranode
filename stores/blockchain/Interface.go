// Package blockchain provides interfaces and implementations for blockchain data storage and retrieval.
// It offers a comprehensive API for storing, retrieving, and managing blockchain data including blocks,
// headers, transactions, and chain state information.
//
// The package follows a layered architecture with a core interface (Store) that defines all blockchain
// operations, with implementations for different storage backends including SQL databases.
// It integrates with other components of the Teranode system while maintaining storage abstraction.
//
// Package Organization:
// - Interface.go: Defines the core Store interface that all implementations must satisfy
// - mock.go: Provides an in-memory implementation for testing purposes
// - sql/: Contains SQL-based implementations supporting PostgreSQL and SQLite
// - options/: Defines functional options for configuring blockchain operations
//
// Implementation Patterns:
// - Repository pattern: Abstracts storage operations behind a common interface
// - Functional options: Provides flexible configuration without breaking API compatibility
// - Caching strategies: Improves performance for frequently accessed data
// - Context-based operations: Supports cancellation and timeouts for all operations
//
// Key Features:
// - Block and header storage and retrieval by hash, height, or other criteria
// - Chain state tracking (best chain, orphans, invalid blocks)
// - Support for chain reorganization
// - Performance optimizations through multi-level caching
// - Transaction data management and indexing
// - Blockchain analysis and statistics
// - Health monitoring and diagnostics
package blockchain

import (
	"context"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/stores/blob/file"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/usql"
)

// Store defines the interface for blockchain data storage and retrieval operations.
// It provides methods for managing blocks, headers, and blockchain state.
type Store interface {
	// Health checks the health status of the store.
	// Parameters:
	//   - ctx: Context for the operation
	//   - checkLiveness: Boolean flag to determine if liveness should be checked
	// Returns: status code, status message, and any error encountered
	Health(ctx context.Context, checkLiveness bool) (int, string, error)

	// Close releases the resources held by the store (background goroutines,
	// caches, and the underlying DB handle). Implementations that hold no
	// closable resource may be a no-op. It is called once during daemon
	// shutdown by daemon.closeStores.
	// Parameters:
	//   - ctx: Context for the operation
	// Returns: Any error encountered while closing
	Close(ctx context.Context) error

	// GetDB returns the underlying SQL database instance.
	GetDB() *usql.DB

	// GetDBEngine returns the SQL engine type being used.
	GetDBEngine() util.SQLEngine

	// GetHeader retrieves a block header by its hash.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to retrieve
	// Returns: BlockHeader and any error encountered
	GetHeader(ctx context.Context, blockHash *chainhash.Hash) (*model.BlockHeader, error)

	// GetBlock retrieves a block by its hash.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to retrieve
	// Returns: Block, block height, and any error encountered
	GetBlock(ctx context.Context, blockHash *chainhash.Hash) (*model.Block, uint32, error)

	// GetBlocks retrieves multiple blocks starting from a specific hash.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Starting block hash
	//   - numberOfBlocks: Number of blocks to retrieve
	// Returns: Slice of blocks and any error encountered
	GetBlocks(ctx context.Context, blockHash *chainhash.Hash, numberOfBlocks uint32) ([]*model.Block, error)

	// GetBlockByHeight retrieves a block at a specific height.
	// Parameters:
	//   - ctx: Context for the operation
	//   - height: Block height
	// Returns: Block and any error encountered
	GetBlockByHeight(ctx context.Context, height uint32) (*model.Block, error)
	GetBlockByID(ctx context.Context, id uint64) (*model.Block, error)

	// GetNextBlockID retrieves the next available block ID.
	// Parameters:
	//   - ctx: Context for the operation
	// Returns: next block ID and any error encountered
	GetNextBlockID(ctx context.Context) (uint64, error)

	// AssignBlockID returns a stable block ID for the given block hash: repeated
	// calls for the same hash (and concurrent callers) return the same id, and a
	// committed block returns its authoritative id. Used by ingestion paths so a
	// block's UTXO mined-info and its committed row share one id.
	AssignBlockID(ctx context.Context, blockHash *chainhash.Hash) (uint64, error)

	// GetBlockInChainByHeightHash retrieves a block at a specific height in a chain determined by the start hash. This is useful for getting the block at a given height in a chain that may have a different tip.
	// Parameters:
	//   - ctx: Context for the operation
	//   - height: Block height
	//   - startHash: Hash determining the chain
	// Returns: Block, boolean indicating success, and any error encountered
	GetBlockInChainByHeightHash(ctx context.Context, height uint32, startHash *chainhash.Hash) (*model.Block, bool, error)

	// MainChainBlockHashesByHeights returns the hash of the main-chain block at
	// each requested height, but only when startHash is itself on the main
	// chain. The height ceiling is derived from startHash's own height (results
	// are constrained to ancestors-of-or-equal-to startHash), so the result
	// matches a recursive walk anchored at startHash. Returns ok=false (nil
	// error) when startHash is a fork tip, the store is mid-rebuild, unknown, or
	// any requested height is missing, so the caller can fall back to a
	// per-height chain walk.
	// Parameters:
	//   - ctx: Context for the operation
	//   - startHash: Hash identifying the chain (must be on the main chain for the fast path)
	//   - heights: Heights to fetch (must be <= startHash's height)
	// Returns: map of height to block hash, ok flag, and any error encountered
	MainChainBlockHashesByHeights(ctx context.Context, startHash *chainhash.Hash, heights []uint32) (map[uint32]*chainhash.Hash, bool, error)

	// GetBlockStats retrieves statistical information about blocks.
	// Parameters:
	//   - ctx: Context for the operation
	// Returns: BlockStats and any error encountered
	GetBlockStats(ctx context.Context) (*model.BlockStats, error)

	// GetBlockGraphData retrieves block graph data for a specific time period.
	// Parameters:
	//   - ctx: Context for the operation
	//   - periodMillis: Time period in milliseconds
	// Returns: BlockDataPoints and any error encountered
	GetBlockGraphData(ctx context.Context, periodMillis uint64) (*model.BlockDataPoints, error)

	// GetLastNBlocks retrieves the last N blocks from the chain.
	// Parameters:
	//   - ctx: Context for the operation
	//   - n: Number of blocks to retrieve
	//   - includeOrphans: Whether to include orphaned blocks
	//   - fromHeight: Starting height for retrieval
	// Returns: Slice of BlockInfo and any error encountered
	GetLastNBlocks(ctx context.Context, n int64, includeOrphans bool, fromHeight uint32) ([]*model.BlockInfo, error)

	// GetLastNInvalidBlocks retrieves the last N blocks that were marked as invalid.
	// Parameters:
	//   - ctx: Context for the operation
	//   - n: Number of invalid blocks to retrieve
	// Returns: Slice of BlockInfo and any error encountered
	GetLastNInvalidBlocks(ctx context.Context, n int64) ([]*model.BlockInfo, error)

	// GetSuitableBlock retrieves a suitable block starting from the given hash.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Starting block hash
	// Returns: SuitableBlock and any error encountered
	GetSuitableBlock(ctx context.Context, blockHash *chainhash.Hash) (*model.SuitableBlock, error)

	// GetHashOfAncestorBlock retrieves the hash of an ancestor block at a specific depth.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Starting block hash
	//   - depth: Depth of the ancestor
	// Returns: Hash of the ancestor block and any error encountered
	GetHashOfAncestorBlock(ctx context.Context, blockHash *chainhash.Hash, depth int) (*chainhash.Hash, error)

	// GetLatestBlockHeaderFromBlockLocator retrieves the latest block header from a block locator.
	// Parameters:
	//   - ctx: Context for the operation
	//   - bestBlockHash: The best block hash to start the search from, backwards through the blockchain
	//   - blockLocator: Slice of block hashes representing the locator
	// Returns: BlockHeader, BlockHeaderMeta, and any error encountered
	GetLatestBlockHeaderFromBlockLocator(ctx context.Context, bestBlockHash *chainhash.Hash, blockLocator []chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error)

	// GetBlockHeadersFromOldest retrieves block headers starting from the oldest block.
	// This method is used to retrieve headers in a chain from the oldest block to the newest.
	// Parameters:
	//   - ctx: Context for the operation
	//   - chainTipHash: Hash of the current chain tip, used to determine the valid chain
	//   - targetHash: Starting block hash
	//   - numberOfHeaders: Number of headers to retrieve
	// Returns: Slice of BlockHeaders, slice of BlockHeaderMetas, and any error
	GetBlockHeadersFromOldest(ctx context.Context, chainTipHash, targetHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// GetBlockExists checks if a block exists in the store.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to check
	// Returns: Boolean indicating existence and any error encountered
	GetBlockExists(ctx context.Context, blockHash *chainhash.Hash) (bool, error)

	// GetBlockHeight retrieves the height of a block.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block
	// Returns: Block height and any error encountered
	GetBlockHeight(ctx context.Context, blockHash *chainhash.Hash) (uint32, error)

	// StoreBlock stores a new block in the database.
	// Parameters:
	//   - ctx: Context for the operation
	//   - block: Block to store
	//   - peerID: ID of the peer that provided the block
	//   - opts: Optional store block options
	// If the block's hash is already stored, an id passed with options.WithID is
	// not checked and StoreBlock returns ErrBlockExists. Otherwise the id must not
	// be one another stored block has, and must be the one AssignBlockID reserved
	// for the block's hash. If the reservation is gone (a rewind, an id-order drop, or an
	// older build's age sweep), the id must
	// not be reserved for another hash and must already have been issued by the id
	// sequence. Otherwise StoreBlock returns a StorageError and writes no row.
	// Returns: Block ID, height, and any error encountered
	StoreBlock(ctx context.Context, block *model.Block, peerID string, opts ...options.StoreBlockOption) (ID uint64, height uint32, err error)

	// GetBestBlockHeader retrieves the header of the best block in the chain.
	// Parameters:
	//   - ctx: Context for the operation
	// Returns: BlockHeader, BlockHeaderMeta, and any error encountered
	GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)

	// GetBestBlockHeaderUncached is GetBestBlockHeader with the response cache left out on both
	// sides: it neither reads the cache nor fills it, and the meta carries the block id. A block
	// store clears the cache only after its own commit, so the cached call can be one block
	// stale. The pruner's stamp reads the tip between every store call of a drain and writes
	// the height into a permanent completion record, so it takes this call.
	GetBestBlockHeaderUncached(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)

	// GetBlockHeader retrieves a block header by its hash.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block
	// Returns: BlockHeader, BlockHeaderMeta, and any error encountered
	GetBlockHeader(ctx context.Context, blockHash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error)

	// GetBlockHeaders retrieves multiple block headers starting from a specific hash.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Starting block hash
	//   - numberOfHeaders: Number of headers to retrieve
	// Returns: Slice of BlockHeaders, slice of BlockHeaderMetas, and any error encountered
	GetBlockHeaders(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// GetBlockHeadersByParentLinks retrieves up to numberOfHeaders headers by walking parent links
	// back from blockHash, newest first. Unlike GetBlockHeaders it never selects rows by the
	// on_main_chain flag and never consults or fills a cache, so a stale flag cannot change its
	// answer and a caller that proves the result by hash linkage proves the chain itself.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Starting block hash
	//   - numberOfHeaders: Number of headers to retrieve
	// Returns: Slice of BlockHeaders, slice of BlockHeaderMetas, and any error encountered
	GetBlockHeadersByParentLinks(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// GetBlockHeadersFromHeight retrieves block headers starting from a specific height.
	// Parameters:
	//   - ctx: Context for the operation
	//   - height: Starting height
	//   - limit: Maximum number of headers to retrieve
	// Returns: Slice of BlockHeaders, slice of BlockHeaderMetas, and any error encountered
	GetBlockHeadersFromHeight(ctx context.Context, height, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// BlocksBetterThan returns the valid blocks that sort better than after in the order the
	// best tip is picked by (chain_work DESC, id ASC), worst first. When from is not
	// nil it also returns the valid blocks that sort better than or level with from.
	// Parameters:
	//   - ctx: Context for the operation
	//   - after: Return blocks that sort better than this
	//   - from: Optional; also return blocks that sort better than or level with this
	//   - minHeight: Skip blocks below this height
	//   - limit: Maximum number of blocks to return
	// Returns: BlockHeaders and BlockHeaderMetas of the same length, and any error encountered
	BlocksBetterThan(ctx context.Context, after model.BestTipKey, from *model.BestTipKey, minHeight, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// ClearBestTipLowWater deletes the best tip's low-water mark (state key
	// model.BestTipLowWaterStateKey) if it still holds expected. A drop recorded after the
	// caller read the mark changes it, and the delete is then a no-op.
	ClearBestTipLowWater(ctx context.Context, expected []byte) error

	// GetBlockHeadersByHeight retrieves block headers between two heights.
	// Parameters:
	//   - ctx: Context for the operation
	//   - startHeight: Starting height
	//   - endHeight: Ending height
	// Returns: Slice of BlockHeaders, slice of BlockHeaderMetas, and any error encountered
	GetBlockHeadersByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)

	// GetBlocksByHeight retrieves full blocks between two heights.
	// Parameters:
	//   - ctx: Context for the operation
	//   - startHeight: Starting height (inclusive)
	//   - endHeight: Ending height (inclusive)
	// Returns: Slice of full Blocks and any error encountered
	GetBlocksByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.Block, error)

	// FindBlocksContainingSubtree finds all blocks that contain the specified subtree hash.
	// This method searches through the blockchain to find blocks whose subtree arrays contain
	// the given subtree hash. It's useful for merkle proof construction and subtree tracking.
	// Parameters:
	//   - ctx: Context for the operation
	//   - subtreeHash: Hash of the subtree to search for
	//   - maxBlocks: Maximum number of blocks to search (0 means no limit)
	// Returns: Slice of blocks containing the subtree and any error encountered
	FindBlocksContainingSubtree(ctx context.Context, subtreeHash *chainhash.Hash, maxBlocks uint32) ([]*model.Block, error)

	// InvalidateBlock marks a block as invalid.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to invalidate
	// Returns: Any error encountered
	InvalidateBlock(ctx context.Context, blockHash *chainhash.Hash) ([]chainhash.Hash, error)

	// RevalidateBlock marks a previously invalidated block as valid.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to revalidate
	// Returns: Any error encountered
	RevalidateBlock(ctx context.Context, blockHash *chainhash.Hash) error

	// DeleteBlock physically removes a single block row from the store.
	// The caller is responsible for ordering deletes so that no surviving row's
	// parent_id references a deleted block (i.e. delete children before parents,
	// typically by iterating in descending height order). This method does NOT
	// cascade to descendants and does NOT reset on_main_chain or rebuild caches;
	// callers performing a rewind must handle cache invalidation and flag rebuild
	// after all deletions are complete.
	//
	// Returns no error if the block does not exist (idempotent).
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to delete
	// Returns: Any error encountered
	DeleteBlock(ctx context.Context, blockHash *chainhash.Hash) error

	// HasBlockBelowHeightContainingSubtree returns true if any block with height
	// less than or equal to maxHeight references the given subtree hash, regardless
	// of whether that block is valid or on the main chain. Used by rewind tooling
	// to decide whether a subtree blob is still referenced by a surviving block
	// before deleting it.
	//
	// Parameters:
	//   - ctx: Context for the operation
	//   - subtreeHash: Hash of the subtree to look for
	//   - maxHeight: Only consider blocks with height <= maxHeight
	// Returns: true if at least one matching block exists, and any error encountered
	HasBlockBelowHeightContainingSubtree(ctx context.Context, subtreeHash *chainhash.Hash, maxHeight uint32) (bool, error)

	// ListBlockRefsAboveHeight enumerates every block row with height > minHeight,
	// across all branches (main chain and any losing forks), ordered by
	// (height DESC, id DESC). Used by rewind tooling to safely delete blocks
	// in an order that satisfies the self-referencing parent_id FK.
	//
	// Parameters:
	//   - ctx: Context for the operation
	//   - minHeight: Only consider blocks with height > minHeight
	// Returns: slice of model.BlockRef sorted by (height DESC, id DESC), and any error
	ListBlockRefsAboveHeight(ctx context.Context, minHeight uint32) ([]model.BlockRef, error)

	// GetBlockHeaderIDs retrieves block header IDs starting from a specific hash.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Starting block hash
	//   - numberOfHeaders: Number of header IDs to retrieve
	// Returns: Slice of header IDs and any error encountered
	GetBlockHeaderIDs(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]uint32, error)

	// GetState retrieves state data for a given key.
	// Parameters:
	//   - ctx: Context for the operation
	//   - key: State key to retrieve
	// Returns: State data and any error encountered
	GetState(ctx context.Context, key string) ([]byte, error)

	// SetState stores state data for a given key.
	// Parameters:
	//   - ctx: Context for the operation
	//   - key: State key to set
	//   - data: State data to store
	// Returns: Any error encountered
	SetState(ctx context.Context, key string, data []byte) error
	GetBlockIsMined(ctx context.Context, blockHash *chainhash.Hash) (bool, error)

	// SetBlockMinedSet marks a block as mined. With a non-nil expectedGeneration the
	// write only lands while the block's mined_set generation still equals it.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to mark
	//   - expectedGeneration: BlockHeaderMeta.MinedSetGeneration when the caller's tagging
	//     run started, or nil for the unconditional write older callers expect
	// Returns: errors.ErrStateError if the generation has moved, else any error encountered
	SetBlockMinedSet(ctx context.Context, blockHash *chainhash.Hash, expectedGeneration *uint64) error

	// ClearBlockMinedSet resets the mined_set flag to false for a block,
	// triggering background job processing to update transaction states.
	// Used during fork handling to re-process transactions on orphaned chains.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to reset
	// Returns: Any error encountered
	ClearBlockMinedSet(ctx context.Context, blockHash *chainhash.Hash) error

	// GetBlocksMinedNotSet retrieves blocks that haven't been marked as mined.
	// Only returns blocks with subtrees_set=true to ensure blocks are processable.
	// Parameters:
	//   - ctx: Context for the operation
	// Returns: Slice of unmined blocks and any error encountered
	GetBlocksMinedNotSet(ctx context.Context) ([]*model.Block, error)

	// SetBlockSubtreesSet marks a block's subtrees as processed.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to mark
	// Returns: Any error encountered
	SetBlockSubtreesSet(ctx context.Context, blockHash *chainhash.Hash) error

	// GetBlocksSubtreesNotSet retrieves blocks whose subtrees haven't been processed.
	// Parameters:
	//   - ctx: Context for the operation
	// Returns: Slice of blocks with unprocessed subtrees and any error encountered
	GetBlocksSubtreesNotSet(ctx context.Context) ([]*model.Block, error)

	// CheckBlockIsInCurrentChain checks if blocks are in the current chain.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockIDs: Slice of block IDs to check
	// Returns: Boolean indicating if blocks are in current chain and any error encountered
	CheckBlockIsInCurrentChain(ctx context.Context, blockIDs []uint32) (bool, error)

	// CheckBlockIsAncestorOfBlock checks if any of the given block IDs are ancestors of the block with the given hash.
	// This is used for double-spend detection on fork blocks where we need to check against
	// the fork's ancestor chain rather than the main chain.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockIDs: Slice of block IDs to check
	//   - blockHash: Hash of the block to check ancestry against
	// Returns: Boolean indicating if any block ID is an ancestor, and any error encountered
	CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error)

	// GetChainTips retrieves information about all known tips in the block tree.
	// This method finds all blocks that have no children (tips) and determines their
	// relationship to the main chain, including branch lengths and validation status.
	// Parameters:
	//   - ctx: Context for the operation
	// Returns: Slice of ChainTip structures and any error encountered
	GetChainTips(ctx context.Context) ([]*model.ChainTip, error)

	// GetFSMState retrieves the current FSM state.
	// Parameters:
	//   - ctx: Context for the operation
	// Returns: FSM state string and any error encountered
	GetFSMState(ctx context.Context) (string, error)

	// SetFSMState sets the FSM state.
	// Parameters:
	//   - ctx: Context for the operation
	//   - state: State to set
	// Returns: Any error encountered
	SetFSMState(ctx context.Context, state string) error

	// OpenLaneLease closes stale leases, then opens a lease on a free lane with its first grant.
	// lapsed is how many stale leases it closed first. See SQL.OpenLaneLease for the lane choice
	// rule an implementation must follow.
	OpenLaneLease(ctx context.Context, req options.LaneLeaseOpen) (id lane.LeaseID, grant lane.Grant, lapsed int, err error)

	// RenewLaneLease renews a lease and, if asked, records its next grant. recorded is true when this
	// call wrote the grant, and false when it repeats one an earlier call wrote and whose reply was
	// lost. closed reports a lease that is closed or no longer the lane's current one; nothing is
	// written for it.
	RenewLaneLease(ctx context.Context, req options.LaneLeaseRenew) (grant lane.Grant, granted, recorded, closed bool, err error)

	// ReleaseLaneLease closes a lease cleanly. alreadyClosed reports a lease closed before.
	ReleaseLaneLease(ctx context.Context, req options.LaneLeaseRelease) (alreadyClosed bool, err error)

	// CloseStaleLaneLeases closes, as lapsed, every open lease not renewed for closeAfter on the
	// database clock, and returns how many it closed.
	CloseStaleLaneLeases(ctx context.Context, closeAfter time.Duration) (int, error)

	// InsertLaneMapRows records the map rows of one block, insert-only: a retry with rows that say
	// the same thing writes nothing, and rows that differ from those stored fail.
	InsertLaneMapRows(ctx context.Context, blockID uint32, rows []lane.MapRow) error

	// AddLaneMapPositions adds positions to one block's map rows of one lane, for the historical
	// conversion of a stopped node: that lane's rows become the rows of the union. It returns how
	// many positions the lane's rows listed before and after; a union that adds nothing writes nothing.
	AddLaneMapPositions(ctx context.Context, blockID uint32, laneNum uint8, positions *roaring64.Bitmap) (before, after uint64, err error)

	// WriteLaneMapBatch writes the map rows of many blocks in one transaction: every block's rows go in or
	// none do. In lane.RowsInsert mode each block is as InsertLaneMapRows leaves it, in lane.RowsUnion mode
	// as AddLaneMapPositions leaves each lane given, with these exceptions: a block given no rows is skipped,
	// and its stored rows are not checked; union mode keeps the given rows' tags in a lane that held nothing,
	// and refuses to rebuild a lane that holds or is given a seeded range row. It takes at most
	// lane.MaxRowsBatch blocks, each once, and returns how many it wrote to. A late block's rows delete
	// floors and move the late-rows count as the single-block calls do, the count by one for the whole
	// batch. Calls running at once should hold at most 4,000 blocks between them: each block holds one of
	// PostgreSQL's shared locks until the commit, and the default lock table holds 6,400 for everything.
	WriteLaneMapBatch(ctx context.Context, mode lane.RowsMode, blocks []lane.BlockRowSet) (changed int, err error)

	// LaneMapRows returns one block's map rows, checked, by lane and first position.
	LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error)

	// LaneMapRowsEndingAbove returns every map row of a lane whose last position is above the
	// position above, from every stored block at maxHeight or below.
	LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error)

	// LaneHasRowsAtOrBelow reports whether a lane has any map row of a stored block at maxHeight or
	// below.
	LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error)

	// InsertLaneFloors records the floors computed at one anchor block, insert-only by lane and
	// anchor: a floor that says what is stored writes nothing, and one that differs fails. lateRows
	// is LaneLateRows as read before the floors were computed; a different count now refuses them.
	InsertLaneFloors(ctx context.Context, anchorBlockID uint32, lateRows uint64, floors []lane.Floor) error

	// LaneLateRows returns how many lane map row inserts so far were late: for a block at least the
	// late-row depth (settings.LaneLateRowDepth) below the highest stored block, or under a stored
	// floor's anchor on its chain. Such an insert deletes the floors above its block.
	LaneLateRows(ctx context.Context) (uint64, error)

	// LaneFloorAnchors returns the lane and anchor of every floor whose anchor block is stored at
	// minAnchorHeight or above, without the floors, by lane and newest anchor first.
	LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error)

	// LaneFloor returns a lane's floor at an anchor block, with its anchor; nil when none is stored
	// or its anchor block is not stored.
	LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error)

	// NewestLaneFloors returns each lane's newest floor anchored below belowHeight, with its anchor,
	// in one read: where a floor calculation starts when each is on its anchor's chain.
	NewestLaneFloors(ctx context.Context, belowHeight uint32) ([]lane.StoredFloor, error)

	// LaneMapRowsEndingAboveFloors returns what LaneMapRowsEndingAbove returns for each of several
	// lanes, in one read, by lane.
	LaneMapRowsEndingAboveFloors(ctx context.Context, bounds []lane.RowsAbove) ([]lane.BlockMapRow, error)

	// LaneCap returns where block assembly's restart window starts for a reload against target with
	// the cap at height (lane.Cap): the cap time, each lane's cap grant chosen by it (a seed's grant,
	// lane.SeedHolderPrefix, is never read), the lanes whose hand-outs could not be read, and where
	// utxoset's scan starts. A nil target leaves the scan at height.
	LaneCap(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error)

	// LaneGrantAtOrAbove returns one grant handed out at or above height, in any lane, or false
	// when there is none. It returns at most one, but may read every hand-out to find none.
	LaneGrantAtOrAbove(ctx context.Context, height uint32) (lane.CapGrant, bool, error)

	// InsertLaneConversionSegment records a historical conversion segment, insert-only. A new
	// segment appends: its ID and first position are above every recorded segment's.
	InsertLaneConversionSegment(ctx context.Context, seg lane.ConversionSegment) error

	// ReopenLaneConversion records an empty, unfinished segment directly above the newest recorded
	// segment, under the segment lock, only if that segment is complete; otherwise it fails with a
	// conflict.
	ReopenLaneConversion(ctx context.Context, seg lane.ConversionSegment) error

	// LaneConversionSegments returns every recorded conversion segment by ID.
	LaneConversionSegments(ctx context.Context) ([]lane.ConversionSegment, error)

	// InsertLaneConversionBlocks appends to a segment's prefix block list; a resumed conversion
	// repeats blocks already recorded, which must match.
	InsertLaneConversionBlocks(ctx context.Context, segment uint32, blocks []lane.ConversionBlock) error

	// LaneConversionBlocks returns a segment's recorded prefix blocks in order.
	LaneConversionBlocks(ctx context.Context, segment uint32) ([]lane.ConversionBlock, error)

	// CompleteLaneConversionSegment records that a segment passed every audit. It requires the
	// segment's complete block list.
	CompleteLaneConversionSegment(ctx context.Context, segment uint32, auditDigest chainhash.Hash) error

	// LaneConversionComplete reports whether a segment is complete. A segment that was never
	// recorded is an error, not false, so a wrong segment ID cannot read as "not yet complete".
	LaneConversionComplete(ctx context.Context, segment uint32) (bool, error)

	// LocateBlockHeaders retrieves block headers using a locator and stop hash.
	// Legacy endpoint.
	// Parameters:
	//   - ctx: Context for the operation
	//   - locator: Slice of block hashes for location
	//   - hashStop: Hash to stop at
	//   - maxHashes: Maximum number of hashes to return
	// Returns: Slice of block headers and any error encountered
	LocateBlockHeaders(ctx context.Context, locator []*chainhash.Hash, hashStop *chainhash.Hash, maxHashes uint32) ([]*model.BlockHeader, error)

	// ExportBlockDB exports the block database starting from a specific hash.
	// Legacy endpoint.
	// Parameters:
	//   - ctx: Context for the operation
	//   - hash: Starting block hash
	// Returns: File containing the exported data and any error encountered
	ExportBlockDB(ctx context.Context, hash *chainhash.Hash) (*file.File, error)

	// SetBlockProcessedAt updates the processed_at timestamp for a block.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to update
	//   - clear: Boolean flag to determine if the timestamp should be cleared
	// Returns: Any error encountered
	SetBlockProcessedAt(ctx context.Context, blockHash *chainhash.Hash, clear ...bool) error

	// SetBlockPersistedAt updates the persisted_at timestamp for a block.
	// Parameters:
	//   - ctx: Context for the operation
	//   - blockHash: Hash of the block to update
	// Returns: Any error encountered
	SetBlockPersistedAt(ctx context.Context, blockHash *chainhash.Hash) error

	// GetBlocksNotPersisted retrieves blocks that haven't been persisted yet.
	// Parameters:
	//   - ctx: Context for the operation
	//   - limit: Maximum number of blocks to return
	// Returns: Slice of unpersisted blocks and any error encountered
	GetBlocksNotPersisted(ctx context.Context, limit int) ([]*model.Block, error)
}
