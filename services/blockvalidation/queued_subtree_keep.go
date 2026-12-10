package blockvalidation

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
)

// A subtree's files are stamped, when they arrive, with the node's own tip plus retention, and the
// pruner deletes them a safety window after that. A node further behind than the two together
// deletes a subtree before it reaches the block that holds it. So queueing a block moves its
// subtree files' deletion to the highest height the queue can reach plus retention. A subtree
// whose validated file lands after its block was queued is moved in the background each time a
// block's validation ends (settleValidatedBlock), until the block leaves the queue.

// queuedSubtreeFileTypes are the subtree store files, written with a delete-at height, that a
// block's validation and its mined marking can read.
var queuedSubtreeFileTypes = []fileformat.FileType{
	fileformat.FileTypeSubtree,
	fileformat.FileTypeSubtreeMeta,
	fileformat.FileTypeSubtreeToCheck,
	fileformat.FileTypeSubtreeData,
	fileformat.FileTypeSubtreeLaneBitmaps,
	fileformat.FileTypeSubtreeConflicting,
}

// queuedSubtreeKeep is a queued block's delete-at height, 0 until the best height could be read,
// and its subtrees still to keep.
type queuedSubtreeKeep struct {
	dah      uint32
	subtrees []chainhash.Hash
}

// queuedSubtreeKeeps holds, by block hash, the queued blocks with subtrees still to keep. Its zero
// value is ready to use.
type queuedSubtreeKeeps struct {
	mu       sync.Mutex
	blocks   map[chainhash.Hash]queuedSubtreeKeep
	retrying atomic.Bool
}

// set records the block's subtrees still to keep, and forgets the block when there are none.
func (k *queuedSubtreeKeeps) set(blockHash chainhash.Hash, keep queuedSubtreeKeep) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if len(keep.subtrees) == 0 {
		delete(k.blocks, blockHash)

		return
	}

	if k.blocks == nil {
		k.blocks = make(map[chainhash.Hash]queuedSubtreeKeep)
	}

	k.blocks[blockHash] = keep
}

func (k *queuedSubtreeKeeps) snapshot() map[chainhash.Hash]queuedSubtreeKeep {
	k.mu.Lock()
	defer k.mu.Unlock()

	blocks := make(map[chainhash.Hash]queuedSubtreeKeep, len(k.blocks))
	for blockHash, keep := range k.blocks {
		blocks[blockHash] = keep
	}

	return blocks
}

// keepQueuedBlockSubtrees runs once a block is queued. It moves the deletion of the block's subtree
// files to the height the queue can reach plus retention, never earlier, and remembers the
// subtrees whose validated file is not there yet. A failure is logged: the block is queued either
// way, and what is left is tried again when a block's validation ends.
func (u *Server) keepQueuedBlockSubtrees(ctx context.Context, block *model.Block) {
	if u.subtreeStore == nil || len(block.Subtrees) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), keepSubtreeFilesTimeout)
	defer cancel()

	subtrees := make([]chainhash.Hash, 0, len(block.Subtrees))

	for _, subtreeHash := range block.Subtrees {
		if subtreeHash != nil {
			subtrees = append(subtrees, *subtreeHash)
		}
	}

	u.keepQueuedSubtrees(ctx, block.Hash(), queuedSubtreeKeep{subtrees: subtrees})
}

// keepQueuedSubtrees keeps a queued block's subtrees, first fixing its delete-at height if it has
// none yet, and records what is left to keep.
func (u *Server) keepQueuedSubtrees(ctx context.Context, blockHash *chainhash.Hash, keep queuedSubtreeKeep) {
	if keep.dah == 0 {
		bestHeight, _, err := u.blockchainClient.GetBestHeightAndTime(ctx)
		if err != nil {
			u.logger.Warnf("[keepQueuedBlockSubtrees][%s] could not keep the queued block's subtree files yet: failed to get the best height: %v", blockHash.String(), err)
			u.queuedKeeps.set(*blockHash, keep)

			return
		}

		keep.dah = u.queueReach(bestHeight) + u.settings.GetSubtreeValidationBlockHeightRetention()
	}

	keep.subtrees = u.keepSubtreeFilesUntil(ctx, blockHash, keep.subtrees, keep.dah)
	u.queuedKeeps.set(*blockHash, keep)
}

// queueReach is the highest height a queued block can have: the best height plus every queued
// block and every block a worker is validating. A queued block's own height is the peer's claim,
// unchecked until validation, so its files are kept until the queue's reach instead.
func (u *Server) queueReach(bestHeight uint32) uint32 {
	workers := u.settings.BlockValidation.MaxParallelForks
	if workers <= 0 {
		workers = 4
	}

	reach := uint64(bestHeight) + uint64(u.blockPriorityQueue.Size()) + uint64(workers)
	if reach > uint64(^uint32(0)) {
		reach = uint64(^uint32(0))
	}

	return uint32(reach) // #nosec G115 -- capped to the uint32 range above
}

// retryQueuedSubtreeKeepsInBackground starts retryQueuedSubtreeKeeps unless one is already
// running, so a block's validation never waits on it. A skipped run is made up by the next one.
func (u *Server) retryQueuedSubtreeKeepsInBackground() {
	if u.subtreeStore == nil || !u.queuedKeeps.retrying.CompareAndSwap(false, true) {
		return
	}

	go func() {
		defer u.queuedKeeps.retrying.Store(false)

		ctx, cancel := context.WithTimeout(context.Background(), keepSubtreeFilesTimeout)
		defer cancel()

		u.retryQueuedSubtreeKeeps(ctx)
	}()
}

// retryQueuedSubtreeKeeps keeps, for every queued block with subtrees still to keep, those whose
// validated file has landed since, and forgets a block that is no longer queued, fetching or being
// validated.
func (u *Server) retryQueuedSubtreeKeeps(ctx context.Context) {
	for blockHash, keep := range u.queuedKeeps.snapshot() {
		if !u.isBlockInFlight(&blockHash) {
			u.queuedKeeps.set(blockHash, queuedSubtreeKeep{})

			continue
		}

		u.keepQueuedSubtrees(ctx, &blockHash, keep)
	}
}

// keepSubtreeFilesUntil moves the deletion of each subtree's files to dah, extend-only, so a later
// deletion or a permanent file is left alone and a file not there is passed over. It returns the
// subtrees to try again: those without a validated subtree file, and those whose files failed.
func (u *Server) keepSubtreeFilesUntil(ctx context.Context, blockHash *chainhash.Hash, subtrees []chainhash.Hash, dah uint32) []chainhash.Hash {
	var (
		again   []chainhash.Hash
		failed  int
		lastErr error
	)

	for _, subtreeHash := range subtrees {
		validated, err := u.subtreeStore.Exists(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
		if err != nil {
			failed++
			lastErr = err
		}

		tryAgain := err != nil || !validated

		for _, fileType := range queuedSubtreeFileTypes {
			if setErr := u.subtreeStore.SetDAH(ctx, subtreeHash[:], fileType, dah, options.WithExtendOnly()); setErr != nil && !subtreeAbsent(setErr) {
				failed++
				lastErr = setErr
				tryAgain = true
			}
		}

		if tryAgain {
			again = append(again, subtreeHash)
		}
	}

	if failed > 0 {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] failed %d times to keep the queued block's subtree files until height %d, the last with: %v", blockHash.String(), failed, dah, lastErr)
	}

	return again
}
