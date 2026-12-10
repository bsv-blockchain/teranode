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
// subtree files' deletion to the block's height plus retention. A subtree whose validated file
// lands after its block was queued is moved each time a block's validation ends
// (settleValidatedBlock), until the block leaves the queue.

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

// queuedSubtreeKeep is a queued block's delete-at height and its subtrees still without a
// validated subtree file.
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
func (k *queuedSubtreeKeeps) set(blockHash chainhash.Hash, dah uint32, subtrees []chainhash.Hash) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if len(subtrees) == 0 {
		delete(k.blocks, blockHash)

		return
	}

	if k.blocks == nil {
		k.blocks = make(map[chainhash.Hash]queuedSubtreeKeep)
	}

	k.blocks[blockHash] = queuedSubtreeKeep{dah: dah, subtrees: subtrees}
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
// files to the block's height plus retention, never earlier, and remembers the subtrees whose
// validated file is not there yet. A failure is logged: the block is queued either way.
func (u *Server) keepQueuedBlockSubtrees(ctx context.Context, block *model.Block) {
	if u.subtreeStore == nil || len(block.Subtrees) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), keepSubtreeFilesTimeout)
	defer cancel()

	bestHeight, _, err := u.blockchainClient.GetBestHeightAndTime(ctx)
	if err != nil {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] could not keep the queued block's subtree files: failed to get the best height: %v", block.Hash().String(), err)

		return
	}

	dah := u.queuedBlockHeight(block.Height, bestHeight) + u.settings.GetSubtreeValidationBlockHeightRetention()

	subtrees := make([]chainhash.Hash, 0, len(block.Subtrees))

	for _, subtreeHash := range block.Subtrees {
		if subtreeHash != nil {
			subtrees = append(subtrees, *subtreeHash)
		}
	}

	u.queuedKeeps.set(*block.Hash(), dah, u.keepSubtreeFilesUntil(ctx, block.Hash(), subtrees, dah))
}

// queuedBlockHeight is the height a queued block's subtree files are kept for. The height in a
// fetched block is the peer's claim, unchecked until validation, and may be 0. It is held to the
// highest height the queue can reach: the best height plus every queued block and every block a
// worker is validating. So a false claim keeps files no longer than the furthest block the queue
// could hold.
func (u *Server) queuedBlockHeight(claimed, bestHeight uint32) uint32 {
	workers := u.settings.BlockValidation.MaxParallelForks
	if workers <= 0 {
		workers = 4
	}

	inFlight := u.blockPriorityQueue.Size() + workers
	if inFlight < 0 {
		inFlight = 0
	}

	reach := uint64(bestHeight) + uint64(inFlight)
	if reach > uint64(^uint32(0)) {
		reach = uint64(^uint32(0))
	}

	if claimed == 0 || uint64(claimed) > reach {
		return uint32(reach) // #nosec G115 -- capped to the uint32 range above
	}

	return claimed
}

// retryQueuedSubtreeKeeps runs each time a validation ends. For every queued block with subtrees
// still to keep, it moves the deletion of those whose validated file has landed since, and forgets
// a block that is no longer queued or being validated. Only one runs at a time; a skipped run is
// made up by the next validation.
func (u *Server) retryQueuedSubtreeKeeps(ctx context.Context) {
	if u.subtreeStore == nil || !u.queuedKeeps.retrying.CompareAndSwap(false, true) {
		return
	}
	defer u.queuedKeeps.retrying.Store(false)

	ctx, cancel := context.WithTimeout(ctx, keepSubtreeFilesTimeout)
	defer cancel()

	for blockHash, keep := range u.queuedKeeps.snapshot() {
		if !u.isBlockInFlight(&blockHash) {
			u.queuedKeeps.set(blockHash, keep.dah, nil)

			continue
		}

		u.queuedKeeps.set(blockHash, keep.dah, u.keepSubtreeFilesUntil(ctx, &blockHash, keep.subtrees, keep.dah))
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
