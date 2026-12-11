package blockvalidation

import (
	"context"
	"sync"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"golang.org/x/sync/errgroup"
)

// A subtree's files are stamped, when they arrive, with the node's own tip plus retention, and the
// pruner deletes them a safety window after that. A node further behind than the two together
// deletes a subtree before it reaches the block that holds it. So queueing a block moves its
// subtree files' deletion to the highest height the queue can reach plus retention.

// queuedSubtreeKeepConcurrency is how many of a queued block's subtrees are kept at once.
const queuedSubtreeKeepConcurrency = 32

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

// keepQueuedBlockSubtrees runs once a block is queued. It moves the deletion of the block's subtree
// files to the height the queue can reach plus retention, extend-only, so a later deletion or a
// permanent file is left alone and a file not there is passed over. A failure is logged: the block
// is queued either way.
func (u *Server) keepQueuedBlockSubtrees(ctx context.Context, block *model.Block) {
	if u.subtreeStore == nil || len(block.Subtrees) == 0 {
		return
	}

	// The announcement path checks only the header's hash, so a header that misses the network's
	// proof-of-work limit or its own target gets no keep. One that passes costs difficulty 1.
	if err := catchup.ValidateHeaderProofOfWork(block.Header, u.settings.ChainCfgParams); err != nil {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] did not keep the queued block's subtree files: %v", block.Hash().String(), err)

		return
	}

	// One keep runs at a time, so forged blocks hold at most one announcement worker and its
	// file-store write permits. A block queued while another keep runs keeps its arrival height.
	if !u.queuedKeepRunning.CompareAndSwap(false, true) {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] did not keep the queued block's subtree files: another queued block's keep is running", block.Hash().String())

		return
	}
	defer u.queuedKeepRunning.Store(false)

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), keepSubtreeFilesTimeout)
	defer cancel()

	// The queue is read before the tip: a block that leaves the queue in between is with a worker or
	// already raised the tip, so neither read can miss it.
	queued := u.blockPriorityQueue.Size()

	bestHeight, _, err := u.blockchainClient.GetBestHeightAndTime(ctx)
	if err != nil {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] did not keep the queued block's subtree files: failed to get the best height: %v", block.Hash().String(), err)

		return
	}

	dah := u.queuedKeepHeight(bestHeight, queued)

	var (
		mu      sync.Mutex
		failed  int
		lastErr error
		group   errgroup.Group
	)

	// Subtrees are kept side by side, so a block with many subtrees fits in the deadline.
	group.SetLimit(queuedSubtreeKeepConcurrency)

	// The subtree list is the peer's until validation, so a hash it repeats is kept once, and the
	// loop stops at the deadline; a subtree waiting for a free slot then may still start.
	seen := make(map[chainhash.Hash]struct{})
	stoppedAt := -1

	for i, subtreeHash := range block.Subtrees {
		if ctx.Err() != nil {
			stoppedAt = i

			break
		}

		if subtreeHash == nil {
			continue
		}

		if _, dup := seen[*subtreeHash]; dup {
			continue
		}

		seen[*subtreeHash] = struct{}{}

		group.Go(func() error {
			for _, fileType := range queuedSubtreeFileTypes {
				if setErr := u.subtreeStore.SetDAH(ctx, subtreeHash[:], fileType, dah, options.WithExtendOnly()); setErr != nil && !subtreeAbsent(setErr) {
					mu.Lock()
					failed++
					lastErr = setErr
					mu.Unlock()
				}
			}

			return nil
		})
	}

	_ = group.Wait()

	if stoppedAt >= 0 {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] stopped at its deadline with %d of %d subtree entries not kept until height %d", block.Hash().String(), len(block.Subtrees)-stoppedAt, len(block.Subtrees), dah)
	}

	if failed > 0 {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] failed %d times to keep the queued block's subtree files until height %d, the last with: %v", block.Hash().String(), failed, dah, lastErr)
	}
}

// queuedKeepHeight is the delete-at height for a queued block's subtree files: the best height
// plus the queued blocks and every block a worker is validating, plus retention, capped at the
// largest height. Blocks still being fetched or validated outside the queue are not counted, so a
// queued block can sit a few heights above it; the pruner's safety window covers that. A queued
// block's own height is the peer's claim, unchecked until validation, so it is not used.
func (u *Server) queuedKeepHeight(bestHeight uint32, queued int) uint32 {
	workers := u.settings.BlockValidation.MaxParallelForks
	if workers <= 0 {
		workers = 4
	}

	height := uint64(bestHeight) + uint64(queued) + uint64(workers) + // #nosec G115 -- a queue length is never negative
		uint64(u.settings.GetSubtreeValidationBlockHeightRetention())
	if height > uint64(^uint32(0)) {
		height = uint64(^uint32(0))
	}

	return uint32(height) // #nosec G115 -- capped to the uint32 range above
}
