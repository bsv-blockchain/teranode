package blockvalidation

import (
	"context"
	"sync"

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
// its subtrees still to keep, and the queue insertion number of the queueing it belongs to.
type queuedSubtreeKeep struct {
	dah      uint32
	subtrees []chainhash.Hash
	gen      uint64
}

// queuedSubtreeKeeps holds, by block hash, the queued blocks with subtrees still to keep, and the
// state of the background pass that retries them. Its zero value is ready to use.
type queuedSubtreeKeeps struct {
	mu     sync.Mutex
	blocks map[chainhash.Hash]queuedSubtreeKeep

	// running is set while a background pass runs; dirty asks it for one more pass.
	running bool
	dirty   bool
}

// record stores a newly queued block's subtrees still to keep, replacing the entry of an earlier
// queueing of the block. It reports false, storing nothing, when a later queueing's entry is there.
func (k *queuedSubtreeKeeps) record(blockHash chainhash.Hash, keep queuedSubtreeKeep) bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	if current, ok := k.blocks[blockHash]; ok && current.gen > keep.gen {
		return false
	}

	if k.blocks == nil {
		k.blocks = make(map[chainhash.Hash]queuedSubtreeKeep)
	}

	k.blocks[blockHash] = keep

	return true
}

// pending reports whether the block has subtrees still to keep.
func (k *queuedSubtreeKeeps) pending(blockHash chainhash.Hash) bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	_, ok := k.blocks[blockHash]

	return ok
}

// update replaces the entry keep was read from, or forgets it when keep has no subtrees left. An
// entry of another queueing of the block is left alone.
func (k *queuedSubtreeKeeps) update(blockHash chainhash.Hash, keep queuedSubtreeKeep) {
	k.mu.Lock()
	defer k.mu.Unlock()

	current, ok := k.blocks[blockHash]
	if !ok || current.gen != keep.gen {
		return
	}

	if len(keep.subtrees) == 0 {
		delete(k.blocks, blockHash)

		return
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

// requestPass asks for a background pass. It reports whether the caller must start one: false when
// a pass is running, which then runs once more.
func (k *queuedSubtreeKeeps) requestPass() bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	k.dirty = true

	if k.running {
		return false
	}

	k.running = true

	return true
}

// nextPass reports whether the running pass must go round again, and ends it when not.
func (k *queuedSubtreeKeeps) nextPass() bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	if !k.dirty {
		k.running = false

		return false
	}

	k.dirty = false

	return true
}

// idle reports whether no background pass is running.
func (k *queuedSubtreeKeeps) idle() bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	return !k.running
}

// keepQueuedBlockSubtrees runs once a block is queued as insertion, the number the queue gave the
// new entry. It moves the deletion of the block's subtree
// files to the height the queue can reach plus retention, never earlier, and remembers the
// subtrees whose validated file is not there yet. A failure is logged: the block is queued either
// way, and what is left is tried again when a block's validation ends.
func (u *Server) keepQueuedBlockSubtrees(ctx context.Context, block *model.Block, insertion uint64) {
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

	// Recorded before the store calls, so a pass that starts meanwhile already sees the block. A
	// later queueing of the block has a higher insertion number, so whichever order the two record
	// in, the later one's entry stands and the earlier one keeps nothing more.
	keep := queuedSubtreeKeep{subtrees: subtrees, gen: insertion}
	if !u.queuedKeeps.record(*block.Hash(), keep) {
		return
	}

	u.keepQueuedSubtrees(ctx, block.Hash(), keep)

	// A pass that ended while this keep ran did not see what it left; ask for one that does.
	if u.queuedKeeps.pending(*block.Hash()) {
		u.retryQueuedSubtreeKeepsInBackground()
	}
}

// keepQueuedSubtrees keeps a queued block's subtrees, first fixing its delete-at height if it has
// none yet, and updates the entry keep was read from with what is left to keep.
func (u *Server) keepQueuedSubtrees(ctx context.Context, blockHash *chainhash.Hash, keep queuedSubtreeKeep) {
	if keep.dah == 0 {
		bestHeight, _, err := u.blockchainClient.GetBestHeightAndTime(ctx)
		if err != nil {
			u.logger.Warnf("[keepQueuedBlockSubtrees][%s] could not keep the queued block's subtree files yet: failed to get the best height: %v", blockHash.String(), err)
			u.queuedKeeps.update(*blockHash, keep)

			return
		}

		keep.dah = u.queueReach(bestHeight) + u.settings.GetSubtreeValidationBlockHeightRetention()
	}

	keep.subtrees = u.keepSubtreeFilesUntil(ctx, blockHash, keep.subtrees, keep.dah)
	u.queuedKeeps.update(*blockHash, keep)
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

// retryQueuedSubtreeKeepsInBackground asks for a background pass of retryQueuedSubtreeKeeps, so a
// block's validation never waits on it. A request made while a pass runs makes it run once more.
func (u *Server) retryQueuedSubtreeKeepsInBackground() {
	if u.subtreeStore == nil || !u.queuedKeeps.requestPass() {
		return
	}

	go func() {
		for u.queuedKeeps.nextPass() {
			ctx, cancel := context.WithTimeout(context.Background(), keepSubtreeFilesTimeout)
			u.retryQueuedSubtreeKeeps(ctx)
			cancel()
		}
	}()
}

// retryQueuedSubtreeKeeps keeps, for every queued block with subtrees still to keep, those whose
// validated file has landed since, and forgets a block that is no longer queued, fetching or being
// validated.
func (u *Server) retryQueuedSubtreeKeeps(ctx context.Context) {
	for blockHash, keep := range u.queuedKeeps.snapshot() {
		u.retryQueuedKeep(ctx, blockHash, keep)
	}
}

// retryQueuedKeep retries one block's entry as a pass read it, and forgets it if the block is no
// longer in flight. An entry of another queueing of the block is left alone.
func (u *Server) retryQueuedKeep(ctx context.Context, blockHash chainhash.Hash, keep queuedSubtreeKeep) {
	if !u.isBlockInFlight(&blockHash) {
		u.queuedKeeps.update(blockHash, queuedSubtreeKeep{gen: keep.gen})

		return
	}

	u.keepQueuedSubtrees(ctx, &blockHash, keep)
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
