package blockvalidation

import (
	"context"
	"encoding/binary"
	"math/big"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/work"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// A subtree's files are stamped, when they arrive, with the node's own tip plus retention, and the
// pruner deletes them a safety window after that. A node further behind than the two together
// deletes a subtree before it reaches the block that holds it. So queueing a block moves its
// subtree files' deletion to the block's own height plus retention, once its header passes
// checkedQueuedBlockHeight: the difficulty its position requires, a timestamp at most two hours
// ahead, and more chain work than the best block. The subtree list must also bind to the header.

// queuedSubtreeKeepConcurrency is how many of a queued block's subtrees are kept at once.
const queuedSubtreeKeepConcurrency = 32

// queuedKeepCheckedMax bounds the checked queued headers kept for checking their children. It is
// more than twice the 2,016 blocks the oldest difficulty rule reads back.
const queuedKeepCheckedMax = 4096

// Results of a queued block's keep, the result label of the queued subtree keeps counter.
const (
	queuedKeepResultKept         = "kept"
	queuedKeepResultNotChecked   = "not_checked"
	queuedKeepResultNotBound     = "not_bound"
	queuedKeepResultNoSlot       = "no_slot"
	queuedKeepResultDeadline     = "deadline"
	queuedKeepResultStoreFailure = "store_failure"
	queuedKeepResultAbsent       = "absent"
	queuedKeepResultWaiting      = "waiting"
	queuedKeepResultDropped      = "dropped"
)

// queuedKeepWaitingMax and queuedKeepWaitingSubtreesMax bound the queued blocks held until their
// parent passes its check, and the subtree hashes those blocks list.
const (
	// queuedKeepBindSlotsMax bounds the bindings running at once, each holding two whole subtrees.
	queuedKeepBindSlotsMax = 2

	queuedKeepWaitingMax         = 1024
	queuedKeepWaitingSubtreesMax = 1 << 20
)

// queuedKeepTimeout bounds checking a queued block's header, and, separately, keeping its subtree
// files once it holds the keep slot.
var queuedKeepTimeout = 5 * time.Second

// queuedKeepWait is how long a queued block waits for another block's keep to finish before it
// gives up its own keep.
var queuedKeepWait = 5 * time.Second

// queuedSubtreeFileTypes are the subtree store files, written with a delete-at height, that a
// block's validation and its mined marking can read, and the lane positions file.
var queuedSubtreeFileTypes = []fileformat.FileType{
	fileformat.FileTypeSubtree,
	fileformat.FileTypeSubtreeMeta,
	fileformat.FileTypeSubtreeToCheck,
	fileformat.FileTypeSubtreeData,
	fileformat.FileTypeSubtreeLaneBitmaps,
	fileformat.FileTypeSubtreeLanePositions,
	fileformat.FileTypeSubtreeConflicting,
}

// keepQueuedBlockSubtrees runs once a block is queued. It moves the deletion of the block's subtree
// files to the block's height plus retention, extend-only, so a later deletion or a permanent file
// is left alone and a file not there is passed over. A block whose height or body binding cannot
// be checked is not kept. A failure is logged and counted: the block is queued either way.
func (u *Server) keepQueuedBlockSubtrees(ctx context.Context, block *model.Block) {
	u.keepQueuedBlock(ctx, block, false)
}

// keepQueuedBlock is keepQueuedBlockSubtrees. A block released to it from the waiting set was bound
// before it was held, and is held again if its parent is still unknown, without the recheck, so a
// flaky read cannot loop it.
func (u *Server) keepQueuedBlock(ctx context.Context, block *model.Block, released bool) {
	if u.subtreeStore == nil {
		return
	}

	ctx = context.WithoutCancel(ctx)

	checkCtx, checkCancel := context.WithTimeout(ctx, queuedKeepTimeout)
	height, parentUnknown, err := u.checkedQueuedBlockHeight(checkCtx, block.Header)

	checkCancel()

	if err == nil {
		// Children queued before this block passed were held for it.
		u.releaseQueuedKeepChildren(ctx, block.Hash())
	}

	// A block with no subtrees has nothing to keep or count; its header is checked so its children
	// can be, and it waits for its parent so its children can be released through it.
	if len(block.Subtrees) == 0 {
		if parentUnknown {
			u.holdQueuedBlock(ctx, block, released)
		}

		return
	}

	if err != nil && !parentUnknown {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] did not keep the queued block's subtree files (%s): %v", block.Hash().String(), queuedKeepResultNotChecked, err)
		prometheusBlockValidationQueuedKeeps.WithLabelValues(queuedKeepResultNotChecked).Inc()

		return
	}

	// A held block was bound before it was held.
	if !released {
		// The list is the peer's until it is bound to the header, so it is bound before the block
		// is held or kept; binding needs the coinbase, which a held block does not keep. Binding
		// does not stop a forged header being held: its author chose the merkle root. Binding loads
		// the first and last subtrees whole and does work in proportion to the list, so it runs
		// before the keep slot is taken, at most queuedKeepBindSlotsMax at once. Its deadline
		// bounds opening the two files, not reading or hashing them.
		bindCtx, bindCancel := context.WithTimeout(ctx, queuedKeepWait)
		bindErr := u.queuedKeepBindSlots().Acquire(bindCtx, 1)

		bindCancel()

		if bindErr != nil {
			u.logger.Warnf("[keepQueuedBlockSubtrees][%s] did not keep the queued block's subtree files: could not get a binding slot within %s", block.Hash().String(), queuedKeepWait)
			prometheusBlockValidationQueuedKeeps.WithLabelValues(queuedKeepResultNoSlot).Inc()

			return
		}

		// A panic reading a peer's subtree file frees the slot and counts as not bound.
		bindErr = func() (err error) {
			defer u.queuedKeepBindSlots().Release(1)
			defer recoverChildPanic(u.logger, recoveredPanicPathBlockFound, &err, nil, "[keepQueuedBlockSubtrees][%s] binding", block.Hash().String())

			bindCtx, bindCancel := context.WithTimeout(ctx, queuedKeepTimeout)
			defer bindCancel()

			return block.CheckBodyBoundToHeaderFromStore(bindCtx, u.subtreeStore)
		}()

		if bindErr != nil {
			u.logger.Warnf("[keepQueuedBlockSubtrees][%s] did not keep the queued block's subtree files: body is not bound to its header: %v", block.Hash().String(), bindErr)
			prometheusBlockValidationQueuedKeeps.WithLabelValues(queuedKeepResultNotBound).Inc()

			return
		}
	}

	if parentUnknown {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] did not keep the queued block's subtree files yet (%s): %v", block.Hash().String(), queuedKeepResultWaiting, err)
		prometheusBlockValidationQueuedKeeps.WithLabelValues(queuedKeepResultWaiting).Inc()
		u.holdQueuedBlock(ctx, block, released)

		return
	}

	// One keep runs at a time, so forged blocks hold at most one keep's file-store write permits.
	// A block waits up to queuedKeepWait for another block's keep, then keeps its arrival height.
	waitCtx, waitCancel := context.WithTimeout(ctx, queuedKeepWait)
	err = u.queuedKeepSlot().Acquire(waitCtx, 1)

	waitCancel()

	if err != nil {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] did not keep the queued block's subtree files: could not get the keep slot within %s", block.Hash().String(), queuedKeepWait)
		prometheusBlockValidationQueuedKeeps.WithLabelValues(queuedKeepResultNoSlot).Inc()

		return
	}
	defer u.queuedKeepSlot().Release(1)

	ctx, cancel := context.WithTimeout(ctx, queuedKeepTimeout)
	defer cancel()

	dah := u.queuedKeepHeight(height)

	var (
		mu      sync.Mutex
		failed  int
		absent  int
		lastErr error
		group   errgroup.Group
	)

	// Subtrees are kept side by side to shorten the keep; the deadline can still leave a large
	// block's later subtrees unkept.
	group.SetLimit(queuedSubtreeKeepConcurrency)

	// The binding refused a nil hash and a repeated root. A list may still name its first subtree
	// again at later positions, since the first root is composed with the coinbase; that subtree is
	// then extended more than once, which an extend-only extension makes harmless. The loop stops
	// at the deadline; a subtree waiting for a free slot then may still start.
	stoppedAt := -1

	for i, subtreeHash := range block.Subtrees {
		if ctx.Err() != nil {
			stoppedAt = i

			break
		}

		group.Go(func() error {
			defer recoverChildPanic(u.logger, recoveredPanicPathBlockFound, nil, func(err error) {
				mu.Lock()
				failed++
				lastErr = err
				mu.Unlock()
			}, "[keepQueuedBlockSubtrees][%s] subtree %s", block.Hash().String(), subtreeHash.String())

			// Validation reads a subtree's node list from its subtree or to-check file, so a subtree
			// with neither is not kept, whatever other files it has. Some stores' SetDAH accepts a
			// missing file, so presence is asked separately, before the extension: a file arriving
			// in between then counts as absent rather than as kept without its extension.
			listed, presenceRead := false, true

			for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeToCheck} {
				exists, existsErr := u.subtreeStore.Exists(ctx, subtreeHash[:], fileType)
				if existsErr != nil {
					mu.Lock()
					failed++
					lastErr = existsErr
					mu.Unlock()

					presenceRead = false

					break
				}

				if exists {
					listed = true

					break
				}
			}

			for _, fileType := range queuedSubtreeFileTypes {
				setErr := u.subtreeStore.SetDAH(ctx, subtreeHash[:], fileType, dah, options.WithExtendOnly())

				switch {
				case setErr == nil, subtreeAbsent(setErr):
				default:
					mu.Lock()
					failed++
					lastErr = setErr
					mu.Unlock()
				}
			}

			if presenceRead && !listed {
				mu.Lock()
				absent++
				mu.Unlock()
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

	// A subtree file that arrives after the keep keeps its arrival height.
	if absent > 0 {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] %d subtrees had neither their subtree nor their to-check file in the store to keep until height %d", block.Hash().String(), absent, dah)
	}

	result := queuedKeepResultKept

	switch {
	case stoppedAt >= 0:
		result = queuedKeepResultDeadline
	case failed > 0:
		result = queuedKeepResultStoreFailure
	case absent > 0:
		result = queuedKeepResultAbsent
	}

	prometheusBlockValidationQueuedKeeps.WithLabelValues(result).Inc()
}

// checkedQueuedBlockHeight checks a queued block's header and returns its height, and whether it
// failed only because its parent is neither stored nor checked. The header must
// meet its target, be at most two hours ahead, carry the difficulty full validation requires at its
// position, and give its chain more work than the best block. The parent must be stored or a queued
// block that passed this check. A checked header is remembered for its children.
func (u *Server) checkedQueuedBlockHeight(ctx context.Context, header *model.BlockHeader) (uint32, bool, error) {
	if err := catchup.ValidateHeaderProofOfWork(header, u.settings.ChainCfgParams); err != nil {
		return 0, false, err
	}

	// A header far in the future could otherwise claim testnet's minimum difficulty again and again.
	if err := catchup.ValidateHeaderTimestamp(header); err != nil {
		return 0, false, err
	}

	checked := u.queuedKeepChecked()

	parent, found := checked.get(*header.HashPrevBlock)
	if !found {
		parentHeader, parentMeta, err := u.blockchainClient.GetBlockHeader(ctx, header.HashPrevBlock)
		if err != nil && !errors.Is(err, errors.ErrBlockNotFound) && !errors.Is(err, errors.ErrNotFound) {
			// A failed read is not an absent parent: the parent may be stored, and already past the
			// release that would free a block held for it.
			return 0, false, errors.NewProcessingError("failed to read parent %s", header.HashPrevBlock.String(), err)
		}

		if err != nil || parentHeader == nil || parentMeta == nil {
			return 0, true, errors.NewProcessingError("parent %s is neither stored nor a checked queued block", header.HashPrevBlock.String(), err)
		}

		parent = &blockchain.BranchHeader{Header: parentHeader, Height: parentMeta.Height, ChainWork: parentMeta.ChainWork}
	}

	// A fresh calculator, so no cached answer outlives the checked headers it read.
	difficulty, err := blockchain.NewDifficulty(nil, u.logger, u.settings)
	if err != nil {
		return 0, false, errors.NewProcessingError("failed to create the difficulty calculator", err)
	}

	expected, err := difficulty.CalcNextWorkRequiredFrom(ctx, blockchain.NewBranchSource(u.blockchainClient, checked.get), parent.Header, parent.Height, int64(header.Timestamp))
	if err != nil || expected == nil {
		return 0, false, errors.NewProcessingError("failed to compute the difficulty required at height %d", parent.Height+1, err)
	}

	if header.Bits != *expected {
		return 0, false, errors.NewProcessingError("difficulty bits %s are not the %s required at height %d", header.Bits.String(), expected.String(), parent.Height+1)
	}

	chainWork := new(big.Int).SetBytes(parent.ChainWork)
	chainWork.Add(chainWork, work.CalcBlockWork(binary.LittleEndian.Uint32(header.Bits.CloneBytes())))

	height := parent.Height + 1

	// A chain rooted on an old block can carry far less than today's difficulty, so a header with
	// no more chain work than the best block is neither kept nor remembered.
	_, bestMeta, err := u.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil || bestMeta == nil {
		return 0, false, errors.NewProcessingError("failed to read the best block header", err)
	}

	if chainWork.Cmp(new(big.Int).SetBytes(bestMeta.ChainWork)) <= 0 {
		return 0, false, errors.NewProcessingError("chain work at height %d is not above the best block's at height %d", height, bestMeta.Height)
	}
	checked.add(&blockchain.BranchHeader{Header: header, Height: height, ChainWork: chainWork.FillBytes(make([]byte, chainhash.HashSize))})

	return height, false, nil
}

// queuedKeepHeight is the delete-at height for the subtree files of a queued block at height: the
// height plus retention, capped at the largest height.
func (u *Server) queuedKeepHeight(height uint32) uint32 {
	dah := uint64(height) + uint64(u.settings.GetSubtreeValidationBlockHeightRetention())
	if dah > uint64(^uint32(0)) {
		dah = uint64(^uint32(0))
	}

	return uint32(dah) // #nosec G115 -- capped to the uint32 range above
}

// queuedKeepSlot is the one slot a queued block's keep holds while it runs.
func (u *Server) queuedKeepSlot() *semaphore.Weighted {
	u.queuedKeepSlotOnce.Do(func() {
		u.queuedKeepSlotWeighted = semaphore.NewWeighted(1)
		u.queuedKeepCheckedHeaders = newCheckedHeaders(queuedKeepCheckedMax)
		u.queuedKeepWaitingChildren = newWaitingChildren(queuedKeepWaitingMax, queuedKeepWaitingSubtreesMax)
		u.queuedKeepBindWeighted = semaphore.NewWeighted(queuedKeepBindSlotsMax)
	})

	return u.queuedKeepSlotWeighted
}

// queuedKeepChecked is the queued headers that passed checkedQueuedBlockHeight.
func (u *Server) queuedKeepChecked() *checkedHeaders {
	u.queuedKeepSlot()

	return u.queuedKeepCheckedHeaders
}

// queuedKeepBindSlots bounds the subtree-list bindings of queued blocks running at once.
func (u *Server) queuedKeepBindSlots() *semaphore.Weighted {
	u.queuedKeepSlot()

	return u.queuedKeepBindWeighted
}

// queuedKeepWaiting is the queued blocks held until their parent passes its check.
func (u *Server) queuedKeepWaiting() *waitingChildren {
	u.queuedKeepSlot()

	return u.queuedKeepWaitingChildren
}

// releaseQueuedKeepChildren marks the queued blocks held for parent ready, when parent passes its
// check or is validated, and starts the one background drain if none runs. The drain takes them one
// at a time, so a ready block counts against the hold's bounds until its keep starts.
func (u *Server) releaseQueuedKeepChildren(ctx context.Context, parent *chainhash.Hash) {
	if !u.queuedKeepWaiting().release(*parent) {
		return
	}

	ctx = context.WithoutCancel(ctx)

	go func() {
		for child := u.queuedKeepWaiting().next(); child != nil; child = u.queuedKeepWaiting().next() {
			func() {
				defer recoverChildPanic(u.logger, recoveredPanicPathBlockFound, nil, nil, "[releaseQueuedKeepChildren][%s] child %s", parent.String(), child.Hash().String())

				u.keepQueuedBlock(ctx, child, true)
			}()
		}
	}()
}

// holdQueuedBlock holds a block whose parent is neither stored nor checked, keeping only its header
// and subtree list, so a peer's coinbase or body is not held with it.
func (u *Server) holdQueuedBlock(ctx context.Context, block *model.Block, released bool) {
	for _, dropped := range u.queuedKeepWaiting().add(&model.Block{Header: block.Header, Subtrees: slices.Clone(block.Subtrees)}) {
		// A block with no subtrees was held only to release its children; it has no files to lose.
		if len(dropped.Subtrees) == 0 {
			continue
		}

		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] dropped the queued block waiting for its parent %s: the hold is full or the block lists more subtrees than it holds, so its subtree files keep their arrival height", dropped.Hash().String(), dropped.Header.HashPrevBlock.String())
		prometheusBlockValidationQueuedKeeps.WithLabelValues(queuedKeepResultDropped).Inc()
	}

	// The parent may have passed or been stored after this block's check and released its
	// children before the add, so it is asked again now the block is held.
	if !released && u.queuedKeepParentReady(ctx, block.Header.HashPrevBlock) {
		u.releaseQueuedKeepChildren(ctx, block.Header.HashPrevBlock)
	}
}

// queuedKeepParentReady reports whether parent is a checked queued block or stored.
func (u *Server) queuedKeepParentReady(ctx context.Context, parent *chainhash.Hash) bool {
	if _, found := u.queuedKeepChecked().get(*parent); found {
		return true
	}

	readCtx, cancel := context.WithTimeout(ctx, queuedKeepTimeout)
	defer cancel()

	header, meta, err := u.blockchainClient.GetBlockHeader(readCtx, parent)

	return err == nil && header != nil && meta != nil
}

// waitingChildren holds queued blocks by parent hash, up to maxBlocks blocks listing up to
// maxSubtrees subtree hashes in all, dropping the oldest first. A released block stays counted, in
// ready, until next hands it to the drain.
type waitingChildren struct {
	mu          sync.Mutex
	maxBlocks   int
	maxSubtrees int
	subtrees    int
	byParent    map[chainhash.Hash][]*model.Block
	ready       []*model.Block
	order       []*model.Block
	draining    bool
}

func newWaitingChildren(maxBlocks, maxSubtrees int) *waitingChildren {
	return &waitingChildren{maxBlocks: maxBlocks, maxSubtrees: maxSubtrees, byParent: make(map[chainhash.Hash][]*model.Block)}
}

// add holds block and returns the blocks dropped to stay within the bounds, block itself included
// when it lists more subtrees than the bound or is the oldest.
func (w *waitingChildren) add(block *model.Block) []*model.Block {
	if len(block.Subtrees) > w.maxSubtrees {
		return []*model.Block{block}
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	hash := *block.Hash()

	for _, held := range w.order {
		if *held.Hash() == hash {
			return nil
		}
	}

	parent := *block.Header.HashPrevBlock
	w.byParent[parent] = append(w.byParent[parent], block)
	w.order = append(w.order, block)
	w.subtrees += len(block.Subtrees)

	var dropped []*model.Block

	for len(w.order) > w.maxBlocks || w.subtrees > w.maxSubtrees {
		dropped = append(dropped, w.order[0])
		w.remove(w.order[0])
	}

	return dropped
}

// release marks the blocks held for parent ready, and reports whether the caller must start the
// drain: there are ready blocks and no drain runs.
func (w *waitingChildren) release(parent chainhash.Hash) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.ready = append(w.ready, w.byParent[parent]...)
	delete(w.byParent, parent)

	if w.draining || len(w.ready) == 0 {
		return false
	}

	w.draining = true

	return true
}

// next takes the oldest ready block off the hold, or ends the drain and returns nil when none is
// ready.
func (w *waitingChildren) next() *model.Block {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.ready) == 0 {
		w.draining = false

		return nil
	}

	block := w.ready[0]
	w.remove(block)

	return block
}

// remove drops block from the hold, held or ready.
func (w *waitingChildren) remove(block *model.Block) {
	parent := *block.Header.HashPrevBlock

	if siblings, found := w.byParent[parent]; found {
		siblings = slices.DeleteFunc(siblings, func(held *model.Block) bool { return held == block })
		if len(siblings) == 0 {
			delete(w.byParent, parent)
		} else {
			w.byParent[parent] = siblings
		}
	}

	w.ready = slices.DeleteFunc(w.ready, func(held *model.Block) bool { return held == block })
	w.order = slices.DeleteFunc(w.order, func(held *model.Block) bool { return held == block })
	w.subtrees -= len(block.Subtrees)
}

// checkedHeaders holds up to max headers. When full it adds a header only if it is higher than the
// lowest one held, and drops that lowest one, so headers below the queue go before the queued
// ancestors a difficulty calculation reads.
type checkedHeaders struct {
	mu      sync.Mutex
	max     int
	headers map[chainhash.Hash]*blockchain.BranchHeader
}

func newCheckedHeaders(maxHeaders int) *checkedHeaders {
	return &checkedHeaders{max: maxHeaders, headers: make(map[chainhash.Hash]*blockchain.BranchHeader, maxHeaders)}
}

func (c *checkedHeaders) get(hash chainhash.Hash) (*blockchain.BranchHeader, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	header, ok := c.headers[hash]

	return header, ok
}

func (c *checkedHeaders) add(header *blockchain.BranchHeader) {
	c.mu.Lock()
	defer c.mu.Unlock()

	hash := *header.Header.Hash()
	if _, ok := c.headers[hash]; ok {
		return
	}

	if len(c.headers) >= c.max {
		var (
			lowest       chainhash.Hash
			lowestHeight uint32
			seen         bool
		)

		for held, heldHeader := range c.headers {
			if !seen || heldHeader.Height < lowestHeight {
				lowest, lowestHeight, seen = held, heldHeader.Height, true
			}
		}

		if header.Height <= lowestHeight {
			return
		}

		delete(c.headers, lowest)
	}

	c.headers[hash] = header
}
