package blockvalidation

import (
	"context"
	"encoding/binary"
	"math/big"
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
// subtree files' deletion to the block's own height plus retention, once its header carries the
// difficulty its position in the chain requires.

// queuedSubtreeKeepConcurrency is how many of a queued block's subtrees are kept at once.
const queuedSubtreeKeepConcurrency = 32

// queuedKeepCheckedMax bounds the checked queued headers kept for checking their children. It is
// more than twice the 2,016 blocks the oldest difficulty rule reads back.
const queuedKeepCheckedMax = 4096

// Results of a queued block's keep, the result label of the queued subtree keeps counter.
const (
	queuedKeepResultKept         = "kept"
	queuedKeepResultNotChecked   = "not_checked"
	queuedKeepResultNoSlot       = "no_slot"
	queuedKeepResultDeadline     = "deadline"
	queuedKeepResultStoreFailure = "store_failure"
)

// queuedKeepTimeout bounds checking a queued block's header, and, separately, keeping its subtree
// files once it holds the keep slot.
var queuedKeepTimeout = 5 * time.Second

// queuedKeepWait is how long a queued block waits for another block's keep to finish before it
// gives up its own keep.
var queuedKeepWait = 5 * time.Second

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
// files to the block's height plus retention, extend-only, so a later deletion or a permanent file
// is left alone and a file not there is passed over. A block whose height cannot be checked is not
// kept. A failure is logged and counted: the block is queued either way.
func (u *Server) keepQueuedBlockSubtrees(ctx context.Context, block *model.Block) {
	if u.subtreeStore == nil {
		return
	}

	ctx = context.WithoutCancel(ctx)

	checkCtx, checkCancel := context.WithTimeout(ctx, queuedKeepTimeout)
	height, err := u.checkedQueuedBlockHeight(checkCtx, block.Header)

	checkCancel()

	if err != nil {
		u.logger.Warnf("[keepQueuedBlockSubtrees][%s] did not keep the queued block's subtree files: %v", block.Hash().String(), err)
		prometheusBlockValidationQueuedKeeps.WithLabelValues(queuedKeepResultNotChecked).Inc()

		return
	}

	// A block with no subtrees has nothing to keep; its header is checked so its children can be.
	if len(block.Subtrees) == 0 {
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
		lastErr error
		group   errgroup.Group
	)

	// Subtrees are kept side by side to shorten the keep; the deadline can still leave a large
	// block's later subtrees unkept.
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
			defer recoverChildPanic(u.logger, recoveredPanicPathBlockFound, nil, func(err error) {
				mu.Lock()
				failed++
				lastErr = err
				mu.Unlock()
			}, "[keepQueuedBlockSubtrees][%s] subtree %s", block.Hash().String(), subtreeHash.String())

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

	result := queuedKeepResultKept

	switch {
	case stoppedAt >= 0:
		result = queuedKeepResultDeadline
	case failed > 0:
		result = queuedKeepResultStoreFailure
	}

	prometheusBlockValidationQueuedKeeps.WithLabelValues(result).Inc()
}

// checkedQueuedBlockHeight checks a queued block's header as full validation checks its
// difficulty, and returns its height. The parent must be stored or a queued block that passed this
// check, so the height follows from a chain of headers that each carry the work their position
// requires. A checked header is remembered for its children.
func (u *Server) checkedQueuedBlockHeight(ctx context.Context, header *model.BlockHeader) (uint32, error) {
	if err := catchup.ValidateHeaderProofOfWork(header, u.settings.ChainCfgParams); err != nil {
		return 0, err
	}

	// A header far in the future could otherwise claim testnet's minimum difficulty again and again.
	if err := catchup.ValidateHeaderTimestamp(header); err != nil {
		return 0, err
	}

	checked := u.queuedKeepChecked()

	parent, found := checked.get(*header.HashPrevBlock)
	if !found {
		parentHeader, parentMeta, err := u.blockchainClient.GetBlockHeader(ctx, header.HashPrevBlock)
		if err != nil || parentHeader == nil || parentMeta == nil {
			return 0, errors.NewProcessingError("parent %s is neither stored nor a checked queued block", header.HashPrevBlock.String(), err)
		}

		parent = &blockchain.BranchHeader{Header: parentHeader, Height: parentMeta.Height, ChainWork: parentMeta.ChainWork}
	}

	// A fresh calculator, so no cached answer outlives the checked headers it read.
	difficulty, err := blockchain.NewDifficulty(nil, u.logger, u.settings)
	if err != nil {
		return 0, errors.NewProcessingError("failed to create the difficulty calculator", err)
	}

	expected, err := difficulty.CalcNextWorkRequiredFrom(ctx, blockchain.NewBranchSource(u.blockchainClient, checked.get), parent.Header, parent.Height, int64(header.Timestamp))
	if err != nil || expected == nil {
		return 0, errors.NewProcessingError("failed to compute the difficulty required at height %d", parent.Height+1, err)
	}

	if header.Bits != *expected {
		return 0, errors.NewProcessingError("difficulty bits %s are not the %s required at height %d", header.Bits.String(), expected.String(), parent.Height+1)
	}

	chainWork := new(big.Int).SetBytes(parent.ChainWork)
	chainWork.Add(chainWork, work.CalcBlockWork(binary.LittleEndian.Uint32(header.Bits.CloneBytes())))

	height := parent.Height + 1

	// A chain rooted on an old block can carry far less than today's difficulty, so a header with
	// no more chain work than the best block is neither kept nor remembered.
	_, bestMeta, err := u.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil || bestMeta == nil {
		return 0, errors.NewProcessingError("failed to read the best block header", err)
	}

	if chainWork.Cmp(new(big.Int).SetBytes(bestMeta.ChainWork)) <= 0 {
		return 0, errors.NewProcessingError("chain work at height %d is not above the best block's at height %d", height, bestMeta.Height)
	}
	checked.add(&blockchain.BranchHeader{Header: header, Height: height, ChainWork: chainWork.FillBytes(make([]byte, chainhash.HashSize))})

	return height, nil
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
	})

	return u.queuedKeepSlotWeighted
}

// queuedKeepChecked is the queued headers that passed checkedQueuedBlockHeight.
func (u *Server) queuedKeepChecked() *checkedHeaders {
	u.queuedKeepSlot()

	return u.queuedKeepCheckedHeaders
}

// checkedHeaders holds up to max headers, dropping the oldest first.
type checkedHeaders struct {
	mu      sync.Mutex
	max     int
	headers map[chainhash.Hash]*blockchain.BranchHeader
	order   []chainhash.Hash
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

	if len(c.order) >= c.max {
		delete(c.headers, c.order[0])
		c.order = c.order[1:]
	}

	c.headers[hash] = header
	c.order = append(c.order, hash)
}
