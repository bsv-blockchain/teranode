package rewindblockchain

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/util/lanereader"
)

// laneIndexWait bounds the wait for the lane index's first load at lanes.
const laneIndexWait = 2 * time.Minute

// preflightResult holds everything the phases need to know up-front.
type preflightResult struct {
	target      uint32
	tip         uint32
	targetHash  *chainhash.Hash
	deleteList  []blockToDelete
	deleteByID  map[uint32]struct{}
	deleteByHsh map[chainhash.Hash]struct{}

	// persisterHeight is state["BlockPersisterHeight"] as read before any
	// mutation, and persisterHeightKnown says whether it decoded. Phase 3
	// refuses to raise it; Phase 4 asserts it never went up.
	persisterHeight      uint32
	persisterHeightKnown bool

	// judge answers, at utxostore_laneMigration lanes, whether the chain ending at the target mined
	// a lane position; nil below lanes.
	judge *lanereader.ParentJudge
	// forkJudges answer the same for the fork chains the rewind keeps (loadForkJudges).
	forkJudges []*lanereader.ParentJudge
}

// blockToDelete is one row from the enumeration query, preserving processing
// order (descending height, descending id).
type blockToDelete struct {
	id     uint32
	hash   *chainhash.Hash
	height uint32
}

// preflight validates gates, resolves the target height, and enumerates the
// block rows that will be deleted.
func (e *env) preflight(ctx context.Context) (*preflightResult, error) {
	// 1. FSM state check.
	fsmState, err := e.blockchainStore.GetFSMState(ctx)
	if err != nil {
		return nil, errors.NewStorageError("failed to read FSM state", err)
	}

	normalised := strings.ToUpper(strings.TrimSpace(fsmState))
	if normalised != "IDLE" && normalised != "" {
		if !e.opts.ForceNotIdle {
			return nil, errors.NewProcessingError("FSM state is %q, expected IDLE; pass --force-not-idle to override", fsmState)
		}
		e.logger.Warnf("FSM state is %q but --force-not-idle given; proceeding anyway", fsmState)
	}

	// 2. Resolve target height.
	target, targetHash, err := e.resolveTarget(ctx)
	if err != nil {
		return nil, err
	}

	// 3. Read current tip.
	_, tipMeta, err := e.blockchainStore.GetBestBlockHeader(ctx)
	if err != nil {
		return nil, errors.NewStorageError("failed to read best block", err)
	}

	tip := tipMeta.Height

	e.logger.Infof("current tip height=%d; target height=%d", tip, target)

	if tip < target {
		return nil, errors.NewProcessingError("current tip %d is below requested target %d; refusing", tip, target)
	}

	// 4. Depth guard. At lanes step 6-. sets a stricter limit with no override.
	lanes := e.settings != nil && e.settings.UtxoStore.LaneMigration.StopsMinedWrites()
	if !lanes && tip-target > coinbaseMaturity && !e.opts.ForceDeep {
		return nil, errors.NewProcessingError("rewind depth %d exceeds coinbase maturity (%d); pass --force-deep to override", tip-target, coinbaseMaturity)
	}

	// 4b. The stamp boundary, with NO override. A store whose UTXOs carry their block permanently
	// once a partition is stamped can never take that write back, and its undo copies and preserved
	// parents carry the same pairs. Deleting blocks down to a target that leaves a stamped height
	// less than the stamp depth below the new tip would let the chain change beneath those pairs
	// with nothing to correct them; the only recovery from that state is a resync, so the tool
	// refuses before it starts.
	if err := e.refuseBelowStampBoundary(ctx, target); err != nil {
		return nil, err
	}

	// 5. Capture the pre-run block persister height. Reading it here means a
	// genuine storage failure aborts before Phase 0 mutates anything.
	persisterHeight, persisterHeightKnown, err := e.readBlockPersisterHeight(ctx)
	if err != nil {
		return nil, err
	}

	switch {
	case !persisterHeightKnown:
		e.logger.Infof("state[%s] not set or undecodable; it will be left untouched", blockPersisterHeightKey)
	case persisterHeight <= target:
		e.logger.Infof("state[%s]=%d (target %d); it will be left untouched", blockPersisterHeightKey, persisterHeight, target)
	default:
		e.logger.Infof("state[%s]=%d (target %d); it will be rewritten down to the target", blockPersisterHeightKey, persisterHeight, target)
	}

	e.warnOnPersisterAnomalies(ctx, target, persisterHeight, persisterHeightKnown)

	// 6. Enumerate blocks above target.
	deleteList, err := e.enumerateBlocksAboveTarget(ctx, target)
	if err != nil {
		return nil, err
	}

	byID := make(map[uint32]struct{}, len(deleteList))
	byHash := make(map[chainhash.Hash]struct{}, len(deleteList))
	for _, b := range deleteList {
		byID[b.id] = struct{}{}
		byHash[*b.hash] = struct{}{}
	}

	res := &preflightResult{
		target:               target,
		tip:                  tip,
		targetHash:           targetHash,
		deleteList:           deleteList,
		deleteByID:           byID,
		deleteByHsh:          byHash,
		persisterHeight:      persisterHeight,
		persisterHeightKnown: persisterHeightKnown,
	}

	// 6-. At lanes, a depth limit with no override.
	if err = e.refuseBeyondLaneRewindDepth(ctx, res); err != nil {
		return nil, err
	}

	// 6a. At lanes the lane rows say which transactions survive. They are loaded before phase 0
	// writes anything, and in a dry run too.
	if err = e.loadLaneJudge(ctx, res); err != nil {
		return nil, err
	}

	// 6b. A transaction whose parents' spends cannot be undone stops the run here, before phase 0
	// writes anything, and in a dry run too.
	if err = e.refuseUnrecordedInputs(ctx, res); err != nil {
		return nil, err
	}

	// 7. Interactive confirmation.
	if !e.opts.AssumeYes && !e.opts.DryRun {
		if err = e.confirmPrompt(res); err != nil {
			return nil, err
		}
	}

	return res, nil
}

// refuseBeyondLaneRewindDepth refuses, at utxostore_laneMigration lanes, a rewind of more blocks
// than the lower of the lane depth and 99. --force-deep does not lift it. A coinbase can be spent
// only coinbaseMaturity blocks above its own, so within 99 blocks nothing the tool keeps can have
// spent a coinbase it removes. Below the lane depth the pruner may already have deleted a spent
// transaction.
//
// The blocks are counted from the highest block stored on any branch, or, when that is higher, from
// the newest stored lane floor's anchor plus the lane depth: the pruner anchors its floors the lane
// depth below its tip, a rewind within the limit keeps their anchor blocks, and the highest stored
// block falls with each rewind. This is a lower bound on the highest tip the pruner worked at: a
// run's floors can land after its deletes, a failed run stores none, and a late lane row deletes its
// lane's floors at and above its block.
func (e *env) refuseBeyondLaneRewindDepth(ctx context.Context, pf *preflightResult) error {
	if e.settings == nil || !e.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return nil
	}

	highest := pf.tip
	for _, block := range pf.deleteList {
		highest = max(highest, block.height)
	}

	floors, err := e.blockchainStore.NewestLaneFloors(ctx, highest+1)
	if err != nil {
		return errors.NewStorageError("could not read the newest lane floors; nothing was changed", err)
	}

	laneDepth := e.settings.LaneDepth()
	from, floorNote := highest, "no lane floor stored"

	if len(floors) > 0 {
		var anchor uint32
		for _, floor := range floors {
			anchor = max(anchor, floor.AnchorHeight)
		}

		from = max(from, anchor+laneDepth)
		floorNote = fmt.Sprintf("newest lane floor anchor %d + lane depth %d", anchor, laneDepth)
	}

	limit := min(laneDepth, coinbaseMaturity-1)

	depth := from - pf.target
	if depth <= limit {
		return nil
	}

	return errors.NewProcessingError("rewind depth %d (target %d, counted from height %d: highest stored block %d, %s) exceeds the limit of %d blocks at utxostore_laneMigration lanes, the lower of the lane depth %d and %d; nothing was changed; --force-deep does not apply at lanes, to go deeper reseed or resync the node",
		depth, pf.target, from, highest, floorNote, limit, laneDepth, coinbaseMaturity-1)
}

// targetSource is a blockchain store that answers header and meta, the target block's, as the best
// block.
type targetSource struct {
	lanereader.Source

	header *model.BlockHeader
	meta   *model.BlockHeaderMeta
}

func (s targetSource) GetBestBlockHeader(context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return s.header, s.meta, nil
}

// loadLaneJudge sets pf.judge and pf.forkJudges at utxostore_laneMigration lanes, on the chain
// ending at the target and on the surviving forks: on the tip's chain a transaction mined only in a
// rewound block would read as mined. The lane reader it starts takes the target as its best block,
// not the tip.
func (e *env) loadLaneJudge(ctx context.Context, pf *preflightResult) error {
	if e.settings == nil || !e.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return nil
	}

	header, headerMeta, err := e.blockchainStore.GetBlockHeader(ctx, pf.targetHash)
	if err != nil {
		return errors.NewStorageError("could not read the header of the target block %s; nothing was changed", pf.targetHash.String(), err)
	}

	reader := lanereader.Start(ctx, e.logger, e.settings, targetSource{Source: e.blockchainStore, header: header, meta: headerMeta})

	waitCtx, cancel := context.WithTimeout(ctx, laneIndexWait)
	defer cancel()

	for reader.Snapshot() == nil {
		select {
		case <-waitCtx.Done():
			return errors.NewServiceUnavailableError("the lane index did not load within %s; nothing was changed", laneIndexWait)
		case <-time.After(time.Second):
		}
	}

	judge := reader.ParentJudge(ctx, *pf.targetHash)

	// A judge that can answer "not mined" for no position would stop the rewind after phase 0.
	if reason := judge.Unjudgeable(); reason != "" {
		return errors.NewProcessingError("the lane index cannot tell what the chain ending at the target block %s (height %d) did not mine (%s); nothing was changed",
			pf.targetHash.String(), pf.target, reason)
	}

	pf.judge = judge

	return e.loadForkJudges(ctx, pf, reader)
}

// loadForkJudges adds a judge for the chain of each valid fork block in the window, above the lane
// depth below the target and at most the target's height, that no other such block builds on and
// whose parents lead through such blocks to the target's chain at or above the window's lower
// height. A chain that leaves the window without meeting the target's chain joins it below that
// height, so switching to it would be a reorg deeper than the lane depth: it gets no judge.
func (e *env) loadForkJudges(ctx context.Context, pf *preflightResult, reader *lanereader.Reader) error {
	var low uint32
	if depth := e.settings.LaneDepth(); pf.target > depth {
		low = pf.target - depth
	}

	refs, err := e.blockchainStore.ListBlockRefsAboveHeight(ctx, low)
	if err != nil {
		return errors.NewStorageError("could not list the blocks above height %d; nothing was changed", low, err)
	}

	// The target's chain from the target down to low, both included.
	headers, _, err := e.blockchainStore.GetBlockHeaders(ctx, pf.targetHash, uint64(pf.target-low)+1)
	if err != nil {
		return errors.NewStorageError("could not read the target's chain; nothing was changed", err)
	}

	onTargetChain := make(map[chainhash.Hash]bool, len(headers))
	for _, header := range headers {
		onTargetChain[*header.Hash()] = true
	}

	var forks []model.BlockRef

	parents := make(map[chainhash.Hash]chainhash.Hash)
	builtOn := make(map[chainhash.Hash]bool)

	for _, ref := range refs {
		if ref.Height > pf.target || onTargetChain[*ref.Hash] {
			continue
		}

		header, headerMeta, err := e.blockchainStore.GetBlockHeader(ctx, ref.Hash)
		if err != nil {
			return errors.NewStorageError("could not read the header of block %s; nothing was changed", ref.Hash.String(), err)
		}

		// An invalid block's transactions get no mined write below lanes either.
		if headerMeta.Invalid {
			continue
		}

		forks = append(forks, ref)
		parents[*ref.Hash] = *header.HashPrevBlock
		builtOn[*header.HashPrevBlock] = true
	}

	for _, fork := range forks {
		if builtOn[*fork.Hash] {
			continue
		}

		// Down the fork blocks of the window to the first block that is not one.
		below := parents[*fork.Hash]
		for next, inWindow := parents[below]; inWindow; next, inWindow = parents[below] {
			below = next
		}

		if !onTargetChain[below] {
			continue
		}

		judge := reader.ParentJudge(ctx, *fork.Hash)
		if reason := judge.Unjudgeable(); reason != "" {
			return errors.NewProcessingError("the lane index cannot tell what the chain ending at the fork block %s (height %d), which the rewind keeps, did not mine (%s); nothing was changed",
				fork.Hash.String(), fork.Height, reason)
		}

		pf.forkJudges = append(pf.forkJudges, judge)
	}

	return nil
}

// refuseBelowStampBoundary refuses a target that would leave the highest stamped height less
// than the stamp depth below the new tip. The highest stamped height is one below the stamp
// fence, so the rule is target >= fence - 1 + depth.
//
// Every store is asked the same way. A stamp fence of zero means nothing has been stamped, so
// there is no boundary and nothing is refused. That is the answer pruner.NoStamp gives for the
// sql and aerospike stores, which have no stamp at all, and the answer a utxoset store gives
// before its first partition is stamped. It is tested before the arithmetic, which would wrap.
func (e *env) refuseBelowStampBoundary(ctx context.Context, target uint32) error {
	st := e.utxoStore.Stamper()

	floors, err := st.Floors(ctx)
	if err != nil {
		return errors.NewStorageError("failed to read the UTXO store's stamp floors", err)
	}

	if floors.StampFence == 0 {
		return nil
	}

	lowest := floors.StampFence - 1 + st.StampDepth()
	if target >= lowest {
		return nil
	}

	return errors.NewProcessingError("target %d would leave the UTXO store's highest stamped height %d less than %d blocks below the tip; the stamped pairs can never be taken back and there is no override, the lowest safe target is %d and anything deeper needs a resync",
		target, floors.StampFence-1, st.StampDepth(), lowest)
}

// warnOnPersisterAnomalies cross-checks the state key against the persister's
// real position and speaks up about the two states an operator needs to know
// before confirming a destructive run.
//
// The tool cannot repair either of them: this guard only stops it from creating
// the first, and the second is what made someone reach for a rewind in the first
// place. Both are diagnostics — never fatal.
func (e *env) warnOnPersisterAnomalies(ctx context.Context, target, persisterHeight uint32, persisterHeightKnown bool) {
	realHeight, realKnown := e.blockPersisterGroundTruth(ctx)
	if !realKnown {
		return
	}

	// An inflated key: the blocks table says the persister is at realHeight, the
	// key claims higher. Nothing legitimate writes a value above ground truth,
	// so this is the fingerprint of a pre-fix run of this tool.
	if persisterHeightKnown && persisterHeight > realHeight {
		e.logger.Warnf("state[%s]=%d is ahead of the real block persister position %d (lowest unpersisted block is %d): the value was inflated by an earlier run of this tool (issue 1340) or another writer, and this run cannot repair it — delete the state row and let block persister republish it on next start",
			blockPersisterHeightKey, persisterHeight, realHeight, realHeight+1)
	}

	// A large lag: the rewind will not move where the persister resumes, and the
	// pruner stays gated there until it catches up.
	if target > realHeight && target-realHeight > coinbaseMaturity {
		e.logger.Warnf("block persister is %d blocks behind the target (real position %d, target %d): it will resume from %d after the rewind and the pruner stays gated there",
			target-realHeight, realHeight, target, realHeight+1)
	}
}

// resolveTarget picks a target height from --target-height, or failing that,
// decodes state["BlockAssembler"].
func (e *env) resolveTarget(ctx context.Context) (uint32, *chainhash.Hash, error) {
	if e.opts.TargetHeight >= 0 {
		height := uint32(e.opts.TargetHeight)
		block, err := e.blockchainStore.GetBlockByHeight(ctx, height)
		if err != nil {
			return 0, nil, errors.NewStorageError("failed to look up block at target height %d", height, err)
		}
		return height, block.Hash(), nil
	}

	stateBytes, err := e.blockchainStore.GetState(ctx, blockassembly.StateKey)
	if err != nil {
		return 0, nil, errors.NewStorageError(`failed to read state["BlockAssembler"] (pass --target-height to override)`, err)
	}

	header, height, err := blockassembly.DecodeState(stateBytes)
	if err != nil {
		return 0, nil, errors.NewProcessingError(`failed to decode state["BlockAssembler"] (pass --target-height to override)`, err)
	}

	return height, header.Hash(), nil
}

// enumerateBlocksAboveTarget delegates to the blockchain store's
// ListBlockRefsAboveHeight helper (which already returns the rows ordered
// by (height DESC, id DESC) across all branches).
func (e *env) enumerateBlocksAboveTarget(ctx context.Context, target uint32) ([]blockToDelete, error) {
	refs, err := e.blockchainStore.ListBlockRefsAboveHeight(ctx, target)
	if err != nil {
		return nil, err
	}

	out := make([]blockToDelete, 0, len(refs))
	for _, r := range refs {
		out = append(out, blockToDelete{id: r.ID, hash: r.Hash, height: r.Height})
	}
	return out, nil
}

// confirmPrompt shows the summary and waits for y/N from Options.Stdin.
func (e *env) confirmPrompt(r *preflightResult) error {
	if e.opts.Stdout != nil {
		fmt.Fprintf(e.opts.Stdout, "\nAbout to rewind the blockchain:\n")
		fmt.Fprintf(e.opts.Stdout, "  current tip: %d\n", r.tip)
		fmt.Fprintf(e.opts.Stdout, "  target:      %d\n", r.target)
		fmt.Fprintf(e.opts.Stdout, "  blocks to delete (main + fork): %d\n", len(r.deleteList))
		fmt.Fprintf(e.opts.Stdout, "  This operation is DESTRUCTIVE and CANNOT be undone.\n")
		fmt.Fprintf(e.opts.Stdout, "\nProceed? [y/N] ")
	}

	if e.opts.Stdin == nil {
		return errors.NewProcessingError("no stdin available; pass --assume-yes")
	}

	reader := bufio.NewReader(e.opts.Stdin)

	// ReadString returns the data read *and* io.EOF when the input has no
	// trailing newline, so `printf y | teranode-cli ...` must not be treated
	// as a read failure.
	line, err := reader.ReadString('\n')
	if err != nil && !(errors.Is(err, io.EOF) && line != "") {
		if errors.Is(err, io.EOF) {
			return errors.NewProcessingError("no input on stdin (not a TTY?); re-run with an interactive shell (kubectl exec -it, or docker compose run for a stopped stack) or pass --assume-yes")
		}

		return errors.NewProcessingError("failed to read confirmation", err)
	}

	line = strings.ToLower(strings.TrimSpace(line))
	if line != "y" && line != "yes" {
		return errors.NewProcessingError("aborted by user")
	}

	return nil
}
