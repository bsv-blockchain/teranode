package blockvalidation

import (
	"context"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
)

// Block validation's two mined-state checks from the lane index: the parent check and the check
// that a block re-includes no transaction already mined on its chain. At utxostore_laneMigration
// shadow each is answered from the process's lane index beside today's answer and counted
// (util/lanereader); neither changes a verdict. At lanes, where the mined write stops, the lane
// index answers both (laneParentsContext, refuseRepeatedLaneRows), and each waits for the chain's
// rows to load and for its verdict. At shadow the loading and the duplicate comparison run in the
// background, and each parent's lookup runs on the parent check's own goroutine. At off there is no
// lane index and both do nothing.

// duplicatesTimeout bounds loading a block's ancestry for the duplicate check's shadow, waiting
// for another load included. A variable so a test can shorten it.
var duplicatesTimeout = 10 * time.Second

// laneParentsContext is ctx carrying block's parent check from the lane index, judged on the chain
// ending at its parent: at lanes the judge that answers it, at shadow its shadow, and at off
// nothing. At lanes a node without a lane index judges no outside parent, so a block with one is
// retried.
func (u *BlockValidation) laneParentsContext(ctx context.Context, block *model.Block) context.Context {
	if block == nil || block.Header == nil || block.Header.HashPrevBlock == nil {
		return ctx
	}

	r := lanereader.Current()

	if u.settings != nil && u.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return model.ContextWithLaneParentJudge(ctx, r.ParentJudge(ctx, *block.Header.HashPrevBlock))
	}

	if r == nil {
		return ctx
	}

	return model.ContextWithLaneParentObserver(ctx, r.BlockParents(ctx, *block.Header.HashPrevBlock))
}

// refuseRepeatedLaneRows is the duplicate check at lanes, where the mined write that found a repeat
// no longer runs: block's rows, built and not yet stored, against the rows of the chain ending at
// its parent (lanereader.Reader.BlockRepeats). A position that chain already took is a transaction
// already mined on the block's chain, and the block is invalid, as the mined write found it. When
// the index cannot say, the error is a service error, so mined_set stays false and the block is
// tried again, as after a failed mined write.
func refuseRepeatedLaneRows(ctx context.Context, block *model.Block, rows []lane.MapRow) error {
	taken, unjudged, err := lanereader.Current().BlockRepeats(ctx, *block.Header.HashPrevBlock, rows)

	switch {
	case err != nil:
		return errors.NewServiceError("[setTxMined][%s] checking the block's lane rows against its chain", block.Hash().String(), err)
	case taken > 0:
		return errors.NewBlockInvalidError("[setTxMined][%s] %d of the block's transactions are already mined on its chain", block.Hash().String(), taken)
	case unjudged != "":
		return errors.NewServiceError("[setTxMined][%s] the lane index cannot check the block's transactions against its chain (%s)", block.Hash().String(), unjudged)
	}

	return nil
}

// shadowLaneDuplicates compares, in the background, the lane index's answer to the duplicate check
// with setMined's verdict err for block, stored as blockID, and returns err unchanged. A verdict
// that is neither a pass nor ErrBlockInvalid, and an unset, are not compared.
func shadowLaneDuplicates(ctx context.Context, block *model.Block, blockID uint32, unsetMined []bool, err error) error {
	r := lanereader.Current()
	if r == nil || (len(unsetMined) > 0 && unsetMined[0]) {
		return err
	}

	duplicate := errors.Is(err, errors.ErrBlockInvalid)
	if err != nil && !duplicate {
		return err
	}

	hash := *block.Hash()

	go func() {
		prepareCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), duplicatesTimeout)
		defer cancel()

		r.ShadowDuplicates(prepareCtx, hash, blockID, duplicate)
	}()

	return err
}
