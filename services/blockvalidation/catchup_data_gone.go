package blockvalidation

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
)

// peerNotFoundKey marks a peer fetch error where the peer answered HTTP 404.
const peerNotFoundKey = "catchup_peer_not_found"

// blockDataGoneKey carries a *blockDataGone on the all-peers-failed error of a subtree that every
// peer catch-up asked answered with a 404.
const blockDataGoneKey = "catchup_block_data_gone"

// blockDataGoneRecheckInterval is how long catch-up stays stopped at a block whose data is gone
// from every peer before one catch-up checks whether a peer serves it again.
const blockDataGoneRecheckInterval = 10 * time.Minute

// blockDataGone records a block whose subtree data no peer can serve any more. Catch-up cannot get
// past it, so the node stays at the block's parent until a peer serves the data or it is reseeded.
type blockDataGone struct {
	blockHash   chainhash.Hash
	parentHash  chainhash.Hash
	height      uint32
	subtreeHash chainhash.Hash
	peers       int
	recheckAt   time.Time
}

// markPeerNotFound marks wrapped when the HTTP error under it is the peer's 404. util.buildHTTPError
// codes a 404, and only a 404, as ErrNotFound.
func markPeerNotFound(wrapped *errors.Error, httpErr error) *errors.Error {
	if errors.Is(httpErr, errors.ErrNotFound) {
		wrapped.SetData(peerNotFoundKey, true)
	}

	return wrapped
}

// isPeerNotFound reports whether err is a peer's 404 for a subtree or its data.
func isPeerNotFound(err error) bool {
	return err != nil && hasErrorMarker(err, peerNotFoundKey)
}

// withBlockDataGone attaches the gone record for block's subtree to the all-peers-failed error.
func withBlockDataGone(err *errors.Error, block *model.Block, subtreeHash *chainhash.Hash, peers int) *errors.Error {
	gone := &blockDataGone{
		blockHash:   *block.Hash(),
		parentHash:  *block.Header.HashPrevBlock,
		height:      block.Height,
		subtreeHash: *subtreeHash,
		peers:       peers,
	}
	err.SetData(blockDataGoneKey, gone)

	return err
}

// blockDataGoneFrom returns the gone record carried anywhere in err's chain, or nil.
func blockDataGoneFrom(err error) *blockDataGone {
	var e *errors.Error
	if !errors.As(err, &e) {
		return nil
	}

	for depth := 0; e != nil && depth < markerChainDepth; depth++ {
		if gone, ok := e.GetData(blockDataGoneKey).(*blockDataGone); ok && gone != nil {
			return gone
		}

		next := e.WrappedErr()
		if next == nil {
			return nil
		}

		var wrapped *errors.Error
		if !errors.As(next, &wrapped) {
			return nil
		}

		e = wrapped
	}

	return nil
}

// stopCatchupForGoneData records that every peer answered 404 for a block's data. It logs the
// error once per block, and a shorter line on each recheck that finds the data still gone.
func (u *Server) stopCatchupForGoneData(found *blockDataGone) {
	gone := *found
	gone.recheckAt = time.Now().Add(blockDataGoneRecheckInterval)

	u.blockDataGoneMu.Lock()
	previous := u.blockDataGone
	u.blockDataGone = &gone
	u.blockDataGoneMu.Unlock()

	prometheusCatchupBlockDataGone.Set(1)

	if previous != nil && previous.blockHash == gone.blockHash {
		u.logger.Infof("[catchup] Block %s at height %d: its data is still gone from every peer; checking again in %s", gone.blockHash.String(), gone.height, blockDataGoneRecheckInterval)
		return
	}

	u.logger.Errorf("[catchup] Block %s at height %d cannot be validated: all %d peers asked answered 404 for its subtree %s, so its data is gone from every peer. This node stays at height %d and needs a reseed. Catchup stops retrying, charges no peer, and checks again every %s in case a peer serves the data", gone.blockHash.String(), gone.height, gone.peers, gone.subtreeHash.String(), gone.height-1, blockDataGoneRecheckInterval)
}

// skipCatchupWhileDataGone reports whether a catch-up should be skipped because the node is still
// at the parent of a block whose data is gone and the next recheck is not due. Any target is
// skipped: a catch-up from that tip must fetch the gone block first. The stop ends when the tip
// moves. It fails open when the tip cannot be read.
func (u *Server) skipCatchupWhileDataGone(ctx context.Context, target *chainhash.Hash) bool {
	u.blockDataGoneMu.Lock()
	gone := u.blockDataGone
	u.blockDataGoneMu.Unlock()

	if gone == nil || u.blockchainClient == nil {
		return false
	}

	tip, _, err := u.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil || tip == nil {
		return false
	}

	if *tip.Hash() != gone.parentHash {
		u.logger.Infof("[catchup] The tip moved past height %d, so the stop for block %s, whose data was gone from every peer, has ended", gone.height-1, gone.blockHash.String())
		u.clearBlockDataGone()

		return false
	}

	if !time.Now().Before(gone.recheckAt) {
		return false
	}

	u.logger.Debugf("[catchup] Skipping catchup towards %s: block %s at height %d has no data on any peer; next check at %s", target.String(), gone.blockHash.String(), gone.height, gone.recheckAt.Format(time.RFC3339))

	return true
}

// clearBlockDataGone ends the stop.
func (u *Server) clearBlockDataGone() {
	u.blockDataGoneMu.Lock()
	u.blockDataGone = nil
	u.blockDataGoneMu.Unlock()

	prometheusCatchupBlockDataGone.Set(0)
}
