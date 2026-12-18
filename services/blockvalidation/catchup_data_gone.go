package blockvalidation

import (
	"context"
	"slices"
	"sync/atomic"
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
// from the peers asked before one catch-up checks whether a peer serves it again.
const blockDataGoneRecheckInterval = 10 * time.Minute

// blockDataGone records a block whose subtree data every peer asked answered 404 for. Catch-up
// cannot get past it until a peer serves the data, so the node stays at the block's parent; if no
// peer serves it, it needs a reseed.
type blockDataGone struct {
	blockHash   chainhash.Hash
	parentHash  chainhash.Hash
	height      uint32
	subtreeHash chainhash.Hash
	peers       int
	// sourcePeers holds the catch-up peers whose own copy of the block named the gone subtree. Only
	// they are skipped while the stop holds. The subtree list in a block body is not checked against
	// the header before validation, so a peer could name a subtree that does not exist; skipping
	// the honest peers that answered 404 for it would let that peer stall catch-up. Another peer's
	// block gets a catch-up of its own.
	sourcePeers []string
	// goneBlocks holds every child of the same parent this stop has covered, so the error is logged
	// once per block even when verdicts alternate between children.
	goneBlocks []chainhash.Hash
	recheckAt  time.Time
	// recheckAdmitted is set when a catchup item runs because the recheck is due. Only a verdict
	// from that item sets a new recheckAt. An item that ends without one gets a new recheckAt from
	// endRecheckAdmission, so each recheck uses up an interval.
	recheckAdmitted bool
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
func withBlockDataGone(err *errors.Error, block *model.Block, subtreeHash *chainhash.Hash, peersAsked int, sourcePeerID string) *errors.Error {
	var sourcePeers []string
	if sourcePeerID != "" {
		sourcePeers = []string{sourcePeerID}
	}

	gone := &blockDataGone{
		blockHash:   *block.Hash(),
		parentHash:  *block.Header.HashPrevBlock,
		height:      block.Height,
		subtreeHash: *subtreeHash,
		peers:       peersAsked,
		sourcePeers: sourcePeers,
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

// readTipHash reads the best block hash, bounded by catchupTipReadTimeout so a blockchain service
// that never answers cannot hold the catch-up consumer.
func (u *Server) readTipHash(ctx context.Context) (*chainhash.Hash, error) {
	readCtx, cancel := context.WithTimeout(ctx, catchupTipReadTimeout)
	defer cancel()

	// Uncached: the store's response cache can still hold the previous tip just after a block
	// commits, and a stale tip would keep or skip on a stop whose parent is no longer the tip.
	tip, _, err := u.blockchainClient.GetBestBlockHeaderUncached(readCtx)
	if err != nil {
		return nil, err
	}

	if tip == nil {
		return nil, errors.NewProcessingError("no best block header")
	}

	return tip.Hash(), nil
}

// stopCatchupForGoneData records that every peer asked answered 404 for a block's data. It logs the
// error once per block, and a shorter line on each recheck that finds the data still gone.
//
// Catch-up validates the blocks before the gone one first, so the tip is normally its parent. If
// the tip is another block, another path moved it or a block before the gone one failed, and no
// stop is recorded. If the tip cannot be read, the stop is recorded and the next skip checks it.
// It reports whether a stop was recorded.
func (u *Server) stopCatchupForGoneData(ctx context.Context, found *blockDataGone) bool {
	if u.blockchainClient != nil {
		tip, err := u.readTipHash(ctx)

		switch {
		case err != nil:
			u.logger.Warnf("[catchup] Could not read the tip after block %s was found gone from the peers asked; recording the stop, which the next catchup request checks against the tip: %v", found.blockHash.String(), err)
		case *tip != found.parentHash:
			u.logger.Infof("[catchup] Block %s at height %d has no data on the peers asked, but the tip %s is not its parent; no stop recorded", found.blockHash.String(), found.height, tip.String())
			return false
		}
	}

	gone := *found
	gone.recheckAt = time.Now().Add(blockDataGoneRecheckInterval)

	u.blockDataGoneMu.Lock()
	previous := u.blockDataGone
	repeat := false
	gone.goneBlocks = []chainhash.Hash{gone.blockHash}

	// A verdict for another child of the same tip extends the stop rather than replacing it: the
	// node is stuck at the same parent, and replacing it would let peers skipped for one child run
	// again whenever a peer's verdict on another child lands.
	if previous != nil && previous.parentHash == gone.parentHash {
		seen := previous.goneBlocks
		if len(seen) == 0 {
			seen = []chainhash.Hash{previous.blockHash}
		}

		repeat = slices.Contains(seen, gone.blockHash)

		gone.goneBlocks = seen
		if !repeat {
			gone.goneBlocks = append(slices.Clone(seen), gone.blockHash)
		}

		gone.sourcePeers = unionPeerIDs(previous.sourcePeers, gone.sourcePeers)

		// Only the run admitted as the due recheck sets a new deadline. A verdict from any other
		// run keeps it, even one that ends after it, so a verdict on another peer's block cannot
		// postpone the recheck of the peers already skipped.
		if !previous.recheckAdmitted {
			gone.recheckAt = previous.recheckAt
		}
	}
	u.blockDataGone = &gone
	u.blockDataGoneMu.Unlock()

	prometheusCatchupBlockDataGone.Set(1)

	if repeat {
		u.logger.Infof("[catchup] Block %s at height %d: its data is still gone from the peers asked; checking again in %s", gone.blockHash.String(), gone.height, time.Until(gone.recheckAt).Round(time.Second))
		return true
	}

	if gone.peers == 1 {
		u.logger.Errorf("[catchup] Block %s at height %d cannot be validated: the only peer asked answered 404 for its subtree %s, so its data looks gone. This node stays at height %d and needs a reseed unless another peer serves it. Catchup stops asking that peer, charges it in case it is lagging, and checks again on the first request after %s", gone.blockHash.String(), gone.height, gone.subtreeHash.String(), gone.height-1, blockDataGoneRecheckInterval)
		return true
	}

	u.logger.Errorf("[catchup] Block %s at height %d cannot be validated: all %d peers asked answered 404 for its subtree %s, so its data looks gone from the network. This node stays at height %d and needs a reseed unless another peer serves it. Catchup skips only the peer whose block named that subtree, tries other peers when they announce, adds no charge for these 404s, and checks again on the first request after %s", gone.blockHash.String(), gone.height, gone.peers, gone.subtreeHash.String(), gone.height-1, blockDataGoneRecheckInterval)

	return true
}

// skipCatchupWhileDataGone reports whether a catch-up should be skipped because the node is still
// at the parent of a block whose data is gone and the next recheck is not due. It skips only a
// target announced by a peer whose own block named the gone subtree, or by no named peer; any
// other peer is tried. The stop ends when this check finds the tip moved. It fails open, and logs, when the tip
// cannot be read. The recheck runs on the first item after recheckAt; nothing schedules one.
func (u *Server) skipCatchupWhileDataGone(ctx context.Context, target *chainhash.Hash, peerID string) bool {
	u.blockDataGoneMu.Lock()
	gone := u.blockDataGone
	u.blockDataGoneMu.Unlock()

	if gone == nil || u.blockchainClient == nil {
		return false
	}

	tip, err := u.readTipHash(ctx)
	if err != nil {
		u.logger.Warnf("[catchup] Could not read the tip to check the stop for block %s, whose data was gone from the peers asked; running catchup towards %s: %v", gone.blockHash.String(), target.String(), err)
		return false
	}

	if *tip != gone.parentHash {
		u.logger.Infof("[catchup] The tip moved from %s, the parent of block %s, whose data was gone from the peers asked, so the stop has ended", gone.parentHash.String(), gone.blockHash.String())
		u.clearBlockDataGone()

		return false
	}

	if !time.Now().Before(gone.recheckAt) {
		u.blockDataGoneMu.Lock()
		if u.blockDataGone == gone {
			admitted := *gone
			admitted.recheckAdmitted = true
			u.blockDataGone = &admitted
		}
		u.blockDataGoneMu.Unlock()

		return false
	}

	if peerID != "" && !slices.Contains(gone.sourcePeers, peerID) {
		u.logger.Infof("[catchup] Peer %s has not supplied a copy of block %s naming its gone data; trying it", peerID, gone.blockHash.String())
		return false
	}

	u.logger.Debugf("[catchup] Skipping catchup towards %s: block %s at height %d has no data on the peers asked; next check at %s", target.String(), gone.blockHash.String(), gone.height, gone.recheckAt.Format(time.RFC3339))

	return true
}

// endRecheckAdmission clears the mark the skip gate set when it admitted an item as the due
// recheck. The mark is still set only when the item ended without a gone verdict; the next recheck
// then waits a full interval, so the mark cannot pass to a later item and the stop does not admit
// every later request.
func (u *Server) endRecheckAdmission() {
	u.blockDataGoneMu.Lock()
	defer u.blockDataGoneMu.Unlock()

	if u.blockDataGone != nil && u.blockDataGone.recheckAdmitted {
		ended := *u.blockDataGone
		ended.recheckAdmitted = false
		ended.recheckAt = time.Now().Add(blockDataGoneRecheckInterval)
		u.blockDataGone = &ended
	}
}

// peerSkippedForGoneData reports whether peerID's own copy of the gone block named its gone subtree
// and the recheck is not yet due, so catch-up does not ask it again as a source.
func (u *Server) peerSkippedForGoneData(peerID string) bool {
	u.blockDataGoneMu.Lock()
	gone := u.blockDataGone
	u.blockDataGoneMu.Unlock()

	return gone != nil && time.Now().Before(gone.recheckAt) && slices.Contains(gone.sourcePeers, peerID)
}

// primarySkippedForGoneData reports whether a catchup primary is skipped as a fallback source on
// the terms the walks use for their own sources: a verdict in walk named the peer's own block as
// naming the gone subtree, or a stop walk recorded skips the peer.
func (u *Server) primarySkippedForGoneData(walk catchupWalk, peerID string) bool {
	return slices.Contains(walk.goneSources, peerID) || (walk.goneStop && u.peerSkippedForGoneData(peerID))
}

// unionPeerIDs returns the peer IDs in either list, each once.
func unionPeerIDs(previous, current []string) []string {
	union := slices.Clone(previous)
	for _, id := range current {
		if !slices.Contains(union, id) {
			union = append(union, id)
		}
	}

	return union
}

// clearBlockDataGone ends the stop.
func (u *Server) clearBlockDataGone() {
	u.blockDataGoneMu.Lock()
	u.blockDataGone = nil
	u.blockDataGoneMu.Unlock()

	prometheusCatchupBlockDataGone.Set(0)
}

// clearBlockDataGoneIfTipMoved keeps the stop when a nil catchup result made no progress, such as
// a valid lower-work fork that returned before fetching the missing block's data.
func (u *Server) clearBlockDataGoneIfTipMoved(ctx context.Context) {
	u.blockDataGoneMu.Lock()
	gone := u.blockDataGone
	u.blockDataGoneMu.Unlock()
	if gone == nil || u.blockchainClient == nil {
		return
	}

	tip, err := u.readTipHash(ctx)
	if err != nil {
		u.logger.Warnf("[catchup] Could not read the tip after catchup for block %s; keeping the gone-data stop: %v", gone.blockHash.String(), err)
		return
	}
	if *tip == gone.parentHash {
		return
	}

	u.blockDataGoneMu.Lock()
	if u.blockDataGone == gone {
		u.blockDataGone = nil
		prometheusCatchupBlockDataGone.Set(0)
	}
	u.blockDataGoneMu.Unlock()
}

// goneCutoff is the index, in one catchup run, of the earliest block whose data is gone from every
// peer, or -1. orderedDelivery sets it, and batchFetchAndDistribute stops handing out blocks past
// it. A block the distributor was already waiting to hand out still goes.
type goneCutoff struct {
	index atomic.Int64
}

func newGoneCutoff() *goneCutoff {
	cutoff := &goneCutoff{}
	cutoff.index.Store(-1)

	return cutoff
}

func (c *goneCutoff) set(index int) {
	if c != nil {
		c.index.Store(int64(index))
	}
}

// passed reports whether index is past the gone block. A nil cutoff is never passed.
func (c *goneCutoff) passed(index int) bool {
	if c == nil {
		return false
	}

	gone := c.index.Load()

	return gone >= 0 && int64(index) > gone
}
