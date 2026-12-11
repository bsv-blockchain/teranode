package blockvalidation

import (
	"context"
	"slices"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
)

// PeerForCatchup represents a peer suitable for catchup operations with its metadata
type PeerForCatchup struct {
	ID                     string
	Storage                string
	DataHubURL             string
	Height                 uint32
	BlockHash              *chainhash.Hash
	CatchupReputationScore float64
	CatchupAttempts        int64
	CatchupSuccesses       int64
	CatchupFailures        int64
}

// selectBestPeersForCatchup queries the P2P service for peers suitable for catchup,
// sorted by reputation score (highest first).
//
// Parameters:
//   - ctx: Context for the gRPC call
//   - targetHeight: The height we're trying to catch up to (for filtering peers)
//
// Returns:
//   - []PeerForCatchup: List of peers sorted by reputation (best first)
//   - error: If the query fails
func (u *Server) selectBestPeersForCatchup(ctx context.Context, targetHeight uint32) ([]PeerForCatchup, error) {
	// If P2P client is not available, return empty list
	if u.p2pClient == nil {
		u.logger.Debugf("[peer_selection] P2P client not available, using fallback peer selection")
		return nil, nil
	}

	// Query P2P service for peers suitable for catchup
	peerInfos, err := u.p2pClient.GetPeersForCatchup(ctx)
	if err != nil {
		u.logger.Warnf("[peer_selection] Failed to get peers from P2P service: %v", err)
		return nil, err
	}

	if len(peerInfos) == 0 {
		u.logger.Debugf("[peer_selection] No peers available from P2P service")
		return nil, nil
	}

	// Convert PeerInfo to our internal type
	peers := make([]PeerForCatchup, 0, len(peerInfos))
	for _, p := range peerInfos {
		// Filter out peers that don't have the target height yet
		// (we only want peers that are at or above our target)
		if p.Height < targetHeight {
			u.logger.Debugf("[peer_selection] Skipping peer %s (height %d < target %d)", p.ID.String(), p.Height, targetHeight)
			continue
		}

		// Filter out peers without DataHub URLs (listen-only nodes)
		if p.DataHubURL == "" {
			u.logger.Debugf("[peer_selection] Skipping peer %s (no DataHub URL - listen-only node)", p.ID.String())
			continue
		}

		peers = append(peers, PeerForCatchup{
			ID:                     p.ID.String(),
			Storage:                p.Storage,
			DataHubURL:             p.DataHubURL,
			Height:                 p.Height,
			BlockHash:              p.BlockHash,
			CatchupReputationScore: p.ReputationScore,
			CatchupAttempts:        p.CatchupAttempts,
			CatchupSuccesses:       p.CatchupSuccesses,
			CatchupFailures:        p.CatchupFailures,
		})
	}

	u.logger.Infof("[peer_selection] Selected %d peers for catchup (from %d total)", len(peers), len(peerInfos))
	for i, p := range peers {
		// Success rate over resolved outcomes only: attempts include catchups
		// still in flight or abandoned without a verdict, so successes/attempts
		// would understate a usable peer.
		successRate := float64(0)

		if resolved := p.CatchupSuccesses + p.CatchupFailures; resolved > 0 {
			successRate = float64(p.CatchupSuccesses) / float64(resolved) * 100
		}

		u.logger.Debugf("[peer_selection] Peer %d: %s (score: %.2f, success: %d ok / %d failed of %d attempts = %.1f%%, height: %d)", i+1, p.ID, p.CatchupReputationScore, p.CatchupSuccesses, p.CatchupFailures, p.CatchupAttempts, successRate, p.Height)
	}

	return peers, nil
}

// catchupWalk is what a walk over alternative catch-up sources found.
type catchupWalk struct {
	// succeeded is true when a source's catchup succeeded.
	succeeded bool
	// localPanic is true when a source's catchup returned a local-panic error (isLocalPanic,
	// BV-STARTUP-007). That is a bug in this node, the same for every peer, so the walk tried no
	// further source and charged none. The caller ends the cycle as the primary path does.
	localPanic bool
	// goneStop is true when a source found a block's data gone and a stop was recorded.
	goneStop bool
	// failed is true when a source failed some other way and was charged.
	failed bool
	// answered404 holds the peers named by the gone verdicts the walk was given or met, so they
	// are skipped even when no stop was recorded.
	answered404 []string
}

// tryAlternativePeersForCatchup attempts catchup with alternative peers from the P2P service.
// It skips the excludePeerID, any peers marked as malicious, and peers that answered 404 for a
// block whose data is gone, including the peers in skip. A gone verdict records the stop and moves
// on to the next peer.
func (u *Server) tryAlternativePeersForCatchup(ctx context.Context, block *model.Block, excludePeerID string, skip []string) catchupWalk {
	walk := catchupWalk{answered404: slices.Clone(skip)}

	blockHash := block.Hash()
	bestPeers, peerErr := u.selectBestPeersForCatchup(ctx, block.Height)
	if peerErr != nil {
		u.logger.Warnf("[catchup] Failed to get best peers from P2P service: %v", peerErr)
	}

	if len(bestPeers) == 0 {
		return walk
	}

	// catchupFunc is u.catchup in production. A Server literal in a test may leave it nil.
	runCatchup := u.catchupFunc
	if runCatchup == nil {
		runCatchup = u.catchup
	}

	u.logger.Infof("[catchup] Trying %d alternative peers for block %s", len(bestPeers), blockHash.String())

	for _, bestPeer := range bestPeers {
		if bestPeer.ID == excludePeerID {
			continue
		}

		if u.isPeerMalicious(ctx, bestPeer.ID) {
			u.logger.Debugf("[catchup] Skipping peer %s - marked as malicious", bestPeer.ID)
			continue
		}

		if u.peerAnsweredDataGone(bestPeer.ID) || slices.Contains(walk.answered404, bestPeer.ID) {
			continue
		}

		u.logger.Debugf("[catchup] Trying peer %s (score: %.2f) for block %s", bestPeer.ID, bestPeer.CatchupReputationScore, blockHash.String())

		altErr := runCatchup(ctx, block, bestPeer.ID, bestPeer.DataHubURL)
		if altErr == nil {
			u.logger.Debugf("[catchup] Successfully processed block %s from peer %s", blockHash.String(), bestPeer.ID)
			u.processBlockNotify.Delete(*blockHash)
			u.catchupAlternatives.Delete(*blockHash)
			u.clearBlockDataGoneIfTipMoved(ctx)

			walk.succeeded = true

			return walk
		}

		if isLocalPanic(altErr) {
			u.logger.Warnf("[catchup] Peer %s: a goroutine panicked in this node validating block %s; trying no further peers: %v", bestPeer.ID, blockHash.String(), altErr)

			walk.localPanic = true

			return walk
		}

		// Every peer this run asked answered 404 for a block's data. Record the stop, add no
		// charge (the fetch charged a lone peer's 404), and try the next peer: this walk picks
		// peers at or above the target's height, a wider set than the subtree lookup asked.
		if gone := blockDataGoneFrom(altErr); gone != nil {
			walk.goneStop = u.stopCatchupForGoneData(ctx, gone) || walk.goneStop
			walk.answered404 = append(walk.answered404, gone.askedPeers...)

			continue
		}

		u.logger.Warnf("[catchup] Peer %s failed for block %s: %v", bestPeer.ID, blockHash.String(), altErr)
		u.reportCatchupFailureForError(ctx, bestPeer.ID, altErr)

		walk.failed = true
	}

	return walk
}

// tryCachedCatchupAlternatives runs catchup for blockHash with each cached alternative source in
// turn, skipping excludePeerID, peers marked malicious, and peers that answered 404 for a block
// whose data is gone, including the peers in skip. A gone verdict records the stop and moves on to the next source. A local
// panic, a catchup already in progress or an FSM refusal ends the walk; the last two charge no
// peer, as on the primary path.
func (u *Server) tryCachedCatchupAlternatives(ctx context.Context, blockHash *chainhash.Hash, excludePeerID string, skip []string) catchupWalk {
	walk := catchupWalk{answered404: slices.Clone(skip)}

	alternatives := u.catchupAlternatives.Get(*blockHash)
	if alternatives == nil || alternatives.Value() == nil {
		u.logger.Infof("[catchup] No cached alternative sources available for block %s", blockHash.String())
		return walk
	}

	altList := alternatives.Value()
	u.logger.Infof("[catchup] Trying %d cached alternative sources for block %s", len(altList), blockHash.String())

	for _, alt := range altList {
		// Skip the same peer that just failed
		if alt.peerID == excludePeerID {
			continue
		}

		// Check if peer is truly malicious (serving invalid blocks)
		// Don't filter by isPeerBad - low reputation peers might still work for catchup
		if u.isPeerMalicious(ctx, alt.peerID) {
			u.logger.Warnf("[catchup] Skipping alternative peer %s - marked as malicious", alt.peerID)
			continue
		}

		if u.peerAnsweredDataGone(alt.peerID) || slices.Contains(walk.answered404, alt.peerID) {
			continue
		}

		u.logger.Infof("[catchup] Trying cached alternative peer %s for block %s", alt.peerID, blockHash.String())

		altErr := u.catchupFunc(ctx, alt.block, alt.peerID, alt.baseURL)
		if altErr == nil {
			u.logger.Infof("[catchup] Successfully processed block %s from alternative peer %s", blockHash.String(), alt.peerID)
			// Clear processing marker, alternatives, and the attempt counter.
			u.processBlockNotify.Delete(*blockHash)
			u.catchupAlternatives.Delete(*blockHash)
			u.clearCatchupAttempts(blockHash)
			u.clearBlockDataGoneIfTipMoved(ctx)

			walk.succeeded = true

			return walk
		}

		if gone := blockDataGoneFrom(altErr); gone != nil {
			// Every peer this run asked answered 404. Record the stop, which adds those peers to
			// the skipped list, add no charge, and try the next alternative.
			walk.goneStop = u.stopCatchupForGoneData(ctx, gone) || walk.goneStop
			walk.answered404 = append(walk.answered404, gone.askedPeers...)

			continue
		}

		if isLocalPanic(altErr) {
			// A goroutine panicked in this node, a bug that is the same for every peer. Try no
			// further alternative and charge none.
			u.logger.Warnf("[catchup] Alternative peer %s: a goroutine panicked in this node validating block %s; trying no further alternatives: %v", alt.peerID, blockHash.String(), altErr)

			walk.localPanic = true

			return walk
		}

		// Another catchup holds the slot, or the FSM refused the transition. Neither is the peer's
		// fault, and the next alternative would meet the same refusal.
		if errors.Is(altErr, errors.ErrCatchupInProgress) || errors.Is(altErr, errors.ErrStateError) {
			u.logger.Infof("[catchup] Alternative peer %s not run for block %s; trying no further alternatives: %v", alt.peerID, blockHash.String(), altErr)

			return walk
		}

		u.logger.Warnf("[catchup] Alternative peer %s also failed for block %s: %v", alt.peerID, blockHash.String(), altErr)
		u.reportCatchupFailureForError(ctx, alt.peerID, altErr)

		walk.failed = true
	}

	return walk
}
