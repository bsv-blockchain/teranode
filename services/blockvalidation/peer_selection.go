package blockvalidation

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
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

// tryAlternativePeersForCatchup attempts catchup with alternative peers from the P2P service.
// It skips the excludePeerID and any peers marked as malicious.
// succeeded is true if catchup succeeded with any peer.
//
// stoppedOnLocalPanic is true if it stopped because an alternative's catchup returned a
// local-panic error (isLocalPanic, BV-STARTUP-007): the waiter error of a validation that
// panicked on another goroutine, or the error of an errgroup goroutine that panicked. That is a
// bug in this node, the same for every peer, so it tries no further peer and charges none. The
// caller then ends the cycle as the primary path does for that error: it counts the attempt
// unless the cycle made progress, clears the markers, and walks no cached alternatives.
func (u *Server) tryAlternativePeersForCatchup(ctx context.Context, block *model.Block, excludePeerID string) (succeeded, stoppedOnLocalPanic bool) {
	blockHash := block.Hash()
	bestPeers, peerErr := u.selectBestPeersForCatchup(ctx, block.Height)
	if peerErr != nil {
		u.logger.Warnf("[catchup] Failed to get best peers from P2P service: %v", peerErr)
	}

	if len(bestPeers) == 0 {
		return false, false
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

		if u.peerAnsweredDataGone(bestPeer.ID) {
			continue
		}

		u.logger.Debugf("[catchup] Trying peer %s (score: %.2f) for block %s", bestPeer.ID, bestPeer.CatchupReputationScore, blockHash.String())

		altErr := runCatchup(ctx, block, bestPeer.ID, bestPeer.DataHubURL)
		if altErr == nil {
			u.logger.Debugf("[catchup] Successfully processed block %s from peer %s", blockHash.String(), bestPeer.ID)
			u.processBlockNotify.Delete(*blockHash)
			u.catchupAlternatives.Delete(*blockHash)
			u.clearBlockDataGoneIfTipMoved(ctx)

			return true, false
		}

		if isLocalPanic(altErr) {
			u.logger.Warnf("[catchup] Peer %s: a goroutine panicked in this node validating block %s; trying no further peers: %v", bestPeer.ID, blockHash.String(), altErr)
			return false, true
		}

		// Every peer this run asked answered 404 for a block's data. Stop here and add no
		// charge; the fetch charged a lone peer's 404. The fallback after a failed primary in
		// processCatchupChItem then walks the cached alternatives; the refused-primary branches
		// never walk them, on this verdict or any other.
		if gone := blockDataGoneFrom(altErr); gone != nil {
			u.stopCatchupForGoneData(ctx, gone)

			return false, false
		}

		u.logger.Warnf("[catchup] Peer %s failed for block %s: %v", bestPeer.ID, blockHash.String(), altErr)
		u.reportCatchupFailureForError(ctx, bestPeer.ID, altErr)
	}

	return false, false
}

// tryCachedCatchupAlternatives runs catchup for blockHash with each cached alternative source in
// turn, skipping excludePeerID, peers marked malicious, and peers that answered 404 for a block
// whose data is gone. A gone verdict records the stop and moves on to the next source. It returns
// true when a source succeeds; a local panic ends the walk.
func (u *Server) tryCachedCatchupAlternatives(ctx context.Context, blockHash *chainhash.Hash, excludePeerID string) bool {
	alternatives := u.catchupAlternatives.Get(*blockHash)
	if alternatives == nil || alternatives.Value() == nil {
		u.logger.Infof("[catchup] No cached alternative sources available for block %s", blockHash.String())
		return false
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

		if u.peerAnsweredDataGone(alt.peerID) {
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

			return true
		}

		if gone := blockDataGoneFrom(altErr); gone != nil {
			// Every peer this run asked answered 404. Record the stop, which adds those peers to
			// the skipped list, add no charge, and try the next alternative.
			u.stopCatchupForGoneData(ctx, gone)
			continue
		}

		if isLocalPanic(altErr) {
			// A goroutine panicked in this node, a bug that is the same for every peer. Try no
			// further alternative and charge none. The caller then counts the attempt unless the
			// cycle made progress and clears the markers, as the primary path does for this error.
			u.logger.Warnf("[catchup] Alternative peer %s: a goroutine panicked in this node validating block %s; trying no further alternatives: %v", alt.peerID, blockHash.String(), altErr)
			return false
		}

		u.logger.Warnf("[catchup] Alternative peer %s also failed for block %s: %v", alt.peerID, blockHash.String(), altErr)
		u.reportCatchupFailureForError(ctx, alt.peerID, altErr)
	}

	return false
}
