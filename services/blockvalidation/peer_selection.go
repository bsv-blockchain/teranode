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

		u.logger.Debugf("[catchup] Trying peer %s (score: %.2f) for block %s", bestPeer.ID, bestPeer.CatchupReputationScore, blockHash.String())

		altErr := runCatchup(ctx, block, bestPeer.ID, bestPeer.DataHubURL)
		if altErr == nil {
			u.logger.Debugf("[catchup] Successfully processed block %s from peer %s", blockHash.String(), bestPeer.ID)
			u.processBlockNotify.Delete(*blockHash)
			u.catchupAlternatives.Delete(*blockHash)
			u.clearBlockDataGone()

			return true, false
		}

		if isLocalPanic(altErr) {
			u.logger.Warnf("[catchup] Peer %s: a goroutine panicked in this node validating block %s; trying no further peers: %v", bestPeer.ID, blockHash.String(), altErr)
			return false, true
		}

		// Every peer catch-up can ask answered 404 for a block's data. Another peer cannot
		// serve it, so stop here and add no charge. Only a lone peer's 404 was charged, by the fetch. Dropping the cached alternatives keeps the
		// caller from running them.
		if gone := blockDataGoneFrom(altErr); gone != nil {
			u.stopCatchupForGoneData(ctx, gone)
			u.catchupAlternatives.Delete(*blockHash)

			return false, false
		}

		u.logger.Warnf("[catchup] Peer %s failed for block %s: %v", bestPeer.ID, blockHash.String(), altErr)
		u.reportCatchupFailureForError(ctx, bestPeer.ID, altErr)
	}

	return false, false
}
