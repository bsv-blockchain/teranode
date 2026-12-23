package p2p

import (
	"context"
	"fmt"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/p2p/p2p_api"
	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	errPeerRegistryNotInitialized = "peer registry not initialized"
	errInvalidPeerIDFormat        = "invalid peer ID: %v"
	errPeerIDRequired             = "peer ID is required"
	errInvalidPeerID              = "invalid peer ID"
	errBlockHashRequired          = "block hash is required"
)

const (
	// maxReportedChainWorkBytes bounds inbound advisory chainwork on the
	// ReportValidatedChainProgress RPC. It aliases the registry's single source of
	// truth so the two stay in lockstep.
	maxReportedChainWorkBytes = blockchain.MaxValidatedChainWorkBytes

	catchupFailureKindGeneric         = "generic"
	catchupFailureKindBlockIncomplete = "block_incomplete"

	defaultFullStoragePenaltyDuration = time.Hour
)

// RecordCatchupAttempt records that a catchup attempt was made to a peer.
// Backed by the centralized peer registry's catchup-attempt counter, which
// also updates the sync backoff tracking fields.
func (s *Server) RecordCatchupAttempt(ctx context.Context, req *p2p_api.RecordCatchupAttemptRequest) (*p2p_api.RecordCatchupAttemptResponse, error) {
	if s.peerRegistry == nil {
		return &p2p_api.RecordCatchupAttemptResponse{Ok: false}, errors.WrapGRPC(errors.NewServiceError(errPeerRegistryNotInitialized))
	}

	if _, err := peer.Decode(req.PeerId); err != nil {
		return &p2p_api.RecordCatchupAttemptResponse{Ok: false}, errors.WrapGRPC(errors.NewProcessingError(errInvalidPeerIDFormat, err))
	}

	if err := s.peerRegistry.RecordCatchupAttempt(ctx, req.PeerId); err != nil {
		return &p2p_api.RecordCatchupAttemptResponse{Ok: false}, errors.WrapGRPC(errors.NewServiceError("record catchup attempt", err))
	}

	prometheusP2PCatchupAttempts.Inc()

	return &p2p_api.RecordCatchupAttemptResponse{Ok: true}, nil
}

// RecordCatchupSuccess records a successful catchup from a peer.
func (s *Server) RecordCatchupSuccess(ctx context.Context, req *p2p_api.RecordCatchupSuccessRequest) (*p2p_api.RecordCatchupSuccessResponse, error) {
	if s.peerRegistry == nil {
		return &p2p_api.RecordCatchupSuccessResponse{Ok: false}, errors.WrapGRPC(errors.NewServiceError(errPeerRegistryNotInitialized))
	}

	decodedPeer, err := peer.Decode(req.PeerId)
	if err != nil {
		return &p2p_api.RecordCatchupSuccessResponse{Ok: false}, errors.WrapGRPC(errors.NewProcessingError(errInvalidPeerIDFormat, err))
	}

	// The registry call keeps the raw req.PeerId, matching the sibling handlers
	// in this file; the coordinator call below needs the canonical form because
	// currentSyncPeer is stored canonically.
	//
	// DurationMs is the wall-clock time of the whole catchup: checkpoint and DAA
	// checks, fork handling, and fetching AND validating every block. Most of that
	// is this node's own work and scales with the catchup size, not with how fast
	// the peer answered. It is not a response time, so it is not blended into
	// AvgResponseTimeMs: one catchup of 30s or more applied the 0.6 speed factor
	// and cut a healthy peer's score from 90 to 54 (issue 2092). The peer's actual
	// latency is credited per header request by ReportValidBlockHeaders. The
	// duration still settles the sync slot below.
	if err := s.peerRegistry.RecordCatchupSuccess(ctx, req.PeerId, 0); err != nil {
		return &p2p_api.RecordCatchupSuccessResponse{Ok: false}, errors.WrapGRPC(errors.NewServiceError("record catchup success", err))
	}

	// Let the sync coordinator settle the completed sync (mirrors the catchup
	// FSM completion edge; this is the authoritative signal for catchups whose
	// FSM excursion the monitor tick never observes). Only for reports flagged
	// as whole completed catchups: older blockvalidation versions used this RPC
	// to credit individual header batches, which must not settle the sync. Run
	// asynchronously: settling may select and health-check a new peer, which
	// must not block this RPC.
	if req.CatchupCompleted && s.syncCoordinator != nil {
		go s.syncCoordinator.HandleCatchupSuccess(decodedPeer.String(), time.Duration(req.DurationMs)*time.Millisecond)
	}

	prometheusP2PCatchupSuccesses.Inc()

	return &p2p_api.RecordCatchupSuccessResponse{Ok: true}, nil
}

// RecordCatchupFailure records a failed catchup attempt from a peer.
func (s *Server) RecordCatchupFailure(ctx context.Context, req *p2p_api.RecordCatchupFailureRequest) (*p2p_api.RecordCatchupFailureResponse, error) {
	if s.peerRegistry == nil {
		return &p2p_api.RecordCatchupFailureResponse{Ok: false}, errors.WrapGRPC(errors.NewServiceError(errPeerRegistryNotInitialized))
	}

	if _, err := peer.Decode(req.PeerId); err != nil {
		return &p2p_api.RecordCatchupFailureResponse{Ok: false}, errors.WrapGRPC(errors.NewProcessingError(errInvalidPeerIDFormat, err))
	}

	if err := s.peerRegistry.RecordCatchupFailure(ctx, req.PeerId); err != nil {
		return &p2p_api.RecordCatchupFailureResponse{Ok: false}, errors.WrapGRPC(errors.NewServiceError("record catchup failure", err))
	}

	kind := normalizeCatchupFailureKind(req.FailureKind)
	prometheusP2PCatchupFailures.WithLabelValues(kind).Inc()

	if kind == catchupFailureKindBlockIncomplete {
		if err := s.recordBlockIncompleteCatchupFailure(ctx, req.PeerId, req.BlockHash); err != nil {
			return &p2p_api.RecordCatchupFailureResponse{Ok: false}, errors.WrapGRPC(err)
		}
	}

	return &p2p_api.RecordCatchupFailureResponse{Ok: true}, nil
}

func normalizeCatchupFailureKind(kind string) string {
	switch kind {
	case "", catchupFailureKindGeneric:
		return catchupFailureKindGeneric
	case catchupFailureKindBlockIncomplete:
		return catchupFailureKindBlockIncomplete
	default:
		return catchupFailureKindGeneric
	}
}

func (s *Server) recordBlockIncompleteCatchupFailure(ctx context.Context, peerID, blockHash string) error {
	info, found, err := s.peerRegistry.GetPeer(ctx, peerID)
	if err != nil {
		return errors.NewServiceError("get peer for block-incomplete catchup failure", err)
	}

	if err := s.peerRegistry.RecordCatchupError(ctx, peerID, blockIncompleteCatchupError(blockHash)); err != nil {
		return errors.NewServiceError("record block-incomplete catchup error", err)
	}

	if !found {
		return nil
	}

	// A block-incomplete failure means the peer served header work it could not
	// back with a full block body. Validated header work is credited before the
	// block body is delivered, so without a penalty a header-only non-deliverer
	// keeps top-of-pool ranking. Open a penalty window so the credited validated
	// work stops conferring top-tier sync eligibility (see peerAheadByValidatedWork)
	// until fresh delivery re-establishes confidence — for any storage class, not
	// just peers that claimed full storage. A full-storage claim additionally
	// counts as a contradiction and is demoted to non-full for the duration.
	penalty := &blockchain.PeerInfo{
		ID:                      peerID,
		FullStoragePenaltyUntil: time.Now().Add(s.fullStoragePenaltyDuration()),
	}
	if info.Storage == "full" {
		// Delta, not absolute: the registry adds this under its lock, so the
		// increment can't be lost to a concurrent read-modify-write.
		penalty.FullStorageContradictions = 1
	}
	if err := s.peerRegistry.RegisterPeer(ctx, penalty); err != nil {
		return errors.NewServiceError("record block-incomplete penalty", err)
	}

	if info.Storage == "full" {
		if err := s.peerRegistry.UpdateStorage(ctx, peerID, ""); err != nil {
			return errors.NewServiceError("clear contradicted full-storage claim", err)
		}
	}

	return nil
}

func (s *Server) fullStoragePenaltyDuration() time.Duration {
	if s != nil && s.settings != nil && s.settings.P2P.FullStoragePenaltyDuration > 0 {
		return s.settings.P2P.FullStoragePenaltyDuration
	}
	return defaultFullStoragePenaltyDuration
}

func blockIncompleteCatchupError(blockHash string) string {
	if blockHash == "" {
		return "block incomplete during catchup"
	}
	return fmt.Sprintf("block incomplete during catchup: %s", blockHash)
}

// RecordCatchupMalicious records malicious behavior detected during catchup.
func (s *Server) RecordCatchupMalicious(ctx context.Context, req *p2p_api.RecordCatchupMaliciousRequest) (*p2p_api.RecordCatchupMaliciousResponse, error) {
	if s.peerRegistry == nil {
		return &p2p_api.RecordCatchupMaliciousResponse{Ok: false}, errors.WrapGRPC(errors.NewServiceError(errPeerRegistryNotInitialized))
	}

	if _, err := peer.Decode(req.PeerId); err != nil {
		return &p2p_api.RecordCatchupMaliciousResponse{Ok: false}, errors.WrapGRPC(errors.NewProcessingError(errInvalidPeerIDFormat, err))
	}

	if err := s.peerRegistry.UpdatePeerMetrics(ctx, req.PeerId, 0, 0, 0, false, false, true, 0); err != nil {
		return &p2p_api.RecordCatchupMaliciousResponse{Ok: false}, errors.WrapGRPC(errors.NewServiceError("update peer metrics", err))
	}

	// The malicious counter alone never escalates to a ban, and
	// ReconsiderBadPeers eventually resets it, so a repeat offender would be
	// re-admitted indefinitely. Raise the ban score as well so repeated
	// malicious reports cross the ban threshold. Best-effort via the shared
	// fire-and-forget helper: the malicious record above already landed and is
	// what the catchup gates consume, so a score failure must not fail the RPC.
	// If the charge itself failed (e.g. the registry gRPC call errored), release
	// the throttle stamp so the next report retries rather than silently
	// dropping the escalation for a full window.
	if s.shouldChargeCatchupMalicious(req.PeerId) {
		if err := s.applyBanScore(req.PeerId, ReasonCatchupMalicious); err != nil {
			s.clearCatchupMaliciousCharge(req.PeerId)
		}
	}

	return &p2p_api.RecordCatchupMaliciousResponse{Ok: true}, nil
}

// catchupMaliciousChargeWindow is the minimum spacing between ban-score
// charges for the same peer from RecordCatchupMalicious. One misbehaving
// block is reported through several blockvalidation catchup paths in the same
// cycle (the direct report, the deferred catchup-lock release, and the
// unvalidatable-peer error handler); the window collapses those into a single
// charge so one offense scores once and only genuinely repeated offenses ban.
//
// Coupling to watch: escalation only works because one catchup_malicious charge
// (blockchain.DefaultBanConfig ReasonPoints, 50) exceeds the ban-score decay
// across one window (window * DecayAmount = 10min * 1/min = 10). If this window
// is ever widened past points/DecayAmount, or the points lowered below it, the
// score can never accumulate and no repeat offender is banned. The blockchain
// side pins that invariant with TestCatchupMaliciousPointsOutrunWindowDecay.
const catchupMaliciousChargeWindow = 10 * time.Minute

// shouldChargeCatchupMalicious reports whether a malicious report for peerID
// should add ban score now, recording the charge time when it does. The
// malicious counter itself is bumped on every report regardless.
func (s *Server) shouldChargeCatchupMalicious(peerID string) bool {
	s.catchupMaliciousChargeMu.Lock()
	defer s.catchupMaliciousChargeMu.Unlock()

	now := time.Now()
	if last, ok := s.catchupMaliciousLastCharge[peerID]; ok && now.Sub(last) < catchupMaliciousChargeWindow {
		return false
	}

	if s.catchupMaliciousLastCharge == nil {
		s.catchupMaliciousLastCharge = make(map[string]time.Time)
	}
	// Drop expired entries so the map stays bounded by the number of peers
	// reported within the current window, not by node lifetime.
	for id, t := range s.catchupMaliciousLastCharge {
		if now.Sub(t) >= catchupMaliciousChargeWindow {
			delete(s.catchupMaliciousLastCharge, id)
		}
	}
	s.catchupMaliciousLastCharge[peerID] = now

	return true
}

// clearCatchupMaliciousCharge removes a peer's throttle stamp so the next
// malicious report is eligible to charge again. Called when a charge failed to
// land, so a transient registry error does not suppress escalation for a full
// window.
func (s *Server) clearCatchupMaliciousCharge(peerID string) {
	s.catchupMaliciousChargeMu.Lock()
	defer s.catchupMaliciousChargeMu.Unlock()
	delete(s.catchupMaliciousLastCharge, peerID)
}

// UpdateCatchupError records the most recent catchup error reported against a peer.
func (s *Server) UpdateCatchupError(ctx context.Context, req *p2p_api.UpdateCatchupErrorRequest) (*p2p_api.UpdateCatchupErrorResponse, error) {
	if s.peerRegistry == nil {
		return &p2p_api.UpdateCatchupErrorResponse{Ok: false}, errors.WrapGRPC(errors.NewServiceError(errPeerRegistryNotInitialized))
	}

	if _, err := peer.Decode(req.PeerId); err != nil {
		return &p2p_api.UpdateCatchupErrorResponse{Ok: false}, errors.WrapGRPC(errors.NewProcessingError(errInvalidPeerIDFormat, err))
	}

	if err := s.peerRegistry.RecordCatchupError(ctx, req.PeerId, req.ErrorMsg); err != nil {
		return &p2p_api.UpdateCatchupErrorResponse{Ok: false}, errors.WrapGRPC(errors.NewServiceError("record catchup error", err))
	}

	return &p2p_api.UpdateCatchupErrorResponse{Ok: true}, nil
}

// GetPeersForCatchup returns peers suitable for catchup operations: HTTP transport,
// non-banned, with a DataHub URL, sorted by storage preference and reputation.
func (s *Server) GetPeersForCatchup(ctx context.Context, _ *p2p_api.GetPeersForCatchupRequest) (*p2p_api.GetPeersForCatchupResponse, error) {
	if s.peerRegistry == nil {
		return &p2p_api.GetPeersForCatchupResponse{Peers: []*p2p_api.PeerInfoForCatchup{}}, errors.WrapGRPC(errors.NewServiceError(errPeerRegistryNotInitialized))
	}

	peers, err := s.peerRegistry.ListPeers(ctx, transportHTTPFilter(), 0, 0, true, true)
	if err != nil {
		return &p2p_api.GetPeersForCatchupResponse{Peers: []*p2p_api.PeerInfoForCatchup{}}, errors.WrapGRPC(errors.NewServiceError("list peers", err))
	}

	protoPeers := make([]*p2p_api.PeerInfoForCatchup, 0, len(peers))
	for _, p := range peers {
		if p.DataHubURL == "" {
			continue
		}

		// Enforce the operator blacklist at the point of use: a URL stored in
		// the registry before its host was blacklisted must not be handed to
		// catchup (gossip-time checks cannot evict already-stored URLs).
		if s.isBlacklistedBaseURL(p.DataHubURL) {
			s.logger.Debugf("[GetPeersForCatchup] skipping peer %s with blacklisted DataHubURL %s", p.ID, p.DataHubURL)
			continue
		}

		blockHashStr := ""
		if p.BlockHash != nil {
			blockHashStr = p.BlockHash.String()
		}

		protoPeers = append(protoPeers, &p2p_api.PeerInfoForCatchup{
			Id:                     p.ID,
			Height:                 p.Height,
			BlockHash:              blockHashStr,
			DataHubUrl:             p.DataHubURL,
			CatchupReputationScore: p.ReputationScore,
			CatchupAttempts:        p.CatchupAttempts,
			CatchupSuccesses:       p.CatchupSuccesses,
			CatchupFailures:        p.CatchupFailures,
		})
	}

	return &p2p_api.GetPeersForCatchupResponse{Peers: protoPeers}, nil
}

// ReportValidSubtree records successful subtree reception against a peer.
func (s *Server) ReportValidSubtree(ctx context.Context, req *p2p_api.ReportValidSubtreeRequest) (*p2p_api.ReportValidSubtreeResponse, error) {
	if s.peerRegistry == nil {
		return &p2p_api.ReportValidSubtreeResponse{
			Success: false,
			Message: errPeerRegistryNotInitialized,
		}, errors.WrapGRPC(errors.NewServiceError(errPeerRegistryNotInitialized))
	}

	if req.PeerId == "" {
		return &p2p_api.ReportValidSubtreeResponse{
			Success: false,
			Message: errPeerIDRequired,
		}, errors.WrapGRPC(errors.NewInvalidArgumentError(errPeerIDRequired))
	}

	if req.SubtreeHash == "" {
		return &p2p_api.ReportValidSubtreeResponse{
			Success: false,
			Message: "subtree hash is required",
		}, errors.WrapGRPC(errors.NewInvalidArgumentError("subtree hash is required"))
	}

	if _, err := peer.Decode(req.PeerId); err != nil {
		return &p2p_api.ReportValidSubtreeResponse{
			Success: false,
			Message: errInvalidPeerID,
		}, errors.WrapGRPC(errors.NewProcessingError(errInvalidPeerIDFormat, err))
	}

	if err := s.peerRegistry.RecordSubtreeReceived(ctx, req.PeerId, 0); err != nil {
		return &p2p_api.ReportValidSubtreeResponse{
			Success: false,
			Message: "failed to record subtree",
		}, errors.WrapGRPC(errors.NewServiceError("record subtree received", err))
	}
	s.logger.Debugf("[ReportValidSubtree] Recorded successful subtree %s from peer %s", req.SubtreeHash, req.PeerId)

	return &p2p_api.ReportValidSubtreeResponse{
		Success: true,
		Message: "subtree validation recorded",
	}, nil
}

// ReportValidBlock records successful block reception against a peer.
func (s *Server) ReportValidBlock(ctx context.Context, req *p2p_api.ReportValidBlockRequest) (*p2p_api.ReportValidBlockResponse, error) {
	if s.peerRegistry == nil {
		return &p2p_api.ReportValidBlockResponse{
			Success: false,
			Message: errPeerRegistryNotInitialized,
		}, errors.WrapGRPC(errors.NewServiceError(errPeerRegistryNotInitialized))
	}

	if req.PeerId == "" {
		return &p2p_api.ReportValidBlockResponse{
			Success: false,
			Message: errPeerIDRequired,
		}, errors.WrapGRPC(errors.NewInvalidArgumentError(errPeerIDRequired))
	}

	if req.BlockHash == "" {
		return &p2p_api.ReportValidBlockResponse{
			Success: false,
			Message: errBlockHashRequired,
		}, errors.WrapGRPC(errors.NewInvalidArgumentError(errBlockHashRequired))
	}

	if _, err := peer.Decode(req.PeerId); err != nil {
		return &p2p_api.ReportValidBlockResponse{
			Success: false,
			Message: errInvalidPeerID,
		}, errors.WrapGRPC(errors.NewProcessingError(errInvalidPeerIDFormat, err))
	}

	if err := s.peerRegistry.RecordBlockReceived(ctx, req.PeerId, 0); err != nil {
		return &p2p_api.ReportValidBlockResponse{
			Success: false,
			Message: "failed to record block",
		}, errors.WrapGRPC(errors.NewServiceError("record block received", err))
	}
	s.logger.Debugf("[ReportValidBlock] Recorded successful block %s from peer %s", req.BlockHash, req.PeerId)

	return &p2p_api.ReportValidBlockResponse{
		Success: true,
		Message: "block validation recorded",
	}, nil
}

// ReportValidatedChainProgress forwards locally validated header-chain progress
// to the blockchain peer registry. Downstream registry failures are non-fatal
// so mixed-version services keep validating and syncing.
func (s *Server) ReportValidatedChainProgress(ctx context.Context, req *p2p_api.ReportValidatedChainProgressRequest) (*p2p_api.ReportValidatedChainProgressResponse, error) {
	if req.PeerId == "" {
		return &p2p_api.ReportValidatedChainProgressResponse{
			Success: false,
			Message: errPeerIDRequired,
		}, errors.WrapGRPC(errors.NewInvalidArgumentError(errPeerIDRequired))
	}

	if _, err := peer.Decode(req.PeerId); err != nil {
		return &p2p_api.ReportValidatedChainProgressResponse{
			Success: false,
			Message: errInvalidPeerID,
		}, errors.WrapGRPC(errors.NewInvalidArgumentError(errInvalidPeerIDFormat, err))
	}

	if req.Height == 0 {
		return &p2p_api.ReportValidatedChainProgressResponse{
			Success: false,
			Message: "height is required",
		}, errors.WrapGRPC(errors.NewInvalidArgumentError("height is required"))
	}

	if req.BlockHash == "" {
		return &p2p_api.ReportValidatedChainProgressResponse{
			Success: false,
			Message: errBlockHashRequired,
		}, errors.WrapGRPC(errors.NewInvalidArgumentError(errBlockHashRequired))
	}

	blockHash, err := chainhash.NewHashFromStr(req.BlockHash)
	if err != nil {
		return &p2p_api.ReportValidatedChainProgressResponse{
			Success: false,
			Message: "invalid block hash",
		}, errors.WrapGRPC(errors.NewInvalidArgumentError("invalid block hash: %v", err))
	}

	if len(req.ChainWork) == 0 {
		return &p2p_api.ReportValidatedChainProgressResponse{
			Success: false,
			Message: "chainwork is required",
		}, errors.WrapGRPC(errors.NewInvalidArgumentError("chainwork is required"))
	}

	if len(req.ChainWork) > maxReportedChainWorkBytes {
		return &p2p_api.ReportValidatedChainProgressResponse{
			Success: false,
			Message: "chainwork is too large",
		}, errors.WrapGRPC(errors.NewInvalidArgumentError("chainwork is too large: %d bytes", len(req.ChainWork)))
	}

	if s.peerRegistry == nil {
		s.logger.Warnf("[ReportValidatedChainProgress] Peer registry unavailable while recording peer %s at height %d", req.PeerId, req.Height)
		return &p2p_api.ReportValidatedChainProgressResponse{
			Success: true,
			Message: "validated chain progress accepted",
		}, nil
	}

	if err := s.peerRegistry.RecordValidatedPeerProgress(ctx, req.PeerId, req.Height, blockHash, req.ChainWork); err != nil {
		s.logger.Warnf("[ReportValidatedChainProgress] Failed to record validated progress for peer %s at height %d: %v", req.PeerId, req.Height, err)
		return &p2p_api.ReportValidatedChainProgressResponse{
			Success: true,
			Message: "validated chain progress accepted",
		}, nil
	}

	s.logger.Debugf("[ReportValidatedChainProgress] Recorded validated progress for peer %s at height %d", req.PeerId, req.Height)
	return &p2p_api.ReportValidatedChainProgressResponse{
		Success: true,
		Message: "validated chain progress recorded",
	}, nil
}

// ReportValidBlockHeaders records that a peer successfully served a batch of
// block headers during catchup. This credits the peer with a generic
// interaction success (reputation and response time) WITHOUT incrementing the
// catchup-operation counters: a headers batch is one stage of a catchup, not a
// completed catchup. Keeping this credit matters — during a catchup that keeps
// failing at the block-fetch stage (e.g. the serving peer rate-limits subtree
// requests), it offsets the recorded failures so the peer's reputation does not
// collapse below the unhealthy threshold and get the only viable peer excluded.
func (s *Server) ReportValidBlockHeaders(ctx context.Context, req *p2p_api.ReportValidBlockHeadersRequest) (*p2p_api.ReportValidBlockHeadersResponse, error) {
	if s.peerRegistry == nil {
		return &p2p_api.ReportValidBlockHeadersResponse{
			Success: false,
			Message: errPeerRegistryNotInitialized,
		}, errors.WrapGRPC(errors.NewServiceError(errPeerRegistryNotInitialized))
	}

	if req.PeerId == "" {
		return &p2p_api.ReportValidBlockHeadersResponse{
			Success: false,
			Message: errPeerIDRequired,
		}, errors.WrapGRPC(errors.NewInvalidArgumentError(errPeerIDRequired))
	}

	if _, err := peer.Decode(req.PeerId); err != nil {
		return &p2p_api.ReportValidBlockHeadersResponse{
			Success: false,
			Message: errInvalidPeerID,
		}, errors.WrapGRPC(errors.NewProcessingError(errInvalidPeerIDFormat, err))
	}

	if err := s.peerRegistry.UpdatePeerMetrics(ctx, req.PeerId, 0, 0, 0, true, false, false, req.DurationMs); err != nil {
		return &p2p_api.ReportValidBlockHeadersResponse{
			Success: false,
			Message: "failed to record headers success",
		}, errors.WrapGRPC(errors.NewServiceError("update peer metrics", err))
	}

	return &p2p_api.ReportValidBlockHeadersResponse{
		Success: true,
		Message: "headers success recorded",
	}, nil
}

// IsPeerMalicious returns whether a peer is currently considered malicious:
// banned in the centralized registry, or carrying a malicious record written
// by RecordCatchupMalicious. The second check is what lets catchup abort on a
// peer flagged mid-operation before its ban score crosses the ban threshold;
// the record is cleared again when the sync coordinator's reputation-recovery
// sweep runs ReconsiderBadPeers (only while the FSM is in a syncing-capable
// state), or by an operator ResetReputation.
func (s *Server) IsPeerMalicious(ctx context.Context, req *p2p_api.IsPeerMaliciousRequest) (*p2p_api.IsPeerMaliciousResponse, error) {
	if req.PeerId == "" {
		return &p2p_api.IsPeerMaliciousResponse{
			IsMalicious: false,
			Reason:      "empty peer ID",
		}, nil
	}

	// Two registry round-trips by design: the ban table deliberately outlives
	// peer removal (a banned peer that disconnects or is removed stays banned),
	// so IsPeerBanned can be true while GetPeer reports found=false. Collapsing
	// both checks into the single GetPeer call would miss exactly those peers.
	if s.peerRegistry != nil {
		banned, err := s.peerRegistry.IsPeerBanned(ctx, req.PeerId)
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewServiceError("is peer banned", err))
		}
		if banned {
			return &p2p_api.IsPeerMaliciousResponse{
				IsMalicious: true,
				Reason:      "peer is banned",
			}, nil
		}

		info, found, err := s.peerRegistry.GetPeer(ctx, req.PeerId)
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewServiceError("get peer", err))
		}
		if found && info.MaliciousCount > 0 {
			return &p2p_api.IsPeerMaliciousResponse{
				IsMalicious: true,
				Reason:      fmt.Sprintf("malicious behavior recorded %d time(s)", info.MaliciousCount),
			}, nil
		}
	}

	return &p2p_api.IsPeerMaliciousResponse{
		IsMalicious: false,
		Reason:      "",
	}, nil
}

// IsPeerUnhealthy returns whether a peer is currently considered unhealthy,
// with a cause callers branch on (the reason string is for logs only).
//
// Banned and malicious are checked first, from the registry entry this call
// already holds, so a malicious peer at its pinned score is reported as
// malicious, not as low reputation. A caller that lets a low-reputation peer
// through as a last resort can then rely on this answer alone, without a
// separately cached IsPeerMalicious verdict that may be stale.
//
// The reputation cut-off is blockchain.MinUsablePeerReputation, shared with
// sync-peer eligibility and peer selection, so a peer picked as the sync peer
// is not then refused as its catchup source.
func (s *Server) IsPeerUnhealthy(ctx context.Context, req *p2p_api.IsPeerUnhealthyRequest) (*p2p_api.IsPeerUnhealthyResponse, error) {
	if req.PeerId == "" {
		return &p2p_api.IsPeerUnhealthyResponse{
			IsUnhealthy:     true,
			Reason:          "empty peer ID",
			ReputationScore: 0,
			Cause:           p2p_api.PeerHealthCause_PEER_HEALTH_CAUSE_NOT_ASSESSABLE,
		}, nil
	}

	if s.peerRegistry == nil {
		return &p2p_api.IsPeerUnhealthyResponse{
			IsUnhealthy:     true,
			Reason:          "unable to determine peer health",
			ReputationScore: 0,
			Cause:           p2p_api.PeerHealthCause_PEER_HEALTH_CAUSE_NOT_ASSESSABLE,
		}, nil
	}

	if _, err := peer.Decode(req.PeerId); err != nil {
		return &p2p_api.IsPeerUnhealthyResponse{
			IsUnhealthy:     true,
			Reason:          errInvalidPeerID,
			ReputationScore: 0,
			Cause:           p2p_api.PeerHealthCause_PEER_HEALTH_CAUSE_NOT_ASSESSABLE,
		}, nil
	}

	peerInfo, found, err := s.peerRegistry.GetPeer(ctx, req.PeerId)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewServiceError("get peer", err))
	}
	if !found {
		return &p2p_api.IsPeerUnhealthyResponse{
			IsUnhealthy:     true,
			Reason:          "unknown peer",
			ReputationScore: 0,
			Unknown:         true,
			Cause:           p2p_api.PeerHealthCause_PEER_HEALTH_CAUSE_UNKNOWN_PEER,
		}, nil
	}

	score := float32(peerInfo.ReputationScore)

	if peerInfo.IsBanned {
		return &p2p_api.IsPeerUnhealthyResponse{
			IsUnhealthy:     true,
			Reason:          "peer is banned",
			ReputationScore: score,
			Cause:           p2p_api.PeerHealthCause_PEER_HEALTH_CAUSE_BANNED,
		}, nil
	}

	if peerInfo.MaliciousCount > 0 {
		return &p2p_api.IsPeerUnhealthyResponse{
			IsUnhealthy:     true,
			Reason:          fmt.Sprintf("malicious behavior recorded %d time(s)", peerInfo.MaliciousCount),
			ReputationScore: score,
			Cause:           p2p_api.PeerHealthCause_PEER_HEALTH_CAUSE_MALICIOUS,
		}, nil
	}

	if peerInfo.ReputationScore < blockchain.MinUsablePeerReputation {
		return &p2p_api.IsPeerUnhealthyResponse{
			IsUnhealthy:     true,
			Reason:          fmt.Sprintf("low reputation score: %.2f", peerInfo.ReputationScore),
			ReputationScore: score,
			Cause:           p2p_api.PeerHealthCause_PEER_HEALTH_CAUSE_LOW_REPUTATION,
		}, nil
	}

	totalInteractions := peerInfo.InteractionSuccesses + peerInfo.InteractionFailures
	if totalInteractions > 10 && peerInfo.InteractionSuccesses < totalInteractions/2 {
		successRate := float64(peerInfo.InteractionSuccesses) / float64(totalInteractions)
		return &p2p_api.IsPeerUnhealthyResponse{
			IsUnhealthy:     true,
			Reason:          fmt.Sprintf("low success rate: %.2f%%", successRate*100),
			ReputationScore: score,
			Cause:           p2p_api.PeerHealthCause_PEER_HEALTH_CAUSE_LOW_SUCCESS_RATE,
		}, nil
	}

	return &p2p_api.IsPeerUnhealthyResponse{
		IsUnhealthy:     false,
		Reason:          "",
		ReputationScore: score,
	}, nil
}
