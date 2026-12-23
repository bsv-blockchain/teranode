package p2p

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/services/blockchain/work"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"
)

// SyncCoordinator orchestrates sync operations
// This is the single point of control for sync decisions
type SyncCoordinator struct {
	logger           ulogger.Logger
	settings         *settings.Settings
	registry         blockchain.PeerRegistryClientI
	selector         *PeerSelector
	blockchainClient blockchain.ClientI

	// Coordinator-scoped context used for the gRPC calls into the registry and
	// the blockchain client, and for peer availability probes during selection.
	// Per-RPC contexts are derived from this via boundedRPCContext; ctxCancel
	// is invoked by Stop so in-flight RPCs and probes abort immediately instead
	// of running out their timeout.
	ctx       context.Context
	ctxCancel context.CancelFunc

	// rpcTimeout bounds each registry/blockchain RPC so a slow or hung service
	// cannot wedge the monitor loops. Defaults to defaultRPCTimeout.
	rpcTimeout time.Duration

	// decisionMu serialises compound sync decisions (clear -> select -> activate)
	// so only one decision is in flight at a time. Without it, concurrent triggers
	// from the FSM monitor, periodic evaluation, catchup-failure and disconnect
	// handlers can each select a peer and emit conflicting Kafka sync triggers, or
	// clear a peer another path just activated. decisionMu is always acquired
	// before mu and never while holding mu; mu remains the field-level lock.
	decisionMu sync.Mutex

	// FSM completion-edge latch. Guarded by decisionMu: only touched by
	// handleFSMTransition and HandleCatchupSuccess, which both run under
	// decisionMu. lastObservedFSMState latches the FSM state seen by the
	// previous checkFSMState tick so a CATCHINGBLOCKS -> RUNNING completion
	// edge can be detected. The edge never issues a verdict — it says a catchup
	// finished, not whose (the header phase runs in RUNNING and the slot may
	// have changed hands during it); verdicts come solely from
	// HandleCatchupSuccess, which names the peer. The edge arms
	// pendingCompletionPeer/pendingCompletionSince, a bounded window that holds
	// the fallback release off while the authoritative report is in flight.
	lastObservedFSMState    blockchain_api.FSMStateType
	lastObservedFSMStateSet bool
	pendingCompletionPeer   string
	pendingCompletionSince  time.Time
	// lastReputationRecovery throttles considerReputationRecovery on the
	// monitor tick (see considerReputationRecoveryThrottled). Guarded by
	// decisionMu like the latch fields above.
	lastReputationRecovery time.Time
	// deferredTriggerPeer names the sync peer whose Kafka sync trigger was
	// dropped because the blocks producer was backlogged. The trigger is sent
	// without blocking (a blocking send here would park decisionMu behind a
	// dead broker), and once a peer holds the slot nothing else re-sends it,
	// so checkFSMState retries it each tick while that peer still holds the
	// slot. Guarded by decisionMu.
	deferredTriggerPeer string

	// Current sync state. currentSyncPeer holds the canonical libp2p ID string.
	mu                         sync.RWMutex
	currentSyncPeer            string
	syncStartTime              time.Time
	lastSyncProgressTime       time.Time
	lastSyncPeerBlocksReceived int64
	lastSyncTrigger            time.Time // Track when we last triggered sync
	lastLocalHeight            uint32    // Track last known local height
	lastBlockHash              string    // Track last known block hash

	// Backoff management
	allPeersAttempted            bool      // Flag when all eligible peers have been tried
	lastAllPeersAttemptTime      time.Time // When we last exhausted all peers
	backoffMultiplier            int       // Current backoff multiplier (1, 2, 4, 8...)
	maxBackoffMultiplier         int       // Maximum backoff multiplier (e.g., 32)
	unprovenProbeBudgetRemaining int       // Remaining advertised/header-only probes in this backoff window
	lastLocalChainWork           []byte    // Last local validated chainwork observed by the coordinator

	// Dependencies for sync operations
	blocksKafkaProducerClient kafka.KafkaAsyncProducerI // Kafka producer for blocks
	// getLocalHeight resolves the local blockchain height. It receives a
	// bounded per-call context (see getLocalHeightSafe) because the callback
	// performs a blockchain RPC on the monitor hot path.
	getLocalHeight func(ctx context.Context) uint32

	// Control
	stopCh   chan struct{}
	stopOnce sync.Once
	drained  chan struct{} // closed by Stop's single watcher once wg fully drains
	wg       sync.WaitGroup
	// lifecycleMu orders wg.Add against Stop's wg.Wait for goroutines spawned
	// from libp2p callbacks (see goTracked): stopping is set under it before
	// Wait begins, so a late callback can never Add to a WaitGroup that is
	// already draining. Start's own monitor goroutines are not guarded: the
	// service wires Start strictly before Stop.
	lifecycleMu sync.Mutex
	stopping    bool
}

// NewSyncCoordinator creates a new sync coordinator
func NewSyncCoordinator(
	ctx context.Context,
	logger ulogger.Logger,
	settings *settings.Settings,
	registry blockchain.PeerRegistryClientI,
	selector *PeerSelector,
	blockchainClient blockchain.ClientI,
	blocksKafkaProducerClient kafka.KafkaAsyncProducerI,
) *SyncCoordinator {
	ctx, cancel := context.WithCancel(ctx)

	return &SyncCoordinator{
		logger:                       logger,
		settings:                     settings,
		registry:                     registry,
		selector:                     selector,
		blockchainClient:             blockchainClient,
		blocksKafkaProducerClient:    blocksKafkaProducerClient,
		ctx:                          ctx,
		ctxCancel:                    cancel,
		rpcTimeout:                   defaultRPCTimeout,
		stopCh:                       make(chan struct{}),
		drained:                      make(chan struct{}),
		backoffMultiplier:            1,
		maxBackoffMultiplier:         32, // Max backoff of 64 seconds (32 * 2s)
		unprovenProbeBudgetRemaining: maxUnprovenProbeBudget(settings),
	}
}

// SetGetLocalHeightCallback sets the local height callback. The callback is
// invoked with a bounded per-call context derived from the coordinator
// context, so its RPC times out and aborts on Stop like every other
// coordinator RPC.
func (sc *SyncCoordinator) SetGetLocalHeightCallback(getLocalHeight func(ctx context.Context) uint32) {
	sc.getLocalHeight = getLocalHeight
}

// Constants for monitoring intervals
const (
	fastMonitorInterval            = 2 * time.Second  // When actively syncing
	slowMonitorInterval            = 15 * time.Second // When caught up
	defaultSyncPeerNoProgressLimit = 5 * time.Minute  // Fallback when p2p_sync_peer_no_progress_timeout is unset

	// defaultRPCTimeout bounds each coordinator RPC (peer registry and
	// blockchain client, both served by the blockchain service). Calls normally
	// complete in milliseconds; the bound exists so a hung blockchain service
	// surfaces as a logged error instead of wedging
	// monitorFSM/periodicEvaluation forever.
	defaultRPCTimeout = 5 * time.Second

	// syncPeerReselectDelay is how long HandlePeerDisconnected waits before
	// re-running sync peer selection after the current sync peer drops, so
	// other peers' node_status updates can land first.
	syncPeerReselectDelay = 1 * time.Second

	// reputationRecoveryMinInterval rate-limits ReconsiderBadPeers RPCs issued
	// from the 2s monitor tick; recovery cooldowns are minutes, so a 30s
	// sampling interval loses nothing.
	reputationRecoveryMinInterval = 30 * time.Second

	// pendingCompletionExpiry bounds how long an armed completion edge may hold
	// the fallback release off while waiting for the authoritative catchup
	// report. A report that never arrives (a lost RPC, or an older
	// blockvalidation that does not flag completed catchups) must not suppress
	// the release indefinitely.
	pendingCompletionExpiry = 30 * time.Second

	// syncPeerPreemptionGuardDivisor sets the opportunistic-preemption anti-flap
	// guard to half the no-progress timeout: the incumbent must go this long
	// without delivering a validated block before a higher-work peer may preempt
	// it. Keyed off the configurable timeout (not the periodic-evaluation
	// interval) so an honest peer streaming a large block — which records no
	// validated progress until the body arrives — is not evicted before a
	// realistic delivery window.
	syncPeerPreemptionGuardDivisor = 2
)

// isViableSyncCandidate returns true if a peer passes the unconditional
// viability filters used by the coordinator when deciding whether we're
// caught up and when determining whether all eligible peers have been
// attempted. Keeping this in one place ensures both call sites stay in sync.
// Coordinator decision paths must use the SyncCoordinator method of the same
// name, which additionally applies the operator blacklist.
//
// These filters — not banned, has a DataHub URL, and sufficient reputation —
// exclude obviously unsuitable peers. They do
// not validate whether a peer's advertised height is truthful: a peer can
// still claim an inflated height while passing them. The HTTP health check
// applied during peer selection (when `settings.P2P.HealthCheckEnabled` is
// true) only confirms that the peer's DataHub endpoint is reachable; it
// does not check the advertised height either. Validation of advertised
// height is handled elsewhere, via catchup validation, reputation
// downgrades after failed catchup, and banning — not by a height-delta
// tolerance here.
func isViableSyncCandidate(p *blockchain.PeerInfo) bool {
	return !p.IsBanned && p.DataHubURL != "" && p.ReputationScore >= blockchain.MinUsablePeerReputation
}

// isViableSyncCandidate layers the operator blacklist on top of the
// unconditional filters. The caught-up determination (and every other
// coordinator decision) must agree with peer selection here: isEligible
// filters blacklisted DataHub URLs out of selection, so a
// blacklisted-but-ahead peer that still counted as viable would keep
// isCaughtUp reporting not-caught-up forever while SelectSyncPeer can never
// pick it.
func (sc *SyncCoordinator) isViableSyncCandidate(p *blockchain.PeerInfo) bool {
	if !isViableSyncCandidate(p) {
		return false
	}

	if sc.settings != nil && isBaseURLBlacklisted(p.DataHubURL, sc.settings.SubtreeValidation.BlacklistedBaseURLs) {
		return false
	}

	return true
}

func maxUnprovenProbeBudget(settings *settings.Settings) int {
	if settings == nil || settings.P2P.MaxUnprovenSyncProbesPerBackoffWindow < 0 {
		return 0
	}
	return settings.P2P.MaxUnprovenSyncProbesPerBackoffWindow
}

func (sc *SyncCoordinator) fullDeliveryFreshnessWindow() time.Duration {
	if sc.settings == nil {
		return 0
	}
	return sc.settings.P2P.FullDeliveryFreshnessWindow
}

// syncPeerNoProgressLimit is the configurable no-progress stall deadline. It
// falls back to defaultSyncPeerNoProgressLimit when unset (nil settings or a
// non-positive value) so existing deployments keep the historical 5-minute
// behaviour exactly.
func (sc *SyncCoordinator) syncPeerNoProgressLimit() time.Duration {
	if sc.settings == nil || sc.settings.P2P.SyncPeerNoProgressTimeout <= 0 {
		return defaultSyncPeerNoProgressLimit
	}
	return sc.settings.P2P.SyncPeerNoProgressTimeout
}

// preemptionProgressGuard is the minimum time the current sync peer must go
// without delivering a validated block before opportunistic preemption toward a
// higher-work peer is allowed. It is a fraction of the configurable no-progress
// timeout so it always fires before the hard no-progress eviction, and scales
// with the operator's timeout rather than the periodic-evaluation interval.
func (sc *SyncCoordinator) preemptionProgressGuard() time.Duration {
	return sc.syncPeerNoProgressLimit() / syncPeerPreemptionGuardDivisor
}

func peerHasValidatedWork(p *blockchain.PeerInfo) bool {
	return p != nil && p.ValidatedBlockHash != nil && len(p.ValidatedChainWork) > 0
}

func peerAheadByValidatedWork(p *blockchain.PeerInfo, localChainWork []byte) bool {
	return peerHasValidatedWork(p) && len(localChainWork) > 0 &&
		!peerInFullStoragePenalty(p, time.Now()) &&
		chainWorkGreater(p.ValidatedChainWork, localChainWork)
}

// peerInFullStoragePenalty reports whether the peer is inside an active
// block-incomplete / full-storage penalty window. During the window the peer's
// validated chainwork does not confer top-tier "ahead by validated work"
// eligibility: a peer whose header work was credited before delivery but that
// then failed to serve a full block body is demoted to the advertised-probe tier
// (which is budget-gated) rather than pinning the sync slot.
func peerInFullStoragePenalty(p *blockchain.PeerInfo, now time.Time) bool {
	return p != nil && !p.FullStoragePenaltyUntil.IsZero() && now.Before(p.FullStoragePenaltyUntil)
}

func chainWorkGreater(a, b []byte) bool {
	// Delegates to the shared big-endian comparison in services/blockchain/work,
	// which compares the byte slices as unsigned big integers, treating empty/nil as
	// zero work. Most callers pass real, positive chainwork, but some legitimately pass
	// an empty operand (e.g. resetProbeBudgetIfLocalChainWorkAdvanced on its first call,
	// where lastLocalChainWork is still empty); the empty==zero handling covers those.
	return work.CompareChainWork(a, b) > 0
}

// BlocksReceived and LastBlockTime are written by ReportValidBlock through
// RecordBlockReceived after block validation, not by block announcements.
func peerHasRecentFullBlockDelivery(p *blockchain.PeerInfo, now time.Time, window time.Duration) bool {
	if p == nil || p.BlocksReceived <= 0 || p.LastBlockTime.IsZero() {
		return false
	}
	if window <= 0 {
		return true
	}
	if p.LastBlockTime.After(now) {
		return true
	}
	return now.Sub(p.LastBlockTime) <= window
}

func (sc *SyncCoordinator) peerHasRecentFullBlockDelivery(p *blockchain.PeerInfo, now time.Time) bool {
	return peerHasRecentFullBlockDelivery(p, now, sc.fullDeliveryFreshnessWindow())
}

func peerEligibleForAdvertisedProbe(p *blockchain.PeerInfo, localHeight uint32) bool {
	return isViableSyncCandidate(p) && p.Height > localHeight && p.BlockHash != nil
}

func (sc *SyncCoordinator) peerEligibleForAdvertisedProbe(p *blockchain.PeerInfo, localHeight uint32) bool {
	return sc.isViableSyncCandidate(p) && p.Height > localHeight && p.BlockHash != nil
}

func (sc *SyncCoordinator) isUnprovenProbeCandidate(p *blockchain.PeerInfo, now time.Time) bool {
	return !sc.peerHasRecentFullBlockDelivery(p, now)
}

// warnfUnlessStopping logs at Warn level, downgraded to Debug once the
// coordinator context is cancelled: Stop cancels sc.ctx before waiting for the
// worker goroutines, so registry/blockchain calls in flight at shutdown fail
// with an expected context.Canceled that should not surface as a warning.
func (sc *SyncCoordinator) warnfUnlessStopping(format string, args ...any) {
	if sc.ctx.Err() != nil {
		sc.logger.Debugf(format, args...)
		return
	}
	sc.logger.Warnf(format, args...)
}

// boundedRPCContext derives a bounded per-RPC context from the coordinator
// lifetime context. Every registry and blockchain-client call must go through
// this (via the registry* wrappers below and getLocalTipWorkSafe /
// checkFSMState) so a slow or hung blockchain service cannot block the monitor
// loops indefinitely, and so Stop's cancellation aborts in-flight RPCs.
func (sc *SyncCoordinator) boundedRPCContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(sc.ctx, sc.rpcTimeout)
}

func (sc *SyncCoordinator) registryListPeers() ([]*blockchain.PeerInfo, error) {
	ctx, cancel := sc.boundedRPCContext()
	defer cancel()

	// libp2p peers only. A wire-protocol peer cannot serve a DataHub, so it is
	// never a catchup candidate; filter on transport rather than relying on an
	// empty DataHubURL.
	return sc.registry.ListPeers(ctx, transportHTTPFilter(), 0, 0, false, false)
}

func (sc *SyncCoordinator) registryGetPeer(peerID string) (*blockchain.PeerInfo, bool, error) {
	ctx, cancel := sc.boundedRPCContext()
	defer cancel()
	return sc.registry.GetPeer(ctx, peerID)
}

func (sc *SyncCoordinator) registryRecordSyncAttempt(peerID string) error {
	ctx, cancel := sc.boundedRPCContext()
	defer cancel()
	return sc.registry.RecordSyncAttempt(ctx, peerID)
}

func (sc *SyncCoordinator) registryRemovePeer(peerID string) error {
	ctx, cancel := sc.boundedRPCContext()
	defer cancel()
	return sc.registry.RemovePeer(ctx, peerID)
}

func (sc *SyncCoordinator) registryRecordSyncFailure(peerID string) error {
	ctx, cancel := sc.boundedRPCContext()
	defer cancel()
	return sc.registry.UpdatePeerMetrics(ctx, peerID, 0, 0, 0, false, true, false, 0)
}

func (sc *SyncCoordinator) registryRegisterPeer(info *blockchain.PeerInfo) error {
	ctx, cancel := sc.boundedRPCContext()
	defer cancel()
	return sc.registry.RegisterPeer(ctx, info)
}

func (sc *SyncCoordinator) registryIsPeerBanned(peerID string) (bool, error) {
	ctx, cancel := sc.boundedRPCContext()
	defer cancel()
	return sc.registry.IsPeerBanned(ctx, peerID)
}

func (sc *SyncCoordinator) registryClearAllSyncAttempts() (int32, error) {
	ctx, cancel := sc.boundedRPCContext()
	defer cancel()
	return sc.registry.ClearAllSyncAttempts(ctx)
}

func (sc *SyncCoordinator) registryReconsiderBadPeers(cooldown time.Duration) (int32, error) {
	ctx, cancel := sc.boundedRPCContext()
	defer cancel()
	return sc.registry.ReconsiderBadPeers(ctx, cooldown)
}

// listAllPeers returns every peer known to the centralized registry. Errors
// are logged and treated as "no peers" so callers can keep their structure.
func (sc *SyncCoordinator) listAllPeers() []*blockchain.PeerInfo {
	peers, err := sc.registryListPeers()
	if err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] ListPeers failed: %v", err)
		return nil
	}
	return peers
}

// getPeer fetches a single peer by libp2p ID from the centralized registry.
func (sc *SyncCoordinator) getPeer(id peer.ID) (*blockchain.PeerInfo, bool) {
	info, found, err := sc.registryGetPeer(id.String())
	if err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] GetPeer failed for %s: %v", id, err)
		return nil, false
	}
	return info, found
}

func (sc *SyncCoordinator) getLocalTipWorkSafe() (uint32, []byte, bool) {
	if sc.blockchainClient == nil {
		return sc.getLocalHeightSafe(), nil, false
	}
	ctx, cancel := sc.boundedRPCContext()
	defer cancel()
	_, meta, err := sc.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] GetBestBlockHeader failed: %v", err)
		return sc.getLocalHeightSafe(), nil, false
	}
	if meta == nil || len(meta.ChainWork) == 0 {
		return sc.getLocalHeightSafe(), nil, false
	}
	chainWork := append([]byte(nil), meta.ChainWork...)
	return meta.Height, chainWork, true
}

func (sc *SyncCoordinator) refreshProbeBudgetFromLocalTip() {
	_, chainWork, ok := sc.getLocalTipWorkSafe()
	if ok {
		sc.resetProbeBudgetIfLocalChainWorkAdvanced(chainWork)
	}
}

func (sc *SyncCoordinator) resetProbeBudgetIfLocalChainWorkAdvanced(chainWork []byte) {
	if len(chainWork) == 0 {
		return
	}

	sc.mu.Lock()
	defer sc.mu.Unlock()
	if chainWorkGreater(chainWork, sc.lastLocalChainWork) {
		sc.lastLocalChainWork = append([]byte(nil), chainWork...)
		sc.unprovenProbeBudgetRemaining = maxUnprovenProbeBudget(sc.settings)
	}
	// The backoff multiplier is deliberately NOT de-escalated here. Local
	// best-tip chainwork advances from ordinary block gossip delivered by any
	// peer, so resetting the multiplier on every advance would pin it at 1
	// during IBD and let each ~2s selection-failure cycle re-enter backoff —
	// whose entry clears every peer's sync-attempt cooldown — defeating the
	// exhaustion escalation exactly when selection keeps failing. De-escalation
	// happens on a settled successful sync (settleSyncCompletion -> resetBackoff)
	// and on reputation recovery (considerReputationRecovery -> resetBackoff).
	// The no-progress stall deadline (lastSyncProgressTime) is intentionally NOT
	// refreshed here. Local best-tip chainwork advances from ordinary block gossip
	// delivered by any peer, so refreshing the deadline on a local-tip advance would
	// let a stalled sync peer keep its slot for as long as the network produces
	// blocks. The deadline is refreshed solely from peer-attributable delivery
	// progress in recordSyncPeerBlockProgress.
}

func (sc *SyncCoordinator) hasUnprovenProbeBudget() bool {
	return sc.unprovenProbeBudgetRemainingValue() > 0
}

func (sc *SyncCoordinator) unprovenProbeBudgetRemainingValue() int {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	return sc.unprovenProbeBudgetRemaining
}

func (sc *SyncCoordinator) currentSyncPeerLocked() string {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	return sc.currentSyncPeer
}

// isCaughtUp determines if we're caught up with the network
func (sc *SyncCoordinator) isCaughtUp() bool {
	localHeight := sc.getLocalHeightSafe()
	if tipHeight, chainWork, ok := sc.getLocalTipWorkSafe(); ok {
		localHeight = tipHeight
		peers := sc.listAllPeers()
		for _, p := range peers {
			if sc.isViableSyncCandidate(p) && peerAheadByValidatedWork(p, chainWork) {
				return false
			}
		}
		if sc.currentSyncPeerLocked() != "" {
			return false
		}
		// A viable advertised-ahead peer means we are NOT caught up, regardless of
		// the unproven-probe budget. Probe *activation* stays budget-gated (see
		// filterEligiblePeersWithTip and claimSelectedSyncPeer), but the caught-up
		// determination must not hide an ahead peer: reporting caught-up on an
		// exhausted budget lets monitorFSM back off to slowMonitorInterval, which
		// stops calling checkFSMState and makes checkAndClearExpiredBackoff — the
		// only budget/backoff refill — unreachable, wedging the node as caught-up.
		for _, p := range peers {
			if sc.peerEligibleForAdvertisedProbe(p, localHeight) {
				return false
			}
		}
		return true
	}

	// Fallback path taken when local tip work is unavailable (transient
	// GetBestBlockHeader error / empty ChainWork). As above, a viable
	// advertised-ahead peer keeps us not-caught-up regardless of the probe budget;
	// probe activation remains budget-gated at the point of selection.
	peers := sc.listAllPeers()
	if sc.currentSyncPeerLocked() != "" {
		return false
	}

	for _, p := range peers {
		if sc.peerEligibleForAdvertisedProbe(p, localHeight) {
			return false
		}
	}

	return true
}

// Start begins the coordinator
func (sc *SyncCoordinator) Start(ctx context.Context) {
	sc.logger.Infof("[SyncCoordinator] Starting sync coordinator")

	// A zero unproven-probe budget disables cold-start probing entirely. That is a
	// legitimate "validated-work peers only" choice, but with no forced peer it can
	// silently wedge bootstrap until a validated-ahead peer appears, so warn rather
	// than let it fail quietly.
	if maxUnprovenProbeBudget(sc.settings) == 0 &&
		(sc.settings == nil || sc.settings.P2P.ForceSyncPeer == "") {
		sc.logger.Warnf("[SyncCoordinator] p2p_max_unproven_sync_probes_per_backoff_window is 0: unproven peers are never probed; a cold-start node with no validated-work peer and no forced sync peer cannot bootstrap until a validated-ahead peer appears")
	}

	// Start FSM monitoring
	sc.wg.Add(1)
	go sc.monitorFSM(ctx)

	// Start periodic sync evaluation
	sc.wg.Add(1)
	go sc.periodicEvaluation(ctx)

	sc.logger.Infof("[SyncCoordinator] Sync coordinator started")
}

// Stop stops the coordinator and waits for its monitor goroutines to drain.
// It cancels the coordinator context so any in-flight registry/blockchain RPC
// or peer availability probe aborts immediately rather than running out its
// timeout. The wait itself is
// bounded by ctx: a goroutine can still be parked in a non-context-aware
// blocking call (e.g. a wedged Kafka producer Publish), and shutdown must not
// hang on it — on ctx expiry Stop logs and returns, leaking that goroutine
// exactly as pre-Stop-wiring shutdown did. The wg watcher is spawned once
// inside stopOnce, so repeated Stop calls share it instead of leaking one
// goroutine per call. Safe to call multiple times and before Start.
//
// Cancelling the coordinator context also fails any registry update issued by
// a late libp2p callback (UpdatePeerInfo, HandlePeerDisconnected,
// UpdateBanStatus) in the window between Stop and P2PClient.Close. That drop
// is deliberate: those calls are best-effort peer bookkeeping with no value on
// a node that is shutting down, they already degrade to a logged warning, and
// waiting on them (they are not wg-tracked) would block the drain this method
// exists to bound.
func (sc *SyncCoordinator) Stop(ctx context.Context) {
	sc.stopOnce.Do(func() {
		sc.lifecycleMu.Lock()
		sc.stopping = true
		sc.lifecycleMu.Unlock()

		close(sc.stopCh)
		sc.ctxCancel()
		go func() {
			sc.wg.Wait()
			close(sc.drained)
		}()
	})

	select {
	case <-sc.drained:
	case <-ctx.Done():
		sc.logger.Warnf("[SyncCoordinator] Stop returned before coordinator goroutines drained: %v", ctx.Err())
	}
}

// GetCurrentSyncPeer returns the current sync peer (canonical libp2p ID string).
func (sc *SyncCoordinator) GetCurrentSyncPeer() string {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	return sc.currentSyncPeer
}

// ClearSyncPeer clears the current sync peer. It serialises behind any
// in-flight sync decision so an external clear cannot interleave with a
// select-and-activate sequence; decision paths that already hold decisionMu
// call clearSyncPeerIfCurrent directly.
func (sc *SyncCoordinator) ClearSyncPeer() {
	sc.decisionMu.Lock()
	defer sc.decisionMu.Unlock()
	sc.clearSyncPeerIfCurrent("")
}

func (sc *SyncCoordinator) clearSyncPeerIfCurrent(peerID string) bool {
	sc.mu.Lock()
	oldPeer := sc.currentSyncPeer
	if peerID != "" && oldPeer != peerID {
		sc.mu.Unlock()
		return false
	}
	sc.currentSyncPeer = ""
	sc.syncStartTime = time.Time{}
	sc.lastSyncProgressTime = time.Time{}
	sc.lastSyncPeerBlocksReceived = 0
	sc.mu.Unlock()

	if oldPeer != "" {
		sc.logger.Infof("[SyncCoordinator] Cleared sync peer %s", oldPeer)
	}
	return oldPeer != ""
}

// recordSyncPeerBlockProgress refreshes the no-progress stall deadline only when
// the sync peer has delivered a new fully-validated block. blocksReceived is the
// peer's BlocksReceived counter, which is incremented by ReportValidBlock after a
// block body is delivered and validated locally. Keying the deadline off block
// delivery (rather than validated header chainwork) ensures a peer that only
// serves headers — header work is credited before any block body arrives — still
// times out, closing the header-only-non-deliverer griefing window.
func (sc *SyncCoordinator) recordSyncPeerBlockProgress(peerID string, blocksReceived int64, now time.Time) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.currentSyncPeer != peerID {
		return
	}
	if blocksReceived > sc.lastSyncPeerBlocksReceived {
		sc.lastSyncPeerBlocksReceived = blocksReceived
		sc.lastSyncProgressTime = now
	}
}

func (sc *SyncCoordinator) syncPeerNoProgressTimedOut(now time.Time) (string, time.Duration, bool) {
	sc.mu.RLock()
	currentPeer := sc.currentSyncPeer
	lastProgress := sc.lastSyncProgressTime
	if lastProgress.IsZero() {
		lastProgress = sc.syncStartTime
	}
	sc.mu.RUnlock()

	if currentPeer == "" || lastProgress.IsZero() {
		return currentPeer, 0, false
	}

	progressAge := now.Sub(lastProgress)
	return currentPeer, progressAge, progressAge > sc.syncPeerNoProgressLimit()
}

// clearNoProgressSyncPeer requires decisionMu to be held by the caller.
func (sc *SyncCoordinator) clearNoProgressSyncPeer(peerID string, progressAge time.Duration) bool {
	sc.logger.Warnf("[SyncCoordinator] Sync peer %s made no validated progress for %v", peerID, progressAge.Round(time.Second))
	if err := sc.registryRecordSyncAttempt(peerID); err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] RecordSyncAttempt(no-progress) failed for %s: %v", peerID, err)
	}
	if !sc.clearSyncPeerIfCurrent(peerID) {
		return false
	}
	_ = sc.triggerSyncLocked()
	return true
}

// TriggerSync triggers a new sync operation
func (sc *SyncCoordinator) TriggerSync() error {
	sc.decisionMu.Lock()
	defer sc.decisionMu.Unlock()
	return sc.triggerSyncLocked()
}

// triggerSyncLocked runs the select-and-activate decision. It requires
// decisionMu to be held by the caller.
func (sc *SyncCoordinator) triggerSyncLocked() error {
	sc.logger.Debugf("[SyncCoordinator] Sync triggered")

	localHeight := sc.getLocalHeightSafe()
	oldPeer := sc.currentSyncPeerLocked()
	if oldPeer == "" && len(sc.listAllPeers()) == 0 {
		sc.checkAllPeersAttempted()
		return nil
	}
	return sc.selectAndActivateNewPeer(localHeight, oldPeer)
}

// HandlePeerDisconnected handles peer disconnection. peerID is the libp2p peer.ID.
func (sc *SyncCoordinator) HandlePeerDisconnected(peerID peer.ID) {
	idStr := peerID.String()
	if err := sc.registryRemovePeer(idStr); err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] RemovePeer %s failed: %v", idStr, err)
	}

	// Check-and-clear under decisionMu so the clear cannot interleave with an
	// in-flight activation of a different peer.
	sc.decisionMu.Lock()
	isSyncPeer := sc.clearSyncPeerIfCurrent(idStr)
	sc.decisionMu.Unlock()

	if isSyncPeer {
		sc.logger.Infof("[SyncCoordinator] Sync peer %s disconnected", idStr)

		// Trigger selection of a new sync peer after a brief delay so other
		// peers' status updates can land first. Tracked and cancellable like
		// every other coordinator goroutine: a bare sleep would outlive Stop's
		// drain and re-run a full select-and-activate on a stopped coordinator.
		if !sc.goTracked(func() {
			timer := time.NewTimer(syncPeerReselectDelay)
			defer timer.Stop()

			select {
			case <-timer.C:
			case <-sc.stopCh:
				return
			case <-sc.ctx.Done():
				return
			}

			// Stop may begin after the timer wins (or while this goroutine
			// waits for another decision). Check at the decision boundary.
			sc.decisionMu.Lock()
			sc.lifecycleMu.Lock()
			stopping := sc.stopping
			sc.lifecycleMu.Unlock()
			if !stopping {
				_ = sc.triggerSyncLocked()
			}
			sc.decisionMu.Unlock()
		}) {
			sc.logger.Debugf("[SyncCoordinator] coordinator stopping, not re-selecting a sync peer after %s disconnected", idStr)
		}
	}
}

// goTracked runs fn on a wg-tracked goroutine so Stop's drain waits for it.
// It refuses (returning false) once Stop has begun: the check and the Add are
// atomic under lifecycleMu, which Stop takes before it starts waiting, so a
// late libp2p callback cannot race wg.Add against wg.Wait.
func (sc *SyncCoordinator) goTracked(fn func()) bool {
	sc.lifecycleMu.Lock()
	defer sc.lifecycleMu.Unlock()

	if sc.stopping {
		return false
	}

	sc.wg.Add(1)
	go func() {
		defer sc.wg.Done()
		fn()
	}()
	return true
}

// HandleCatchupFailure handles catchup failures
func (sc *SyncCoordinator) HandleCatchupFailure(reason string) {
	sc.logger.Infof("[SyncCoordinator] Handling catchup failure: %s", reason)

	// Hold decisionMu across the whole read-record-clear-retrigger sequence so a
	// concurrent trigger cannot activate a new peer between the read and the clear
	// (which would wrongly evict the freshly-activated peer).
	sc.decisionMu.Lock()
	defer sc.decisionMu.Unlock()

	// Get the failed peer before clearing
	sc.mu.RLock()
	failedPeer := sc.currentSyncPeer
	sc.mu.RUnlock()

	// Record failure for the failed peer BEFORE clearing and triggering sync
	// This ensures reputation is updated so the peer selector won't re-select the same peer
	if failedPeer != "" {
		sc.logger.Infof("[SyncCoordinator] Recording failure for failed peer %s", failedPeer)
		if err := sc.registryRecordSyncFailure(failedPeer); err != nil {
			sc.warnfUnlessStopping("[SyncCoordinator] UpdatePeerMetrics(failure) for %s: %v", failedPeer, err)
		}
		// Bench the failed peer on the sync-attempt cooldown from the failure, not
		// from when its run began: a run longer than the cooldown has outlived it,
		// so the re-selection below would hand the slot straight back to this peer.
		// With no other eligible peer, selection finds none and enters backoff, and
		// the first monitor tick after it retries the peer. A forced peer skips the
		// cooldown and is re-picked at once.
		if err := sc.registryRecordSyncAttempt(failedPeer); err != nil {
			sc.warnfUnlessStopping("[SyncCoordinator] RecordSyncAttempt(catchup failure) failed for %s: %v", failedPeer, err)
		}
	}

	// Clear current sync peer
	sc.clearSyncPeerIfCurrent("")

	// Trigger new sync
	if err := sc.triggerSyncLocked(); err != nil {
		sc.logger.Errorf("[SyncCoordinator] Failed to trigger sync after failure: %v", err)
	}
}

// selectNewSyncPeer selects a new sync peer based on current criteria.
// The returned ID is a canonical libp2p ID string.
//
// previousPeerFailed states whether the incumbent sync peer has demonstrably
// failed (a no-progress stall). When it has, the incumbent is excluded from the
// candidate set so the call returns a genuine replacement. When it has not, the
// incumbent stays in the candidate set and the selector's hysteresis re-selects
// it unless a challenger is materially better — so an opportunistic evaluation
// returns the incumbent (meaning "stay put") instead of rotating the slot onto a
// near-equal peer and re-triggering catchup every cycle.
func (sc *SyncCoordinator) selectNewSyncPeer(previousPeerFailed bool) string {
	localHeight, localChainWork, localWorkOK := sc.getLocalTipWorkSafe()
	previousPeer := sc.currentSyncPeerLocked()

	excludedPeer := ""
	if previousPeerFailed {
		excludedPeer = previousPeer
	}

	peers := sc.listAllPeers()
	eligiblePeers := sc.filterEligiblePeersWithTip(peers, excludedPeer, localHeight, localChainWork, localWorkOK)
	if sc.settings != nil && sc.settings.P2P.ForceSyncPeer != "" {
		eligiblePeers = peers
	}

	return sc.selectSyncPeerFromCandidates(eligiblePeers, localHeight, localChainWork, previousPeer, previousPeerFailed)
}

func (sc *SyncCoordinator) selectionCriteria(localHeight uint32, localChainWork []byte, previousPeer string, previousPeerFailed bool) SelectionCriteria {
	unprovenProbeBudgetRemaining := sc.unprovenProbeBudgetRemainingValue()
	criteria := SelectionCriteria{
		LocalHeight:                  int32(localHeight),
		LocalChainWork:               localChainWork,
		AllowAdvertisedProbe:         unprovenProbeBudgetRemaining > 0,
		UnprovenProbeBudgetRemaining: unprovenProbeBudgetRemaining,
		FullDeliveryFreshnessWindow:  sc.fullDeliveryFreshnessWindow(),
		PreviousPeer:                 previousPeer,
		PreviousPeerFailed:           previousPeerFailed,
		SyncAttemptCooldown:          1 * time.Minute, // Don't retry peers for at least 1 minute
	}
	// Check for forced peer
	if sc.settings != nil && sc.settings.P2P.ForceSyncPeer != "" {
		// Try to decode as a proper peer ID first; on success store its canonical
		// string form, on failure store the raw configured value.
		if forcedPeer, err := peer.Decode(sc.settings.P2P.ForceSyncPeer); err == nil {
			criteria.ForcedPeerID = forcedPeer.String()
			sc.logger.Debugf("[SyncCoordinator] Using forced sync peer %s", criteria.ForcedPeerID)
		} else {
			criteria.ForcedPeerID = sc.settings.P2P.ForceSyncPeer
			sc.logger.Debugf("[SyncCoordinator] Using forced sync peer %s", sc.settings.P2P.ForceSyncPeer)
		}
	}
	return criteria
}

func (sc *SyncCoordinator) selectSyncPeerFromCandidates(peers []*blockchain.PeerInfo, localHeight uint32, localChainWork []byte, previousPeer string, previousPeerFailed bool) string {
	criteria := sc.selectionCriteria(localHeight, localChainWork, previousPeer, previousPeerFailed)
	return sc.selector.SelectSyncPeer(sc.ctx, peers, criteria)
}

// monitorFSM monitors FSM state changes
func (sc *SyncCoordinator) monitorFSM(ctx context.Context) {
	defer sc.wg.Done()

	sc.logger.Infof("[SyncCoordinator] Starting FSM monitor")
	timer := time.NewTimer(fastMonitorInterval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			sc.logger.Infof("[SyncCoordinator] FSM monitor stopping (context done)")
			return
		case <-sc.stopCh:
			sc.logger.Infof("[SyncCoordinator] FSM monitor stopping (stop requested)")
			return
		case <-timer.C:
			sc.refreshProbeBudgetFromLocalTip()
			if sc.isCaughtUp() {
				timer.Reset(slowMonitorInterval)
			} else {
				timer.Reset(fastMonitorInterval)
				sc.checkFSMState()
			}
		}
	}
}

// checkFSMState checks FSM state and triggers sync if needed. It holds
// decisionMu for the whole check so the transition handling and the RUNNING-state
// activation below run as one serialised sync decision.
func (sc *SyncCoordinator) checkFSMState() {
	if sc.blockchainClient == nil {
		sc.logger.Warnf("[SyncCoordinator] No blockchain client available for FSM monitoring")
		return
	}

	sc.decisionMu.Lock()
	defer sc.decisionMu.Unlock()

	sc.refreshProbeBudgetFromLocalTip()
	sc.retryDeferredSyncTrigger()

	// Check if we're in backoff mode
	if sc.checkAndClearExpiredBackoff() {
		return
	}

	fsmCtx, cancel := sc.boundedRPCContext()
	defer cancel()
	currentState, err := sc.blockchainClient.GetFSMCurrentState(fsmCtx)
	if err != nil {
		sc.logger.Errorf("[SyncCoordinator] Failed to get FSM state: %v", err)
		return
	}

	// Log current FSM state for debugging
	sc.logger.Debugf("[SyncCoordinator] Current FSM state: %v", currentState.String())

	// Handle FSM state transitions
	if sc.handleFSMTransition(currentState) {
		return // Transition handled, no further action needed
	}

	// Proactively drive sync whenever the node is catching up or running.
	//   CATCHINGBLOCKS: fresh boot or restart-while-behind — pick the best peer
	//     ahead and trigger a pull. blockvalidation dedups overlapping catchups
	//     via its isCatchingUp CAS, so triggering here is safe.
	//   RUNNING: steady state — keep following the best peer.
	// The coordinator never fires RUN; promotion to RUNNING stays with
	// blockvalidation catchup completion / legacy, both checkpoint-gated.
	if *currentState == blockchain_api.FSMStateType_RUNNING ||
		*currentState == blockchain_api.FSMStateType_CATCHINGBLOCKS {
		sc.considerReputationRecoveryThrottled()

		sc.handleRunningState()
	}
}

// handleFSMTransition runs the per-tick sync-slot policing and maintains the
// FSM completion-edge latch. It requires decisionMu to be held by the caller.
//
// Per-tick housekeeping (registry existence, block-progress recording and the
// no-progress deadline) runs on every RUNNING tick. The FSM edge itself never
// issues a completed/failed verdict: a CATCHINGBLOCKS -> RUNNING edge says a
// catchup finished, not whose — the whole header phase runs in RUNNING (the
// FSM only moves to CATCHINGBLOCKS once block bodies start), so a slot that
// changed hands during another peer's header phase would be judged by that
// peer's outcome, and the coordinator has no way to attribute an excursion
// (catchups are also enqueued by gossip, not only by the coordinator's
// trigger). Verdicts are issued solely by HandleCatchupSuccess, which names
// the peer and carries the catchup duration. The edge instead arms a bounded
// window (pendingCompletionPeer/-Since) that holds the fallback release off
// while the authoritative report is in flight, so the report can settle the
// completion — and de-escalate backoff — before the fallback quietly releases
// the slot. Without the latch, main re-judged the in-flight sync on every 2s
// RUNNING tick, recycling the slot and burning every peer's sync-attempt
// cooldown within seconds.
func (sc *SyncCoordinator) handleFSMTransition(currentState *blockchain_api.FSMStateType) bool {
	completionEdge := sc.lastObservedFSMStateSet &&
		sc.lastObservedFSMState == blockchain_api.FSMStateType_CATCHINGBLOCKS &&
		*currentState == blockchain_api.FSMStateType_RUNNING
	sc.lastObservedFSMState = *currentState
	sc.lastObservedFSMStateSet = true

	if *currentState != blockchain_api.FSMStateType_RUNNING {
		// A new excursion out of RUNNING supersedes any armed completion window.
		sc.pendingCompletionPeer = ""
		return false
	}

	sc.mu.RLock()
	currentPeer := sc.currentSyncPeer
	sc.mu.RUnlock()

	if currentPeer == "" {
		sc.pendingCompletionPeer = ""
		return false
	}

	if completionEdge {
		sc.pendingCompletionPeer = currentPeer
		sc.pendingCompletionSince = time.Now()
	} else if sc.pendingCompletionPeer != "" && sc.pendingCompletionPeer != currentPeer {
		// The slot moved to a different peer while a window was armed; the
		// completed catchup's report says nothing about the new holder.
		sc.pendingCompletionPeer = ""
	}

	_, localChainWork, localWorkOK := sc.getLocalTipWorkSafe()
	if localWorkOK {
		sc.resetProbeBudgetIfLocalChainWorkAdvanced(localChainWork)
	}
	peerInfo, exists, err := sc.registryGetPeer(currentPeer)
	if err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] GetPeer %s failed: %v", currentPeer, err)
		return false
	}

	if !exists {
		// Peer no longer exists in registry (likely disconnected)
		sc.logger.Infof("[SyncCoordinator] Sync peer %s no longer in registry, clearing", currentPeer)
		sc.pendingCompletionPeer = ""
		sc.clearSyncPeerIfCurrent("")
		_ = sc.triggerSyncLocked()
		return true // Transition handled
	}

	now := time.Now()
	sc.recordSyncPeerBlockProgress(currentPeer, peerInfo.BlocksReceived, now)
	stalledPeer, progressAge, timedOut := sc.syncPeerNoProgressTimedOut(now)
	if timedOut && stalledPeer == currentPeer {
		sc.pendingCompletionPeer = ""
		return sc.clearNoProgressSyncPeer(currentPeer, progressAge)
	}

	if sc.pendingCompletionPeer == currentPeer {
		// A completion window is armed for this holder: a catchup just finished,
		// but only HandleCatchupSuccess can say whose. Hold the fallback release
		// off while the report is in flight, bounded so a report that never
		// arrives (a lost RPC, or an older blockvalidation that does not flag
		// completed catchups) cannot suppress the release indefinitely.
		if now.Sub(sc.pendingCompletionSince) > pendingCompletionExpiry {
			sc.pendingCompletionPeer = ""
		}
		return false
	}

	// No completion window armed. Fallback release: several completions emit no
	// signal at all — a trigger rejected by block validation's single-flight
	// guard, or catchup's already-synced short-circuits (doCatchup returns nil
	// without reporting success when the header fetch yields no headers, or
	// when filtering leaves none and the target block is already known
	// locally). At steady-state block spacing that makes this release an
	// ordinary outcome, not an escape hatch: without it a finished sync would
	// pin the slot (and the fast monitor tick) until the no-progress deadline.
	// A holder that is level or behind by validated work AND has gone the
	// preemption guard (half the no-progress timeout) without delivering a
	// validated block is quietly released: no completion verdict is fabricated
	// (this is an inferred completion, so no resetBackoff / probe-budget
	// refill — de-escalation is reserved for the authoritative report) and no
	// sync attempt is recorded against the peer (unlike the no-progress
	// eviction, it did nothing wrong). Keying on progress age rather than
	// claim age keeps a level peer that is actively delivering blocks in the
	// slot, matching evaluateSyncPeer's keep-while-caught-up policy for active
	// peers. Level is tested with chainWorkGreater directly rather than
	// peerAheadByValidatedWork: a peer inside a full-storage penalty window
	// can be ahead by raw chainwork yet read as "not ahead" through the
	// penalty demotion, and such a peer (credited header work it failed to
	// back with a block body) has not finished anything — leave it to the
	// no-progress deadline, which also benches it.
	if localWorkOK && peerHasValidatedWork(peerInfo) &&
		!chainWorkGreater(peerInfo.ValidatedChainWork, localChainWork) &&
		progressAge > sc.preemptionProgressGuard() {
		sc.logger.Infof("[SyncCoordinator] Releasing sync slot held by %s; level by validated work with no delivery for %v",
			currentPeer, progressAge.Round(time.Second))
		sc.clearSyncPeerIfCurrent("")
		_ = sc.triggerSyncLocked()
		return true
	}
	return false
}

// settleSyncCompletion applies the verdict for a catchup that block validation
// reported as complete: still ahead by validated work means there is more chain
// to fetch (clear and re-select — the header fetch legitimately truncates at
// its accumulated cap on a node far behind, so this is a designed outcome, not
// a failure), level or behind means the sync succeeded (reset backoff, clear
// and re-select). Only HandleCatchupSuccess calls this: the FSM edge cannot
// attribute a completion to a peer, so it never issues verdicts. It requires
// decisionMu to be held by the caller.
func (sc *SyncCoordinator) settleSyncCompletion(currentPeer string, peerInfo *blockchain.PeerInfo, localChainWork []byte) bool {
	if peerAheadByValidatedWork(peerInfo, localChainWork) {
		sc.logger.Infof("[SyncCoordinator] Catchup with peer %s completed but peer is still ahead by validated work; re-selecting",
			currentPeer)
		sc.clearSyncPeerIfCurrent("")
		_ = sc.triggerSyncLocked()
		return true
	}
	// We've caught up or surpassed the peer, this is success not failure
	sc.logger.Infof("[SyncCoordinator] Sync completed successfully with peer %s by validated work", currentPeer)
	sc.resetBackoff()
	sc.clearSyncPeerIfCurrent("")
	_ = sc.triggerSyncLocked()
	return true
}

// HandleCatchupSuccess handles block validation reporting a completed catchup
// for peerID (canonical libp2p ID string); catchupDuration is how long that
// catchup ran (zero when unknown). It is the ONLY path that settles a completed
// sync with a verdict: unlike the FSM completion edge, the report names the
// peer and carries the catchup duration, so the verdict cannot be misattributed
// after a slot handover. It also covers catchups whose FSM excursion the
// monitor tick never observes and catchups completing while the node is
// resident in CATCHINGBLOCKS.
func (sc *SyncCoordinator) HandleCatchupSuccess(peerID string, catchupDuration time.Duration) {
	select {
	case <-sc.stopCh:
		// Best-effort late signal during shutdown; dropping it is safe and keeps
		// this goroutine from re-triggering selection while Stop tears down.
		return
	default:
	}

	sc.decisionMu.Lock()
	defer sc.decisionMu.Unlock()

	sc.mu.RLock()
	currentPeer := sc.currentSyncPeer
	syncStart := sc.syncStartTime
	sc.mu.RUnlock()
	if currentPeer == "" || currentPeer != peerID {
		return
	}
	if catchupDuration > 0 && syncStart.After(time.Now().Add(-catchupDuration)) {
		// The completed catchup started before this slot was claimed, so its
		// outcome belongs to an earlier claim (the same peer may have been
		// evicted and re-claimed while its catchup kept running), not this one.
		sc.logger.Debugf("[SyncCoordinator] Ignoring stale catchup success for %s; slot was claimed after that catchup started", currentPeer)
		return
	}
	// The report owns this completion: disarm the edge window so it stops
	// holding the fallback release off.
	sc.pendingCompletionPeer = ""

	_, localChainWork, localWorkOK := sc.getLocalTipWorkSafe()
	if localWorkOK {
		sc.resetProbeBudgetIfLocalChainWorkAdvanced(localChainWork)
	}
	peerInfo, exists, err := sc.registryGetPeer(currentPeer)
	if err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] GetPeer %s failed: %v", currentPeer, err)
		return
	}
	if !exists {
		sc.logger.Infof("[SyncCoordinator] Sync peer %s no longer in registry, clearing", currentPeer)
		sc.clearSyncPeerIfCurrent("")
		_ = sc.triggerSyncLocked()
		return
	}
	if !localWorkOK || !peerHasValidatedWork(peerInfo) {
		// Without validated chainwork there is no verdict to apply; the periodic
		// evaluation and the no-progress deadline still police the slot.
		sc.logger.Debugf("[SyncCoordinator] Deferring catchup-success evaluation for %s until validated chainwork is available", currentPeer)
		return
	}
	sc.settleSyncCompletion(currentPeer, peerInfo, localChainWork)
}

// handleRunningState handles the FSM RUNNING state logic.
// It requires decisionMu to be held by the caller.
func (sc *SyncCoordinator) handleRunningState() {
	localHeight := sc.getLocalHeightSafe()

	sc.mu.RLock()
	currentSyncPeer := sc.currentSyncPeer
	sc.mu.RUnlock()

	if err := sc.selectAndActivateNewPeer(localHeight, currentSyncPeer); err != nil {
		sc.logger.Warnf("[SyncCoordinator] selectAndActivateNewPeer failed: %v", err)
	}
}

// getLocalHeightSafe safely gets the local blockchain height. The callback
// performs a blockchain RPC, so it gets a bounded per-call context: without
// it, a hung blockchain service would wedge the monitor loops through this
// path (reached on every tick via isCaughtUp) despite every direct RPC being
// bounded, and Stop's cancellation could not release it.
func (sc *SyncCoordinator) getLocalHeightSafe() uint32 {
	if sc.getLocalHeight != nil {
		ctx, cancel := sc.boundedRPCContext()
		defer cancel()
		return sc.getLocalHeight(ctx)
	}
	return 0
}

// selectAndActivateNewPeer selects a new sync peer and activates it.
// oldPeer is the previously selected peer's canonical libp2p ID string (or empty).
// It requires decisionMu to be held by the caller so the select -> claim ->
// send-to-Kafka sequence runs as one serialised decision.
func (sc *SyncCoordinator) selectAndActivateNewPeer(localHeight uint32, oldPeer string) error {
	if oldPeer != "" {
		sc.logger.Debugf("[SyncCoordinator] Sync peer %s already active; skipping new activation", oldPeer)
		return nil
	}
	sc.refreshProbeBudgetFromLocalTip()
	tipHeight, localChainWork, localWorkOK := sc.getLocalTipWorkSafe()
	if localWorkOK {
		localHeight = tipHeight
	}

	// Get all peers
	peers := sc.listAllPeers()

	// Filter eligible peers
	eligiblePeers := sc.filterEligiblePeersWithTip(peers, oldPeer, localHeight, localChainWork, localWorkOK)
	if sc.settings != nil && sc.settings.P2P.ForceSyncPeer != "" {
		eligiblePeers = peers
	}

	if len(eligiblePeers) == 0 {
		// No eligible peers - either we're caught up or all peers are filtered
		// (banned, malicious, low reputation, etc.)
		sc.logger.Infof("[SyncCoordinator] No eligible peers found at height %d", localHeight)
		// Enter backoff to prevent busy loop
		sc.enterBackoffMode()
		return nil
	}

	// Select from eligible peers
	// oldPeer is always empty here (the guard above returns early otherwise), so
	// there is no incumbent to keep or rotate off.
	newSyncPeer := sc.selectSyncPeerFromCandidates(eligiblePeers, localHeight, localChainWork, oldPeer, false)
	if newSyncPeer == "" {
		sc.logger.Warnf("[SyncCoordinator] No suitable new sync peer found (different from %s)", oldPeer)
		sc.logCandidateList(eligiblePeers)
		// Enter backoff mode to prevent busy loop when all peers fail selection
		// (e.g., all health checks fail or peers are on cooldown)
		sc.enterBackoffMode()
		return nil
	}

	selectedPeer := findPeerByID(peers, newSyncPeer)
	if selectedPeer == nil {
		sc.logger.Warnf("[SyncCoordinator] Selected sync peer %s no longer exists", newSyncPeer)
		return nil
	}
	// A forced peer (operator override) and a peer that is ahead by locally-validated
	// work are both exempt from the unproven-probe budget: the filter stage already
	// admits them unconditionally, so the claim stage must not re-gate and reject them.
	exemptFromProbeBudget := (sc.settings != nil && sc.settings.P2P.ForceSyncPeer != "") ||
		(localWorkOK && peerAheadByValidatedWork(selectedPeer, localChainWork))
	if !sc.claimSelectedSyncPeer(newSyncPeer, selectedPeer, time.Now(), exemptFromProbeBudget) {
		if sc.currentSyncPeerLocked() == "" {
			sc.logger.Warnf("[SyncCoordinator] Unproven sync probe budget exhausted before activating %s", newSyncPeer)
			sc.enterBackoffMode()
		} else {
			sc.logger.Debugf("[SyncCoordinator] Sync peer already claimed before activating %s", newSyncPeer)
		}
		return nil
	}
	if err := sc.registryRecordSyncAttempt(newSyncPeer); err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] RecordSyncAttempt failed for %s: %v", newSyncPeer, err)
	}

	deferred, err := sc.sendSyncMessage(newSyncPeer)
	if err != nil {
		sc.logger.Errorf("[SyncCoordinator] Failed to trigger sync: %v", err)
		return err
	}
	if !deferred {
		sc.logger.Infof("[SyncCoordinator] Triggered sync with peer %s via Kafka", newSyncPeer)
	}
	return nil
}

func (sc *SyncCoordinator) filterEligiblePeersWithTip(peers []*blockchain.PeerInfo, oldPeer string, localHeight uint32, localChainWork []byte, localWorkOK bool) []*blockchain.PeerInfo {
	validatedPeers := make([]*blockchain.PeerInfo, 0, len(peers))
	for _, p := range peers {
		if p.ID == oldPeer || !sc.isViableSyncCandidate(p) {
			if p.ID == oldPeer {
				sc.logger.Debugf("[SyncCoordinator] Skipping old peer %s", p.ID)
			}
			continue
		}
		if localWorkOK && peerAheadByValidatedWork(p, localChainWork) {
			validatedPeers = append(validatedPeers, peerForSelector(p, localHeight))
		}
	}
	if len(validatedPeers) > 0 {
		return validatedPeers
	}

	if !sc.hasUnprovenProbeBudget() {
		return nil
	}

	eligiblePeers := make([]*blockchain.PeerInfo, 0, len(peers))
	for _, p := range peers {
		if p.ID == oldPeer {
			continue
		}
		if sc.peerEligibleForAdvertisedProbe(p, localHeight) {
			eligiblePeers = append(eligiblePeers, p)
		}
	}
	return eligiblePeers
}

func (sc *SyncCoordinator) claimSelectedSyncPeer(newSyncPeer string, peerInfo *blockchain.PeerInfo, now time.Time, exemptFromProbeBudget bool) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if sc.currentSyncPeer != "" {
		return false
	}
	if !exemptFromProbeBudget && sc.isUnprovenProbeCandidate(peerInfo, now) {
		if sc.unprovenProbeBudgetRemaining <= 0 {
			return false
		}
		sc.unprovenProbeBudgetRemaining--
	}
	sc.currentSyncPeer = newSyncPeer
	sc.syncStartTime = now
	sc.lastSyncProgressTime = now
	if peerInfo != nil {
		sc.lastSyncPeerBlocksReceived = peerInfo.BlocksReceived
	} else {
		sc.lastSyncPeerBlocksReceived = 0
	}
	sc.lastSyncTrigger = now
	return true
}

func findPeerByID(peers []*blockchain.PeerInfo, id string) *blockchain.PeerInfo {
	for _, p := range peers {
		if p.ID == id {
			return p
		}
	}
	return nil
}

func peerForSelector(p *blockchain.PeerInfo, localHeight uint32) *blockchain.PeerInfo {
	if p.Height > localHeight {
		return p
	}
	candidate := *p
	if localHeight < ^uint32(0) {
		candidate.Height = localHeight + 1
	}
	return &candidate
}

// logPeerList logs the list of peers for debugging
func (sc *SyncCoordinator) logPeerList(peers []*blockchain.PeerInfo) {
	for _, p := range peers {
		sc.logger.Infof("[SyncCoordinator] Peer: %s (url=%s, height=%d, banScore=%d)",
			p.ID, p.DataHubURL, p.Height, p.BanScore)
	}
}

// logCandidateList logs the list of candidate peers that were skipped
func (sc *SyncCoordinator) logCandidateList(candidates []*blockchain.PeerInfo) {
	for _, p := range candidates {
		// Include more details about why peer might be skipped
		lastAttemptStr := "never"
		if !p.LastSyncAttempt.IsZero() {
			lastAttemptStr = fmt.Sprintf("%v ago", time.Since(p.LastSyncAttempt).Round(time.Second))
		}
		sc.logger.Infof("[SyncCoordinator] Candidate skipped: %s (height=%d, reputation=%.1f, lastAttempt=%s, url=%s)",
			p.ID, p.Height, p.ReputationScore, lastAttemptStr, p.DataHubURL)
	}
}

// periodicEvaluation periodically evaluates sync performance
func (sc *SyncCoordinator) periodicEvaluation(ctx context.Context) {
	defer sc.wg.Done()

	interval := sc.settings.P2P.SyncCoordinatorPeriodicEvaluationInterval
	if interval <= 0 {
		sc.logger.Warnf("[SyncCoordinator] Invalid periodic evaluation interval %v, using default 30s", interval)
		interval = 30 * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-sc.stopCh:
			return
		case <-ticker.C:
			sc.evaluateSyncPeer()
		}
	}
}

// evaluateSyncPeer evaluates current sync peer performance. It holds decisionMu
// for the whole evaluation so its clear/re-trigger/preempt outcomes cannot
// interleave with other sync decisions.
func (sc *SyncCoordinator) evaluateSyncPeer() {
	sc.decisionMu.Lock()
	defer sc.decisionMu.Unlock()

	now := time.Now()
	sc.mu.RLock()
	currentPeer := sc.currentSyncPeer
	sc.mu.RUnlock()

	if currentPeer == "" {
		return
	}

	// Get peer info
	peerInfo, exists, err := sc.registryGetPeer(currentPeer)
	if err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] GetPeer %s failed: %v", currentPeer, err)
		return
	}
	if !exists {
		sc.logger.Warnf("[SyncCoordinator] Sync peer %s no longer exists", currentPeer)
		sc.clearSyncPeerIfCurrent("")
		_ = sc.triggerSyncLocked()
		return
	}

	// Check if peer has low reputation
	if peerInfo.ReputationScore < blockchain.MinUsablePeerReputation {
		sc.logger.Warnf("[SyncCoordinator] Sync peer %s has low reputation (%.2f)", currentPeer, peerInfo.ReputationScore)
		sc.clearSyncPeerIfCurrent("")
		_ = sc.triggerSyncLocked()
		return
	}

	_, localChainWork, localWorkOK := sc.getLocalTipWorkSafe()
	if localWorkOK {
		sc.resetProbeBudgetIfLocalChainWorkAdvanced(localChainWork)
	}
	sc.recordSyncPeerBlockProgress(currentPeer, peerInfo.BlocksReceived, now)
	stalledPeer, progressAge, timedOut := sc.syncPeerNoProgressTimedOut(now)
	if timedOut && stalledPeer == currentPeer {
		sc.clearNoProgressSyncPeer(currentPeer, progressAge)
		return
	}

	// Check if we've caught up
	if !localWorkOK || !peerHasValidatedWork(peerInfo) {
		sc.logger.Debugf("[SyncCoordinator] Skipping caught-up evaluation for %s until validated chainwork is available", currentPeer)
		return
	}
	if !peerAheadByValidatedWork(peerInfo, localChainWork) {
		sc.logger.Infof("[SyncCoordinator] Caught up to sync peer %s by validated work", currentPeer)
		// Don't clear peer yet, but look for better peer.
		// The incumbent has not failed — we simply caught up to it — so it is not
		// excluded. It is also not ahead of the local tip by validated work, so
		// filterEligiblePeersWithTip drops it whenever a validated peer is ahead; a
		// switch here therefore means a peer with work to offer exists, not that a
		// near-equal peer displaced a healthy incumbent. With no such peer the call
		// returns "" and the incumbent stays.
		if betterPeer := sc.selectNewSyncPeer(false); betterPeer != currentPeer && betterPeer != "" {
			sc.logger.Infof("[SyncCoordinator] Found better sync peer %s", betterPeer)
			sc.clearSyncPeerIfCurrent("")
			_ = sc.triggerSyncLocked()
		}
		return
	}

	// The peer is still ahead by validated work but not timed out. Opportunistically
	// preempt it toward a strictly-higher-work peer so a top-ranked peer that drips
	// just enough validated blocks to dodge the no-progress deadline cannot hold the
	// slot and starve faster honest peers. Guards:
	//   - progressAge must exceed preemptionProgressGuard() (a fraction of the
	//     no-progress timeout), so a peer actively delivering a large block — which
	//     records no validated progress until the body lands — is not evicted early;
	//   - the candidate must have strictly greater validated work than the incumbent
	//     (not merely greater than local); the comparison is a strict zero-margin ">",
	//     which is inherently non-thrashing since equal work never preempts.
	// Residual (by design): a sole top-work slow-dripper — one with no higher-work
	// rival to preempt it — is not caught here and is evicted only by the hard
	// no-progress timeout (syncPeerNoProgressTimedOut).
	if progressAge <= sc.preemptionProgressGuard() {
		return
	}
	// The incumbent has gone longer than preemptionProgressGuard() without
	// delivering a validated block: that is an actual failure signal, so it is
	// excluded from the candidate set and this call returns a real replacement
	// rather than the (sticky) incumbent.
	candidate := sc.selectNewSyncPeer(true)
	if candidate == "" || candidate == currentPeer {
		return
	}
	candInfo, exists, err := sc.registryGetPeer(candidate)
	if err != nil || !exists {
		return
	}
	if chainWorkGreater(candInfo.ValidatedChainWork, peerInfo.ValidatedChainWork) {
		// Activate the chosen candidate atomically rather than clear-then-reselect. A
		// clear followed by TriggerSync re-runs selection with oldPeer="", so the
		// proven-first sort would re-pin the stalled incumbent and reset its progress
		// clock, defeating eviction; the atomic swap moves the slot to the candidate we
		// already picked and never leaves the node peerless if state moved on under us.
		if !sc.preemptSyncPeer(currentPeer, candidate, candInfo, now) {
			return
		}
		sc.logger.Infof("[SyncCoordinator] Preempted sync peer %s for higher-work peer %s after %v without validated progress",
			currentPeer, candidate, progressAge.Round(time.Second))
		// Bench the incumbent on the sync-attempt cooldown (mirrors clearNoProgressSyncPeer)
		// so it is not immediately reselected if the candidate later clears; then record
		// the candidate's attempt exactly as the normal activation path does.
		if err := sc.registryRecordSyncAttempt(currentPeer); err != nil {
			sc.warnfUnlessStopping("[SyncCoordinator] RecordSyncAttempt failed for benched peer %s: %v", currentPeer, err)
		}
		if err := sc.registryRecordSyncAttempt(candidate); err != nil {
			sc.warnfUnlessStopping("[SyncCoordinator] RecordSyncAttempt failed for %s: %v", candidate, err)
		}
		if _, err := sc.sendSyncMessage(candidate); err != nil {
			sc.logger.Errorf("[SyncCoordinator] Failed to trigger preemptive sync: %v", err)
		}
	}
}

// preemptSyncPeer atomically moves the sync slot from the stalled incumbent to the
// already-chosen higher-work candidate. It returns false (leaving the incumbent in
// place) if the slot moved on under us, so preemption never leaves the node peerless.
// The candidate has strictly greater validated work than the incumbent, which is
// itself ahead of local by validated work, so the candidate is validated-ahead and is
// not an unproven probe (no budget charge — see peerAheadByValidatedWork). The
// incumbent's progress clock is not touched: the slot moves to the new peer, whose
// clock starts fresh here.
func (sc *SyncCoordinator) preemptSyncPeer(incumbent, candidate string, candInfo *blockchain.PeerInfo, now time.Time) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if sc.currentSyncPeer != incumbent {
		return false
	}
	sc.currentSyncPeer = candidate
	sc.syncStartTime = now
	sc.lastSyncProgressTime = now
	if candInfo != nil {
		sc.lastSyncPeerBlocksReceived = candInfo.BlocksReceived
	} else {
		sc.lastSyncPeerBlocksReceived = 0
	}
	sc.lastSyncTrigger = now
	return true
}

// UpdatePeerInfo updates peer information in the centralized registry.
func (sc *SyncCoordinator) UpdatePeerInfo(peerID peer.ID, height uint32, blockHash *chainhash.Hash, dataHubURL string) {
	info := &blockchain.PeerInfo{
		ID:               peerID.String(),
		TransportType:    blockchain_api.TransportType_TRANSPORT_HTTP,
		TransportTypeSet: true,
		Height:           height,
		BlockHash:        blockHash,
		DataHubURL:       dataHubURL,
	}
	if err := sc.registryRegisterPeer(info); err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] RegisterPeer %s failed: %v", info.ID, err)
	}
}

// UpdateBanStatus is a legacy entrypoint preserved for callers that previously
// re-synced ban state from the local BanManager into the registry. The
// blockchain-side AddBanScore now writes BanScore/IsBanned atomically, so this
// only needs to react to a peer becoming the sync target.
func (sc *SyncCoordinator) UpdateBanStatus(peerID peer.ID) {
	idStr := peerID.String()

	banned, err := sc.registryIsPeerBanned(idStr)
	if err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] IsPeerBanned %s failed: %v", idStr, err)
		return
	}

	if !banned {
		return
	}

	// Check-clear-retrigger as one serialised decision so the clear cannot evict
	// a different peer activated by a concurrent trigger.
	sc.decisionMu.Lock()
	defer sc.decisionMu.Unlock()

	if sc.clearSyncPeerIfCurrent(idStr) {
		sc.logger.Warnf("[SyncCoordinator] Sync peer %s got banned", idStr)
		_ = sc.triggerSyncLocked()
	}
}

// checkAndClearExpiredBackoff checks if we're currently in a backoff period.
// If the backoff has expired, it clears the backoff state and increases the multiplier
// for the next time we exhaust all peers. Returns true if still in backoff.
func (sc *SyncCoordinator) checkAndClearExpiredBackoff() bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if !sc.allPeersAttempted {
		return false // Not in backoff if we haven't tried all peers
	}

	// Calculate backoff duration based on current multiplier
	backoffDuration := time.Duration(sc.backoffMultiplier) * fastMonitorInterval
	timeSinceLastAttempt := time.Since(sc.lastAllPeersAttemptTime)

	if timeSinceLastAttempt < backoffDuration {
		remainingTime := backoffDuration - timeSinceLastAttempt
		sc.logger.Infof("[SyncCoordinator] In backoff period, %v remaining (multiplier: %dx)",
			remainingTime.Round(time.Second), sc.backoffMultiplier)
		return true
	}

	// Backoff period expired; clear backoff state and increase multiplier for next time.
	sc.allPeersAttempted = false
	sc.unprovenProbeBudgetRemaining = maxUnprovenProbeBudget(sc.settings)
	if sc.backoffMultiplier < sc.maxBackoffMultiplier {
		sc.backoffMultiplier *= 2
	}

	return false
}

// resetBackoff resets the backoff state when sync succeeds. The reset is
// unconditional: on the monitor path success arrives with allPeersAttempted ==
// false, because checkAndClearExpiredBackoff clears the flag (and doubles the
// multiplier) when the window expires, before any selection can run. Gating
// the multiplier reset on the flag therefore left it effectively dead, so the
// multiplier could only ever ratchet up to the cap.
func (sc *SyncCoordinator) resetBackoff() {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if sc.allPeersAttempted || sc.backoffMultiplier > 1 {
		sc.logger.Infof("[SyncCoordinator] Resetting backoff state after successful sync (multiplier was %dx)", sc.backoffMultiplier)
	}
	sc.allPeersAttempted = false
	sc.backoffMultiplier = 1
	sc.lastAllPeersAttemptTime = time.Time{}
	sc.unprovenProbeBudgetRemaining = maxUnprovenProbeBudget(sc.settings)
}

// enterBackoffMode marks that all peers have been attempted.
// We enter a backoff period to avoid hammering peers when no eligible peer can be selected.
// We also clear sync attempts so that once backoff expires, peers can be retried immediately.
func (sc *SyncCoordinator) enterBackoffMode() {
	sc.mu.Lock()
	if sc.allPeersAttempted {
		sc.mu.Unlock()
		return
	}

	sc.allPeersAttempted = true
	sc.lastAllPeersAttemptTime = time.Now()

	// Capture for logging while holding the lock
	backoffDuration := time.Duration(sc.backoffMultiplier) * fastMonitorInterval
	currentMultiplier := sc.backoffMultiplier

	sc.mu.Unlock()

	peersCleared, err := sc.registryClearAllSyncAttempts()
	if err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] ClearAllSyncAttempts failed: %v", err)
	}
	sc.logger.Warnf("[SyncCoordinator] All eligible peers attempted, entering backoff for %v (multiplier: %dx). Cleared sync attempts for %d peers.",
		backoffDuration, currentMultiplier, peersCleared)
}

// checkAllPeersAttempted checks if all eligible peers have been attempted recently
func (sc *SyncCoordinator) checkAllPeersAttempted() {
	// Get all peers and check how many were attempted recently
	peers := sc.listAllPeers()
	localHeight, localChainWork, localWorkOK := sc.getLocalTipWorkSafe()
	probeBudgetAvailable := sc.hasUnprovenProbeBudget()

	eligibleCount := 0
	recentlyAttemptedCount := 0
	syncAttemptCooldown := 1 * time.Minute // Don't retry a peer for at least 1 minute

	for _, p := range peers {
		if !sc.isViableSyncCandidate(p) {
			continue
		}
		eligibleByValidatedWork := localWorkOK && peerAheadByValidatedWork(p, localChainWork)
		eligibleByAdvertisedProbe := probeBudgetAvailable && sc.peerEligibleForAdvertisedProbe(p, localHeight)
		if eligibleByValidatedWork || eligibleByAdvertisedProbe {
			eligibleCount++

			// Check if attempted recently
			if !p.LastSyncAttempt.IsZero() &&
				time.Since(p.LastSyncAttempt) < syncAttemptCooldown {
				recentlyAttemptedCount++
			}
		}
	}

	// If all eligible peers were attempted recently, enter backoff
	if eligibleCount > 0 && eligibleCount == recentlyAttemptedCount {
		sc.logger.Warnf("[SyncCoordinator] All %d eligible peers have been attempted recently",
			eligibleCount)
		sc.enterBackoffMode()
	}
}

// considerReputationRecoveryThrottled rate-limits considerReputationRecovery to
// reputationRecoveryMinInterval. Before the FSM completion-edge latch,
// handleFSMTransition short-circuited checkFSMState on most slot-held RUNNING
// ticks, so recovery ran sporadically; with the latch those ticks fall through,
// and an unthrottled call would issue a ReconsiderBadPeers RPC every 2s.
// Recovery cooldowns are minutes, so sampling every 30s loses nothing. It
// requires decisionMu to be held by the caller (checkFSMState is the only
// caller; lastReputationRecovery is guarded by decisionMu).
func (sc *SyncCoordinator) considerReputationRecoveryThrottled() {
	now := time.Now()
	if !sc.lastReputationRecovery.IsZero() && now.Sub(sc.lastReputationRecovery) < reputationRecoveryMinInterval {
		return
	}
	sc.lastReputationRecovery = now
	sc.considerReputationRecovery()
}

// considerReputationRecovery checks if any bad peers should have their reputation reset
func (sc *SyncCoordinator) considerReputationRecovery() {
	sc.mu.RLock()
	backoffMultiplier := sc.backoffMultiplier
	sc.mu.RUnlock()

	// Calculate cooldown based on how many times we've been in backoff
	baseCooldown := 5 * time.Minute
	if backoffMultiplier > 1 {
		// Exponentially increase cooldown if we've been in backoff multiple times
		cooldownMultiplier := backoffMultiplier / 2
		if cooldownMultiplier < 1 {
			cooldownMultiplier = 1
		}
		baseCooldown *= time.Duration(cooldownMultiplier)
	}

	peersRecovered, err := sc.registryReconsiderBadPeers(baseCooldown)
	if err != nil {
		sc.warnfUnlessStopping("[SyncCoordinator] ReconsiderBadPeers failed: %v", err)
		return
	}
	if peersRecovered > 0 {
		sc.logger.Infof("[SyncCoordinator] Recovered reputation for %d peers after %v cooldown",
			peersRecovered, baseCooldown)
		// Reset backoff since we have new peers to try
		sc.resetBackoff()
	}
}

// sendSyncTriggerToKafka sends a sync trigger message to Kafka.
// syncPeer is the canonical libp2p ID string and dataHubURL is the URL the
// caller read from the same registry lookup as bestHash, so hash and URL always
// come from one read. It returns true only when the
// trigger was dropped because the producer is backlogged, the one outcome a
// later retry can fix. Every caller holds decisionMu, so the send is
// non-blocking: a blocking Publish against a dead broker would park the lock
// and with it every other sync decision.
func (sc *SyncCoordinator) sendSyncTriggerToKafka(syncPeer, bestHash, dataHubURL string) (backlogged bool) {
	if sc.blocksKafkaProducerClient == nil || bestHash == "" {
		return false
	}

	// Enforce the operator blacklist on the URL read from the registry: it may
	// have been stored before its host was blacklisted (the incumbent sync peer
	// is not re-selected on every trigger) or belong to a forced sync peer,
	// which bypasses selection eligibility. Deny wins - block validation must
	// never be pointed at a blacklisted host.
	if dataHubURL != "" && sc.settings != nil && isBaseURLBlacklisted(dataHubURL, sc.settings.SubtreeValidation.BlacklistedBaseURLs) {
		sc.logger.Warnf("[sendSyncTriggerToKafka] not sending sync trigger for peer %s: DataHubURL %s is blacklisted", syncPeer, dataHubURL)
		return false
	}

	sc.logger.Infof("[sendSyncTriggerToKafka] Sending sync trigger with primary URL %s from peer %s", dataHubURL, syncPeer)

	msg := &kafkamessage.KafkaBlockTopicMessage{
		Hash:   bestHash,
		URL:    dataHubURL,
		PeerId: syncPeer,
	}

	value, err := proto.Marshal(msg)
	if err != nil {
		sc.logger.Errorf("[sendSyncTriggerToKafka] error marshaling sync peer's best block: %v", err)
		return false
	}

	if !sc.blocksKafkaProducerClient.TryPublish(&kafka.Message{
		Key:   []byte(bestHash),
		Value: value,
	}) {
		return true
	}
	sc.logger.Infof("[sendSyncTriggerToKafka] Sent sync trigger to Kafka for block %s from peer %s", bestHash, syncPeer)
	return false
}

// sendSyncMessage sends a sync message to a specific peer (canonical libp2p ID string).
// It requires decisionMu to be held. deferred is true only when the blocks
// producer was backlogged; the trigger is then remembered in deferredTriggerPeer
// and retried by retryDeferredSyncTrigger, so the claim on the peer stands and is
// not charged a second sync attempt. deferred is false both when the trigger was
// handed to the producer and when sendSyncTriggerToKafka dropped it for good (no
// producer, a blacklisted DataHub URL or a marshal error), so false does not mean
// the trigger was sent.
func (sc *SyncCoordinator) sendSyncMessage(peerID string) (deferred bool, err error) {
	sc.logger.Infof("[sendSyncMessage] Preparing to send sync message to peer %s", peerID)

	peerInfo, exists, err := sc.registryGetPeer(peerID)
	if err != nil {
		sc.logger.Errorf("[sendSyncMessage] GetPeer %s failed: %v", peerID, err)
		return false, errors.NewServiceError(fmt.Sprintf("get peer %s: %v", peerID, err))
	}
	if !exists {
		sc.logger.Errorf("[sendSyncMessage] Peer %s not found in registry", peerID)
		return false, errors.NewServiceError(fmt.Sprintf("peer %s not found in registry", peerID))
	}

	bestHash := ""
	switch {
	case peerInfo.BlockHash != nil:
		bestHash = peerInfo.BlockHash.String()
		sc.logger.Infof("[sendSyncMessage] Found block hash %s for peer %s", bestHash, peerID)
	case peerInfo.ValidatedBlockHash != nil:
		bestHash = peerInfo.ValidatedBlockHash.String()
		sc.logger.Infof("[sendSyncMessage] No advertised block hash for peer %s, using validated block hash %s", peerID, bestHash)
	default:
		sc.logger.Warnf("[sendSyncMessage] No block hash found in registry for peer %s", peerID)
	}

	if bestHash != "" {
		sc.logger.Infof("[sendSyncMessage] Sending sync trigger to Kafka for peer %s with hash %s", peerID, bestHash)
		if sc.sendSyncTriggerToKafka(peerID, bestHash, peerInfo.DataHubURL) {
			if sc.deferredTriggerPeer != peerID {
				sc.logger.Warnf("[sendSyncMessage] Kafka blocks producer backlogged, deferring sync trigger for peer %s; retrying each FSM tick", peerID)
			}
			sc.deferredTriggerPeer = peerID
			return true, nil
		}
		sc.deferredTriggerPeer = ""
		return false, nil
	}
	sc.logger.Errorf("[sendSyncMessage] Cannot send sync - no best block hash available for peer %s", peerID)
	return false, errors.NewServiceError(fmt.Sprintf("no block hash available for peer %s", peerID))
}

// retryDeferredSyncTrigger re-sends a sync trigger that a backlogged producer
// dropped, while the peer it was built for still holds the slot. The message is
// rebuilt from the registry, so the blacklist check runs again and the hash is
// the peer's current one. A failed registry lookup keeps the trigger deferred:
// nothing else re-sends it while the peer holds the slot, so clearing it on a
// transient error would leave that peer claimed with no trigger ever sent. Only
// the slot moving on, a send, or a permanent drop ends the deferral. It
// requires decisionMu to be held.
func (sc *SyncCoordinator) retryDeferredSyncTrigger() {
	peerID := sc.deferredTriggerPeer
	if peerID == "" {
		return
	}
	if sc.currentSyncPeerLocked() != peerID {
		sc.deferredTriggerPeer = ""
		return
	}
	deferred, err := sc.sendSyncMessage(peerID)
	if err != nil {
		return
	}
	if !deferred {
		sc.logger.Infof("[SyncCoordinator] Stopped deferring sync trigger for peer %s: the producer took it or sendSyncTriggerToKafka dropped it", peerID)
	}
}
