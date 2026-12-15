package blockvalidation

import (
	"context"
	"strings"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/p2p"
	"github.com/jellydator/ttlcache/v3"
)

const (
	catchupFailureKindGeneric         = "generic"
	catchupFailureKindBlockIncomplete = "block_incomplete"

	// LegacyPeerIDPrefix marks a peerID as originating from the legacy netsync path, rather than a
	// libp2p peer ID. The prefix guarantees the value can never collide with or be mistaken for a
	// real libp2p peer ID anywhere downstream (logs, caches, metrics), and it is what the
	// isLegacyPeerID gates below match on to keep such a value out of this service's ban-scoring
	// and malicious-check paths (bitcoin-sv/teranode#4692).
	//
	// Note the prefix does NOT mean "absent from the centralized peer registry": a legacy peer has a
	// real registry entry, created and reaped under a byte-identical prefix by
	// services/legacy/peer_registry_sync.go. See isLegacyPeerID for the reason the gates exist
	// anyway.
	//
	// Exported deliberately: the value that has to match it is BUILT in another package
	// (services/legacy/netsync/handle_block.go), so a second literal there could drift from this one
	// silently and put legacy TCP addresses straight back into the centralized registry. The
	// producer imports this const, so the two sides cannot be separated. services/legacy/netsync
	// already imports this package; nothing here imports services/legacy, so there is no cycle.
	LegacyPeerIDPrefix = "legacy:"

	// peerMaliciousCacheTTL bounds how stale a cached IsPeerMalicious verdict
	// may be served. Long enough to shed the per-message RPC fan-out under an
	// announcement flood, short enough that a freshly banned peer is refused
	// within seconds.
	peerMaliciousCacheTTL = 5 * time.Second

	// announcedBlockRateLimitAllowance is how many 429s a peer's /block/:hash may answer within
	// announcedBlockRateLimitWindow before a 429 on an announced-block fetch is charged like any
	// other failure. See reportAnnouncedBlockFetchFailure.
	announcedBlockRateLimitAllowance = 3
	announcedBlockRateLimitWindow    = 10 * time.Minute

	// announcedBlockRateLimitMaxTracked bounds the per-peer 429 counters, so a stream of distinct
	// peer IDs cannot grow the cache without limit.
	announcedBlockRateLimitMaxTracked = 10_000
)

// newAnnouncedBlockRateLimitCache builds the per-peer 429 counter used by
// spendAnnouncedBlockRateLimitAllowance. The window is fixed from the first 429: reads never extend
// it, so a peer's allowance comes back once the window lapses.
func newAnnouncedBlockRateLimitCache() *ttlcache.Cache[string, int] {
	return ttlcache.New[string, int](
		ttlcache.WithTTL[string, int](announcedBlockRateLimitWindow),
		ttlcache.WithDisableTouchOnHit[string, int](),
		ttlcache.WithCapacity[string, int](announcedBlockRateLimitMaxTracked),
	)
}

// spendAnnouncedBlockRateLimitAllowance records one 429 from peerID's /block/:hash and reports
// whether the peer is now past its allowance, meaning the 429 must be charged. Without the cache
// (Server literals in tests) every 429 is charged: failing closed costs an honest peer at most
// some reputation, while failing open makes 429 a free pass.
//
// The allowance is per peer ID, so a peer minting fresh IDs gets a fresh allowance each time. That
// costs it a new libp2p identity per few 429s, and each ID is still charged once past its allowance.
func (u *Server) spendAnnouncedBlockRateLimitAllowance(peerID string) bool {
	if u.announcedBlockRateLimits == nil {
		return true
	}

	u.announcedBlockRateLimitsMu.Lock()
	defer u.announcedBlockRateLimitsMu.Unlock()

	n := 1

	// Preserve the original expiry, as recordPolicyDeclineAttempt does: a Set with a full TTL on
	// every 429 would let a steady trickle keep the window open forever.
	ttl := ttlcache.DefaultTTL
	if item := u.announcedBlockRateLimits.Get(peerID); item != nil {
		n = item.Value() + 1

		if remaining := time.Until(item.ExpiresAt()); remaining > 0 {
			ttl = remaining
		}
	}

	u.announcedBlockRateLimits.Set(peerID, n, ttl)

	return n > announcedBlockRateLimitAllowance
}

// reportAnnouncedBlockFetchFailure charges peerID for a failed fetch of a block it announced, from
// the baseURL it announced. Both blockFound fetch sites use it, so whether a peer pays for a broken
// endpoint does not depend on which of them ran.
//
// Every failure is charged, with two exceptions:
//
//   - The caller's ctx is done. That is this node shutting down, not the peer failing.
//   - A 429 within the peer's allowance. The peer's /block/:hash shares its per-IP rate-limit
//     bucket with the catch-up routes this node's own fan-out drains, so an occasional 429 is our
//     collision. But the announcer chose the baseURL, so a 429 alone proves nothing: past the
//     allowance it is charged, or a peer could answer 429 on purpose and announce for free.
//
// A fetch deadline is charged. The fetch budget is detached from the caller (or derived from a
// ctx checked above), so a deadline means the announcer's endpoint used the whole budget, and
// exempting it would let a peer stall every fetch at no cost.
//
// This differs from isLocalCatchupFault, which exempts every 429 and also ErrServiceError (so a
// 401 or 500). In catch-up this node picked the peer and is hammering it, so 429s there are
// expected and frequent; on this path the peer picked us, and a 401 or 500 is its misconfiguration.
//
// It reports whether the peer was charged.
func (u *Server) reportAnnouncedBlockFetchFailure(ctx context.Context, peerID string, err error) bool {
	if peerID == "" || err == nil || ctx.Err() != nil {
		return false
	}

	if errors.Is(err, errors.ErrServiceRateLimited) && !u.spendAnnouncedBlockRateLimitAllowance(peerID) {
		return false
	}

	if isLocalProcessingFault(err) {
		return false
	}

	u.reportCatchupFailure(ctx, peerID)
	u.reportCatchupError(ctx, peerID, err.Error())

	return true
}

// isLegacyPeerID reports whether peerID was namespaced by the legacy netsync path rather than
// being a real p2p identity.
//
// THE POLICY, stated once here because three sites implement it: a legacy:-prefixed peerID never
// enters a blockvalidation path that ban-scores or malicious-checks through the p2p service; legacy
// fault attribution belongs to the legacy service, because only it can enforce
// (bitcoin-sv/teranode#4692).
//
// The reason is enforceability, NOT invisibility. A legacy peer does have a centralized-registry
// entry: services/legacy/peer_registry_sync.go registers it under a byte-identical "legacy:" prefix
// on its reconcile tick and clears it on disconnect, so the entry is real and dashboard-visible.
// What cannot be done with it is a ban. p2p.Server.onPeerBanned decodes the peerID with
// peer.Decode, which cannot parse "legacy:1.2.3.4:8333"; it logs and returns before touching the
// ban list or disconnecting anything, so a ban recorded against such an id is unenforceable. Worse,
// the invalid-block consumer's hash-keyed reportedInvalidBlocks dedupe would then suppress scoring
// the real p2p announcer of the same hash. It would also add a gRPC round-trip and double-charge
// the peer for one corrupt body.
//
// Legacy misbehaviour is attributed where it IS enforceable, in the legacy peer server: a body the
// pipeline sink refuses as the peer's fault is rejected and its association dropped at the read
// loop, and the host is to be banned when the refusal is one of the three ErrBlockBodyMismatch
// sites and the wire checksum was verified, which the streaming path cannot do yet, so today no
// ban is raised (serverPeer.OnBlockBodyRejected, services/legacy/peer_server.go); a legacy block judged invalid
// at commit drops the delivering association through the park table (netsync
// applyParkDisposition). So the legacy: prefix only has to keep these IDs out of the p2p ban
// machinery. The three sites implementing that are penalizeCorruptBlockPeer, isPeerMalicious and
// kafkaNotifyBlockInvalid's peerID clearing.
func isLegacyPeerID(peerID string) bool {
	return strings.HasPrefix(peerID, LegacyPeerIDPrefix)
}

// reportCatchupAttempt reports a catchup attempt to the P2P service.
// Falls back to local metrics if P2P client is unavailable.
//
// Parameters:
//   - ctx: Context for the gRPC call
//   - peerID: Peer identifier
func (u *Server) reportCatchupAttempt(ctx context.Context, peerID string) {
	if peerID == "" {
		return
	}

	// Report to P2P service if client is available
	if u.p2pClient != nil {
		if err := u.p2pClient.RecordCatchupAttempt(ctx, peerID); err != nil {
			u.logger.Warnf("[peer_metrics] Failed to report catchup attempt to P2P service for peer %s: %v", peerID, err)
			// Fall through to local metrics as backup
		} else {
			return // Successfully reported to P2P service
		}
	}

	// Fallback to local metrics (for backward compatibility or when P2P client unavailable)
	// Note: Local metrics don't track attempts separately, only successes/failures
}

// reportCatchupSuccess reports a successful catchup to the P2P service.
// Falls back to local metrics if P2P client is unavailable.
//
// Parameters:
//   - ctx: Context for the gRPC call
//   - peerID: Peer identifier
//   - duration: Duration of the catchup operation
func (u *Server) reportCatchupSuccess(ctx context.Context, peerID string, duration time.Duration) {
	if peerID == "" {
		return
	}

	durationMs := duration.Milliseconds()

	// Report to P2P service if client is available
	if u.p2pClient != nil {
		if err := u.p2pClient.RecordCatchupSuccess(ctx, peerID, durationMs); err != nil {
			u.logger.Warnf("[peer_metrics] Failed to report catchup success to P2P service for peer %s: %v", peerID, err)
			// Fall through to local metrics as backup
		} else {
			return // Successfully reported to P2P service
		}
	}

	// Fallback: No local metrics needed since we're using P2P service for all peer tracking
}

// reportValidBlockHeaders credits a peer for successfully serving a batch of
// block headers during catchup. This is a generic interaction success
// (reputation and response time) and does NOT count as a completed catchup —
// the catchup-operation outcome is reported separately by doCatchup. Keeping
// this credit prevents a peer that serves headers fine but keeps failing at the
// block-fetch stage from having its reputation collapse to the point where the
// only viable catchup peer is excluded as unhealthy.
func (u *Server) reportValidBlockHeaders(ctx context.Context, peerID string, duration time.Duration) {
	if peerID == "" {
		return
	}

	if u.p2pClient != nil {
		if err := u.p2pClient.ReportValidBlockHeaders(ctx, peerID, duration.Milliseconds()); err != nil {
			u.logger.Warnf("[peer_metrics] Failed to report valid block headers to P2P service for peer %s: %v", peerID, err)
		}
	}
}

// reportCatchupFailure reports a failed catchup to the P2P service.
// Falls back to local metrics if P2P client is unavailable.
//
// Parameters:
//   - ctx: Context for the gRPC call
//   - peerID: Peer identifier
func (u *Server) reportCatchupFailure(ctx context.Context, peerID string) {
	u.reportCatchupFailureWithKind(ctx, peerID, catchupFailureKindGeneric, "")
}

func (u *Server) reportCatchupFailureForError(ctx context.Context, peerID string, err error) {
	// An unbound invalid-transaction verdict is corrupt by class but a consensus rejection on
	// catch-up (see isUnboundTxInvalidVerdict), so it is charged like a consensus-invalid block
	// rather than exempted as a corrupt body (bitcoin-sv/teranode#4844).
	if errors.IsBlockCorrupt(err) && !isUnboundTxInvalidVerdict(err) {
		// releaseCatchupLock already charged this cycle for the corrupt body, once, at the site
		// that classified it. A corrupt verdict is deliberately not "unvalidatable" and is not
		// wrapped as ErrExternal, so it reaches processCatchupChItem's generic tail and would be
		// charged a second time here — re-creating the CatchupFailures > CatchupAttempts skew the
		// other exemptions in this helper exist to prevent (bitcoin-sv/teranode#4692).
		//
		// Only the reputation charge is suppressed. The ReportPeerFailure call that follows in
		// processCatchupChItem is NOT gated: it is the sync-peer rotation signal, not a reputation
		// call, and rotating away from a peer that served a corrupt body is the desired response.
		return
	}

	if errors.Is(err, errors.ErrBlockIncomplete) {
		return
	}

	if isLocalProcessingFault(err) {
		return
	}

	if errors.Is(err, errors.ErrBlockPolicyDeclined) {
		// A local policy decline (excessiveblocksize) is OUR configuration, so no peer may be charged
		// for it (bitcoin-sv/teranode#4692). Exempting HERE rather than only at the terminal branch in
		// processCatchupChItem is what makes that invariant hold on the ALTERNATIVE paths too: the
		// per-(hash, peerID) decline pre-empt and the bad/malicious branch both offer the hash to the
		// best peers via tryAlternativePeersForCatchup, and the generic tail walks the cached
		// alternatives — and on a genuinely over-limit block every one of those candidates declines
		// identically, because the limit is ours and not theirs. Charging each of them would push
		// honest peers toward the reputation floor that GetPeersAtMaxHeight/SelectAlternativePeer
		// filter on, which is the self-isolation this work exists to remove.
		return
	}

	if isLocalPanic(err) {
		// An errgroup goroutine in this catchup panicked (issue 4993), or a validation in this
		// catchup waited in runOncePerBlock on a validation of the same block that panicked on
		// another goroutine (BV-STARTUP-007). The panic is a bug in this node, so
		// no peer may be charged for it. releaseCatchupLock already scored the cycle local_panic.
		// The exemption is here, and not only in processCatchupChItem's isLocalCatchupFault branch,
		// for the reason the policy-decline exemption above gives: tryAlternativePeersForCatchup and
		// the cached-alternatives loop charge each alternative through this helper.
		return
	}

	if catchupFailureAlreadyReported(err) {
		// The layer where the failure occurred (e.g. the header-fetch stage)
		// already recorded it; reporting again would let CatchupFailures exceed
		// CatchupAttempts and double the reputation penalty for one attempt.
		return
	}
	u.reportCatchupFailure(ctx, peerID)
}

// catchupFailureReportedKey is the error-data key that marks an error chain
// whose catchup failure has already been recorded against the peer by the
// layer where it occurred, so upper layers that report failures for propagated
// errors can skip re-reporting.
const catchupFailureReportedKey = "catchup_failure_reported"

// markCatchupFailureReported wraps err to signal that its catchup failure has
// already been reported to the P2P service. The wrapper is a native *Error
// carrying a data-key marker: the errors package flattens foreign wrapper
// types into message-only links (breaking code matching downstream), so the
// marker must live in error data on a native link, which keeps the wrapped
// chain fully intact for errors.Is dispatch. Nil-safe.
//
// The wrapper is a NetworkError, not a ProcessingError: every marked failure was
// charged to the peer at its source, so the wrapper must keep that attribution. A
// ProcessingError wrapper would make an uncoded peer error read as a local fault
// (isLocalProcessingFault). A local cause such as a ServiceError stays local.
func markCatchupFailureReported(err error) error {
	if err == nil {
		return nil
	}
	wrapped := errors.NewNetworkError("catchup failure reported at source", err)
	wrapped.SetData(catchupFailureReportedKey, true)
	return wrapped
}

// catchupFailureAlreadyReported reports whether err carries the
// markCatchupFailureReported marker in its wrapped chain, within hasErrorMarker's
// depth bound.
func catchupFailureAlreadyReported(err error) bool {
	return hasErrorMarker(err, catchupFailureReportedKey)
}

func (u *Server) reportCatchupFailureWithKind(ctx context.Context, peerID, failureKind, blockHash string) {
	if peerID == "" {
		return
	}

	// Report to P2P service if client is available
	if u.p2pClient != nil {
		if err := u.p2pClient.RecordCatchupFailureWithKind(ctx, peerID, failureKind, blockHash); err != nil {
			u.logger.Warnf("[peer_metrics] Failed to report catchup failure to P2P service for peer %s: %v", peerID, err)
		}
	}
}

// reportCatchupError stores the catchup error message in the peer registry.
// This allows the UI to display why catchup failed for each peer.
//
// Parameters:
//   - ctx: Context for the operation
//   - peerID: Peer identifier
//   - errorMsg: Error message to store
func (u *Server) reportCatchupError(ctx context.Context, peerID string, errorMsg string) {
	if peerID == "" || errorMsg == "" {
		return
	}

	// Report to P2P service if client is available
	if u.p2pClient != nil {
		if err := u.p2pClient.UpdateCatchupError(ctx, peerID, errorMsg); err != nil {
			u.logger.Warnf("[peer_metrics] Failed to update catchup error for peer %s: %v", peerID, err)
		}
	}
}

// reportValidatedChainProgress reports locally validated header-chain progress
// to P2P. Reporting is advisory and must not affect catchup or block validation.
func (u *Server) reportValidatedChainProgress(ctx context.Context, peerID string, height uint32, blockHash string, chainWork []byte) {
	if peerID == "" || height == 0 || blockHash == "" || len(chainWork) == 0 {
		return
	}

	if u.p2pClient == nil {
		return
	}

	if err := u.p2pClient.ReportValidatedChainProgress(ctx, peerID, height, blockHash, chainWork); err != nil {
		u.logger.Warnf("[peer_metrics] Failed to report validated chain progress for peer %s at height %d: %v", peerID, height, err)
	}
}

// shouldReportConsensusMalicious decides whether a failed block validation is
// solid enough evidence against the serving peer to charge their reputation.
//
// A consensus code alone is not enough. errors.Is walks the whole wrap chain, so
// an error can carry both ErrBlockInvalid/ErrTxInvalid and ErrStorageError, and a
// storage fault is always this node's disk rather than anything the peer sent
// (issue 1439). Charging that combination would blame an honest peer for our own
// corruption, which is the failure this branch exists to remove.
//
// The exemption is defence in depth rather than a path known to be live:
// ValidateBlockWithOptions screens ErrStorageError out at its block.Valid failure
// site before wrapping in BlockInvalid, and validateBlockSubtrees wraps only on
// ErrTxInvalid. It is written down anyway because releaseCatchupLock already
// scores exactly that chain local_storage_fault, and two classifiers in one file
// reaching opposite verdicts on one error is the bug shape, not the safeguard.
//
// That argument is why the exemption delegates to isLocalCatchupFault rather than
// naming ErrStorageError alone. Screening one code while the sibling classifiers
// screen four plus context errors reproduces the disagreement one code over: a
// consensus code wrapping ErrServiceUnavailable or a context error would be scored
// local by releaseCatchupLock, exonerated by processCatchupChItem, and still
// reported malicious here. Since this is a reputation call, that is the exact
// failure the branch exists to remove.
func shouldReportConsensusMalicious(err error) bool {
	if isLocalCatchupFault(err) || isInheritedInvalidError(err) {
		return false
	}

	return errors.Is(err, errors.ErrBlockInvalid) || errors.Is(err, errors.ErrTxInvalid)
}

const errDataInheritedInvalid = "inherited_invalid"

// markInheritedInvalid tags a block-invalid error whose only cause is an invalid parent. The
// serving peer did not make that block invalid: this node condemned the parent, for example by
// invalidateblock, and every honest peer on that chain serves descendants of it. The tag keeps
// the verdict out of the malicious report. The error code is unchanged, so errors.Is still
// matches ErrBlockInvalid and the block is still rejected and never retried from another peer.
func markInheritedInvalid(err *errors.Error) *errors.Error {
	err.SetData(errDataInheritedInvalid, true)

	return err
}

// isInheritedInvalidError reports whether any link in the wrap chain carries the mark from
// markInheritedInvalid.
func isInheritedInvalidError(err error) bool {
	var e *errors.Error

	for err != nil && errors.As(err, &e) {
		if inherited, ok := e.GetData(errDataInheritedInvalid).(bool); ok && inherited {
			return true
		}

		err = e.WrappedErr()
		e = nil
	}

	return false
}

// isUnboundTxInvalidVerdict reports whether a failed block validation is the corrupt verdict
// ValidateBlockWithOptions returns for an invalid transaction in a subtree list that nothing has
// bound to the header yet (its subtree invalid-transaction branch, the single producer). The
// verdict is corrupt so the direct peer path re-downloads under the corrupt-attempt cap, but on
// catch-up it must be handled as a consensus rejection (bitcoin-sv/teranode#4844): the subtree
// blobs were verified against their names, every peer serves the same bytes for a fault in the
// miner's real body, so deleting them and re-downloading would loop with no record, and the
// malicious report would never fire.
//
// No other corrupt producer on the catch-up route matches: the subtree-validation corrupt
// verdicts (SubtreeValidation.go), the quick_validate.go corrupt sites and model's bindErr wrap no
// ErrTxInvalid. A local fault is excluded exactly as in shouldReportConsensusMalicious.
func isUnboundTxInvalidVerdict(err error) bool {
	return !isLocalCatchupFault(err) && errors.IsBlockCorrupt(err) && errors.Is(err, errors.ErrTxInvalid)
}

// isLocalCatchupFault reports whether a catchup failure is this node's own doing
// rather than anything the serving peer did, so no reputation charge is warranted.
//
// The predicate is the union of two errors-package helpers and one error code. The
// two helpers are both needed because neither covers this on its own, and they are
// disjoint on exactly the cases that matter here; the code is explained below.
// IsLocalError - what recordCatchupPeerFailure uses - is context errors plus
// ErrStorageError, and misses the *Unavailable codes. IsTransientLocalError is
// {ServiceError, StorageError, ServiceUnavailable, StorageUnavailable}, and misses
// context errors entirely. Either one alone leaves a class of purely local failure
// charged to an honest primary: a shutdown or catchup-context deadline in the first
// case, an aerospike batch timeout (ErrServiceUnavailable) in the second.
//
// The explicit ErrContextCanceled test is not redundant with IsContextError. That
// helper resolves the chain with errors.As, which stops at the OUTERMOST *Error,
// so it reads the code of the wrapper rather than of the cause; a consensus code
// wrapping a context cancellation therefore misses the code test and falls through
// to a substring match on the rendered message, which matches only the exact
// wording "context canceled". errors.Is walks the chain by code, so it catches the
// wrapped case whatever the wrapper says. That chain is the one this predicate
// exists for, since shouldReportConsensusMalicious is only ever asked about errors
// that already carry a consensus code on the outside.
//
// ErrServiceRateLimited (an HTTP 429 from the serving peer) is local here too. The
// peer's per-IP bucket is shared with this node's own subtree fan-out, so a 429 on
// /blocks is our collision, not the peer's fault; before the dedicated code existed
// a 429 was ErrServiceError and already landed in this set. It is deliberately NOT
// added to IsTransientLocalError, which legacy netsync uses to decide whether to keep
// a delivering peer.
//
// This covers a 429 only as a catch-up run's TERMINAL error. Mid-run, a peer whose
// subtree fetch runs out of 429 retries is still recorded by recordCatchupPeerFailure,
// and the releaseCatchupLock drain charges it if the run fails. That charge is kept on
// purpose as the rotation signal: the peer advertises its own DataHubURL, so a peer
// answering 429 deliberately must not be able to dodge every charge. The announced-block
// fetch has its own, bounded rule; see reportAnnouncedBlockFetchFailure.
//
// A local-panic error (isLocalPanic, BV-STARTUP-007) is local too: a validation that waited in
// runOncePerBlock on a validation that panicked on another goroutine, or an errgroup goroutine
// that panicked (issue 4993). The panic is a bug in this node. Without this the
// waiter's ERR_PROCESSING error reached processCatchupChItem's peer-failure report and charged
// the primary.
func isLocalCatchupFault(err error) bool {
	return errors.IsTransientLocalError(err) ||
		errors.Is(err, errors.ErrServiceRateLimited) ||
		errors.IsContextError(err) ||
		errors.Is(err, errors.ErrContextCanceled) ||
		isLocalPanic(err) ||
		isLocalProcessingFault(err)
}

// isLocalProcessingFault reports whether err is a ProcessingError that carries no
// peer-attributable code. Such an error is this node's own fault, so it is never
// charged to a peer: conflict resolution reading a counter-spend record the pruner
// already removed, the conflicting-walk budget, an internal invariant.
//
// The peer codes take precedence because errors.Is matches a code anywhere in the
// chain and ProcessingError is the common wrapper: blessMissingTransaction wraps a
// counter-spend already mined in the block's own ancestry, a TxInvalid, in one. A
// chain carrying both is the peer's. ErrNotFound is a peer code because it is what a
// peer's HTTP 404 becomes (util.buildHTTPError); ErrTxNotFound is a different code.
// A block spend rule violation (errors.IsBlockSpendRuleViolation) is a peer code too:
// subtree validation re-codes it as TxInvalid on the block path, and this keeps it
// charged on any path that does not. A frozen UTXO and a UTXO hash mismatch are not,
// so they stay local.
//
// A peer fault must therefore be coded as one of these, not as a bare ProcessingError.
func isLocalProcessingFault(err error) bool {
	return errors.Is(err, errors.ErrProcessing) && !carriesPeerFaultCode(err)
}

func carriesPeerFaultCode(err error) bool {
	return errors.Is(err, errors.ErrTxInvalid) ||
		errors.Is(err, errors.ErrBlockInvalid) ||
		errors.IsBlockCorrupt(err) ||
		errors.Is(err, errors.ErrBlockIncomplete) ||
		errors.Is(err, errors.ErrExternal) ||
		errors.Is(err, errors.ErrNotFound) ||
		errors.Is(err, errors.ErrNetworkError) ||
		errors.Is(err, errors.ErrNetworkTimeout) ||
		errors.Is(err, errors.ErrNetworkConnectionRefused) ||
		errors.Is(err, errors.ErrNetworkInvalidResponse) ||
		errors.Is(err, errors.ErrNetworkPeerMalicious) ||
		errors.IsBlockSpendRuleViolation(err)
}

// reportCatchupMalicious reports malicious behavior to the P2P service.
// Falls back to local metrics if P2P client is unavailable.
//
// Parameters:
//   - ctx: Context for the gRPC call
//   - peerID: Peer identifier
//   - reason: Description of the malicious behavior (for logging)
func (u *Server) reportCatchupMalicious(ctx context.Context, peerID string, reason string) {
	if peerID == "" {
		return
	}

	u.logger.Warnf("[peer_metrics] Recording malicious attempt from peer %s: %s", peerID, reason)

	// Drop the cached verdict up front, whether or not the report RPC below
	// succeeds: this node has evidence against the peer NOW, and a stale
	// not-malicious entry must not be served for up to the cache TTL
	// mid-catchup while the report is retried or lost.
	if u.peerMaliciousCache != nil {
		u.peerMaliciousCache.Delete(peerID)
	}

	// Report to P2P service if client is available
	if u.p2pClient != nil {
		if err := u.p2pClient.RecordCatchupMalicious(ctx, peerID); err != nil {
			u.logger.Warnf("[peer_metrics] Failed to report malicious behavior to P2P service for peer %s: %v", peerID, err)
			// Fall through to local metrics as backup
		} else {
			return // Successfully reported to P2P service
		}
	}

	// Fallback: No local metrics needed since we're using P2P service for all peer tracking
}

// isPeerMalicious checks if a peer is marked as malicious.
// Queries the P2P service for the peer's status.
//
// Parameters:
//   - ctx: Context for the gRPC call
//   - peerID: Peer identifier
//
// Returns:
//   - bool: True if peer is malicious
func (u *Server) isPeerMalicious(ctx context.Context, peerID string) bool {
	if peerID == "" || isLegacyPeerID(peerID) || u.p2pClient == nil {
		return false
	}

	// Serve from the short-lived cache when possible: every gossip-driven
	// Kafka message costs two of these checks (consumer gate + worker gate)
	// and each is a p2p gRPC that fans into a blockchain RPC, so an
	// announcement flood would otherwise become an RPC storm. A nil cache
	// (Server literals in tests) degrades to uncached lookups.
	if u.peerMaliciousCache != nil {
		if item := u.peerMaliciousCache.Get(peerID); item != nil {
			return item.Value()
		}
	}

	// Query P2P service for peer status
	isMalicious, reason, err := u.p2pClient.IsPeerMalicious(ctx, peerID)
	if err != nil {
		u.logger.Warnf("[isPeerMalicious] Failed to check if peer %s is malicious: %v", peerID, err)
		// On error, assume peer is not malicious to avoid false positives.
		// Cache the fallback verdict too, so a degraded p2p service is asked
		// (and logged) once per TTL per peer instead of once per message.
		if u.peerMaliciousCache != nil {
			u.peerMaliciousCache.Set(peerID, false, ttlcache.DefaultTTL)
		}

		return false
	}

	if isMalicious {
		u.logger.Debugf("[isPeerMalicious] Peer %s is malicious: %s", peerID, reason)
	}

	if u.peerMaliciousCache != nil {
		u.peerMaliciousCache.Set(peerID, isMalicious, ttlcache.DefaultTTL)
	}

	return isMalicious
}

// isPeerBad checks if a peer has a bad reputation.
// Queries the P2P service for the peer's health status.
//
// Parameters:
//   - peerID: Peer identifier
//
// Returns:
//   - bool: True if peer has bad reputation
//   - p2p.PeerHealthCause: Why the peer was judged bad, PeerHealthCauseUnspecified when it was not
func (u *Server) isPeerBad(peerID string) (bool, p2p.PeerHealthCause) {
	if peerID == "" {
		return false, p2p.PeerHealthCauseUnspecified
	}

	// Query P2P service for peer health status
	if u.p2pClient != nil {
		// Use context.Background() since the old method didn't require context
		health, err := u.p2pClient.IsPeerUnhealthy(context.Background(), peerID)
		if err != nil {
			u.logger.Warnf("[isPeerBad] Failed to check if peer %s is unhealthy: %v", peerID, err)
			// On error, assume peer is not bad to avoid false positives
			return false, p2p.PeerHealthCauseUnspecified
		}
		if health.Unknown {
			// Absence of information, not a verdict: a peer absent from the registry (e.g. its
			// first announcement, raced against the peer-registry batcher flush) must not be
			// refused as a catchup source. Fail open, matching the empty-ID and error branches
			// above. Warn (not Debug) because this should be transient and worth noticing if
			// it isn't; the counter makes a sustained rate visible without grepping logs.
			u.logger.Warnf("[isPeerBad] Peer %s is unknown to the registry; treating as healthy", peerID)
			prometheusCatchupPeerHealthGate.WithLabelValues("unknown").Inc()
			return false, p2p.PeerHealthCauseUnspecified
		}
		if health.Unhealthy {
			u.logger.Debugf("[isPeerBad] Peer %s is unhealthy (reputation: %.2f): %s", peerID, health.ReputationScore, health.Reason)
			return true, health.Cause
		}
	}

	return false, p2p.PeerHealthCauseUnspecified
}

// isMaliciousHealthCause reports whether the registry's own health verdict
// already names the peer malicious or banned. The catchup gate refuses on this
// directly, so a stale not-malicious entry in peerMaliciousCache cannot turn a
// malicious peer into a low-reputation one that the fallback would accept.
func isMaliciousHealthCause(cause p2p.PeerHealthCause) bool {
	return cause == p2p.PeerHealthCauseMalicious || cause == p2p.PeerHealthCauseBanned
}

// classifyPeerRefusalReason maps a catchup-source refusal to one of a fixed set of metric label
// values. The label set is closed deliberately: the free-text reason carries interpolated numeric
// scores, so it is not safe to use as a Prometheus label directly (unbounded cardinality from a
// value that moves with the peer's own behaviour). The mapping is on the typed cause, so rewording
// the reason text in the p2p service cannot change the label.
func classifyPeerRefusalReason(cause p2p.PeerHealthCause, malicious bool) string {
	if malicious || isMaliciousHealthCause(cause) {
		return "malicious"
	}

	switch cause {
	case p2p.PeerHealthCauseLowReputation:
		return "low_reputation"
	case p2p.PeerHealthCauseLowSuccessRate:
		return "low_success_rate"
	default:
		return "other"
	}
}

// refusalAllowsFallback reports whether a refused catchup primary may still be
// used when no alternative can serve the block: only when the refusal rests on
// its health record alone (low reputation or low success rate) and nothing marks
// it malicious or banned. Every other cause, including PeerHealthCauseUnspecified
// from a p2p service that predates causes, keeps the refusal.
func refusalAllowsFallback(cause p2p.PeerHealthCause, malicious bool) bool {
	if malicious || isMaliciousHealthCause(cause) {
		return false
	}

	return cause == p2p.PeerHealthCauseLowReputation || cause == p2p.PeerHealthCauseLowSuccessRate
}

// reportValidBlockForPeers reports a successfully validated block to the P2P service
// for the primary peer and all contributing secondary peers.
// This credits reputation to all peers that provided data for this block.
func (u *Server) reportValidBlockForPeers(ctx context.Context, primaryPeerID string, blockHash string, contributingPeers map[string]struct{}) {
	if u.p2pClient == nil {
		return
	}

	// Credit the primary peer
	if primaryPeerID != "" {
		if err := u.p2pClient.ReportValidBlock(ctx, primaryPeerID, blockHash); err != nil {
			u.logger.Warnf("[peer_metrics] Failed to report valid block %s for primary peer %s: %v", blockHash, primaryPeerID, err)
		}
	}

	// Credit each secondary peer that contributed subtree data
	secondaryCount := 0
	for contributingPeerID := range contributingPeers {
		if contributingPeerID == primaryPeerID {
			continue // already credited
		}
		if err := u.p2pClient.ReportValidBlock(ctx, contributingPeerID, blockHash); err != nil {
			u.logger.Warnf("[peer_metrics] Failed to report valid block %s for contributing peer %s: %v", blockHash, contributingPeerID, err)
		} else {
			secondaryCount++
		}
	}
	if secondaryCount > 0 {
		u.logger.Infof("[peer_metrics] Credited %d contributing peers for valid block %s", secondaryCount, blockHash)
	}
}
