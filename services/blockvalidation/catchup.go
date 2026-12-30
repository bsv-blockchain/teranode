// This file contains the main catchup logic for blockchain synchronization.
package blockvalidation

import (
	"context"
	"encoding/binary"
	"math/big"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/services/blockchain/work"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/blockassemblyutil"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// maxBlockHeadersPerRequest is the maximum number of headers to request in a single batch
	maxBlockHeadersPerRequest = 10_000

	// maxCatchupIterations was the old iteration limit, kept for reference but no longer used
	// since we now make a single request for headers
	maxCatchupIterations = 1000

	// catchupReputationReportTimeout bounds the best-effort peer-reputation gRPC calls
	// made when releasing the catchup lock, so a slow or hung P2P service cannot stall
	// catchup teardown or detach the calls from shutdown.
	catchupReputationReportTimeout = 5 * time.Second

	// Bound recovery from transient FSM persistence or transport failures at the
	// catchup completion boundary. Do not leave an untracked retry goroutine.
	catchupPromotionAttempts   = 3
	catchupPromotionRetryDelay = time.Second
)

// CatchupContext holds all the state needed during a catchup operation
type CatchupContext struct {
	blockUpTo           *model.Block
	baseURL             string
	peerID              string
	startTime           time.Time
	commonAncestorHash  *chainhash.Hash
	commonAncestorMeta  *model.BlockHeaderMeta
	commonAncestorIndex int // Index of common ancestor in peer headers
	forkDepth           uint32
	// walkExhausted is set by findCommonAncestor when every header the peer served is one we hold,
	// at or below our tip: the walk ran off the end of the list without finding where the chains
	// diverge. forkDepth is not measured then, because nothing has shown there is a fork.
	walkExhausted bool
	currentHeight uint32
	// bestBlockMeta is the accepted chain tip read once by findCommonAncestor and reused by
	// every later step, so they all reason about the same tip. Reading it a second time would
	// let the tip move in between: the ancestor is chosen against this height, so a tip that
	// decreased would make the ancestor exceed it and trip the height check
	// checkSecretMiningFromCommonAncestor makes, throwing away a sound catchup over our own
	// local reorg. That check reports the trip as a service error, so the peer is not charged
	// for it, but the catchup is lost all the same.
	bestBlockMeta           *model.BlockHeaderMeta
	blockHeaders            []*model.BlockHeader
	headersFetchResult      *catchup.Result
	useQuickValidation      bool   // Whether to use quick validation for checkpointed blocks
	highestCheckpointHeight uint32 // Highest checkpoint height hash-verified in THIS catchup run (not the highest configured checkpoint)
	catchupError            error  // Any error encountered during catchup
	incompleteBlockHash     string // Block hash reported when a peer serves an incomplete block
	corruptBlockHash        string // Block hash reported when a peer serves a corrupt block body
	panicked                bool   // Set by the recover in catchup so releaseCatchupLock scores a panic as local

	// provenWithQuickValidationOff is set when this run proved a checkpoint although quick
	// validation is off, so a block whose quick validation already started can still be finished.
	provenWithQuickValidationOff bool

	// keepBlockAssemblyHandoff is true when this run started from RUNNING and fetches no more
	// than CatchupKeepBlockAssemblyMaxBlocks blocks. Subtree validation then keeps handing the
	// run's unseen transactions to block assembly although the FSM is in CATCHINGBLOCKS, so a
	// transaction that only a fork block carried is offered to the pool (issue 2067).
	keepBlockAssemblyHandoff bool

	// failedPeers records the peers that actually failed to serve data during this
	// catchup cycle, deduplicated by peer ID (last error message wins). Written from
	// concurrent per-subtree fetch goroutines via recordCatchupPeerFailure and drained
	// by releaseCatchupLock, which charges each of them once. Deduplication keeps
	// CatchupFailures from exceeding CatchupAttempts when several concurrent subtree
	// fetches fail against the same peer.
	failedPeersMu sync.Mutex
	failedPeers   map[string]string

	// committedSubtrees holds the subtree hashes that a block which has already COMMITTED in
	// this catchup run depends on, and which therefore no later attempt in the run may delete,
	// whichever attempt wrote them (bitcoin-sv/teranode#4692). Registered at the single success
	// tail of validateBlocksOnChannel and consulted inside removeCatchupSubtreeFiles. RUN-scoped
	// on purpose: per-attempt freshness cannot see that a hash it wrote fresh is now a committed
	// block's dependency, because the fetch pool runs several blocks concurrently and quick
	// validation's own FileTypeSubtree write is asynchronous, so two attempts in one run can both
	// record the same hash as freshly written.
	//
	// Created lazily by markSubtreesCommitted rather than by the constructor, so it is the same
	// whether the context came from catchup() or was built directly, and there is only one place
	// that owns its initialisation. All access today is from the single sequential consumer
	// goroutine — registration at that success tail, reads from removeCatchupSubtreeFiles' three
	// call sites, all on that loop — so the mutex is not load-bearing yet; it is here so that a
	// future concurrent reader (the fetch pool already shares this context for other fields)
	// cannot be introduced unsafely, and so the lazy creation is itself race-free.
	committedSubtreesMu sync.Mutex
	committedSubtrees   map[chainhash.Hash]struct{}

	// Performance monitoring and dynamic peer switching
	performanceMonitor   *CatchupPerformanceMonitor
	enableParallelFetch  bool // Whether to fetch subtrees from multiple peers in parallel
	parallelFetchWorkers int  // Number of parallel fetch workers (default: 3)

	// Checkpoints to use for this catchup (isolated copy, not shared with settings)
	checkpoints []chaincfg.Checkpoint

	// firstBlockHeight is the height of blockHeaders[0] once stored blocks were trimmed from the
	// front of the list; 0 means commonAncestorMeta.Height+1. Read it with catchupFirstBlockHeight.
	firstBlockHeight uint32
}

// markSubtreesCommitted records every subtree hash the block just committed in this run depends
// on, so no later attempt's corrupt cleanup can delete a blob the chain now needs
// (bitcoin-sv/teranode#4692). This is the sole owner of the map's initialisation: a nil map is
// created here on the first registration, so a context built directly rather than by catchup()
// protects its committed hashes exactly like a constructed one — the fail-safe direction, since a
// caller that silently protected nothing would disable the guard without any signal. A nil
// RECEIVER is the one case that records nothing, because there is no run to record against.
func (c *CatchupContext) markSubtreesCommitted(block *model.Block) {
	if c == nil || block == nil {
		return
	}

	c.committedSubtreesMu.Lock()
	defer c.committedSubtreesMu.Unlock()

	if c.committedSubtrees == nil {
		c.committedSubtrees = make(map[chainhash.Hash]struct{}, len(block.Subtrees))
	}

	for _, subtreeHash := range block.Subtrees {
		if subtreeHash == nil {
			continue
		}

		c.committedSubtrees[*subtreeHash] = struct{}{}
	}
}

// subtreeCommitted reports whether a block already committed in this run depends on this subtree
// hash. A nil receiver and a not-yet-created map both read as "nothing committed yet", which is
// what they mean: no registration has happened, so no hash is protected.
func (c *CatchupContext) subtreeCommitted(hash chainhash.Hash) bool {
	if c == nil {
		return false
	}

	c.committedSubtreesMu.Lock()
	defer c.committedSubtreesMu.Unlock()

	_, ok := c.committedSubtrees[hash]

	return ok
}

// catchup orchestrates the complete blockchain synchronization process.
// It follows a clear sequence of steps to safely synchronize with a peer:
//
// 1. Acquire catchup lock (prevent concurrent catchups)
// 2. Fetch headers from peer
// 3. Find and validate common ancestor
// 4. Check coinbase maturity constraints
// 5. Detect secret mining attempts
// 6. Filter headers to process
// 7. Build header chain cache
// 8. Verify chain continuity
// 9. Fetch and validate blocks
// 10. Clean up resources
//
// Parameters:
//   - ctx: Context for cancellation and timeouts
//   - blockUpTo: Target block to sync up to
//   - baseURL: URL of the peer to sync from
//
// Returns:
//   - error: If any step fails or safety checks are violated
func (u *Server) catchup(ctx context.Context, blockUpTo *model.Block, peerID, baseURL string) (err error) {
	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "catchup",
		tracing.WithParentStat(u.stats),
		tracing.WithLogMessage(u.logger, "[catchup][%s] starting catchup to %s", blockUpTo.Hash().String(), baseURL),
	)
	defer deferFn()

	// Initialize checkpoints for this catchup session (isolated copy, doesn't affect settings)
	var checkpoints []chaincfg.Checkpoint

	// Check if there's a checkpoint override in settings (WARNING: This is a dangerous setting that bypasses
	// the standard checkpoint verification. It should only be used for testing or in controlled
	// environments where the checkpoint hash and height are known to be valid. Using incorrect
	// values can lead to accepting an invalid blockchain state.)
	if u.settings.BlockValidation.CatchupCheckpointHash != "" && u.settings.BlockValidation.CatchupCheckpointHeight != 0 {
		checkpointHash, err := chainhash.NewHashFromStr(u.settings.BlockValidation.CatchupCheckpointHash)
		if err != nil {
			return errors.NewInvalidArgumentError("invalid catchup checkpoint hash '%s': %v", u.settings.BlockValidation.CatchupCheckpointHash, err)
		}

		u.logger.Warnf("[catchup][%s] WARNING: Using custom checkpoint override at height %d, hash %s. This bypasses standard checkpoint verification and should only be used for testing!", blockUpTo.Hash().String(), u.settings.BlockValidation.CatchupCheckpointHeight, checkpointHash.String())

		// Use the custom checkpoint (replaces all standard checkpoints for this catchup only)
		checkpoints = []chaincfg.Checkpoint{
			{Height: u.settings.BlockValidation.CatchupCheckpointHeight, Hash: checkpointHash},
		}
	} else if u.settings.ChainCfgParams != nil && len(u.settings.ChainCfgParams.Checkpoints) > 0 {
		// Make a copy of the chain config checkpoints (don't mutate the shared settings)
		checkpoints = make([]chaincfg.Checkpoint, len(u.settings.ChainCfgParams.Checkpoints))
		copy(checkpoints, u.settings.ChainCfgParams.Checkpoints)
	}

	// Validate that we have a baseURL for making HTTP requests
	if baseURL == "" {
		return errors.NewInvalidArgumentError("baseURL is required for catchup")
	}

	// Validate that baseURL is a proper HTTP/HTTPS URL and not a peer ID
	// Special case: "legacy" is allowed for blocks from the legacy service
	if baseURL != "legacy" {
		parsedURL, err := url.Parse(baseURL)
		if err != nil || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") {
			u.logger.Errorf("[catchup][%s] Invalid baseURL '%s' - must be valid http/https URL, not peer ID. PeerID: %s",
				blockUpTo.Hash().String(), baseURL, peerID)
			return errors.NewNetworkInvalidResponseError("[catchup][%s] invalid baseURL - not a valid http/https URL", blockUpTo.Hash().String())
		}
	}

	// Use baseURL as fallback if peerID is not provided (for backward compatibility)
	if peerID == "" {
		peerID = baseURL
	}

	// Report catchup attempt to P2P service
	u.reportCatchupAttempt(ctx, peerID)

	// Configure performance monitoring
	perfConfig := DefaultPerformanceMonitorConfig()
	if u.settings.BlockValidation.CatchupMinThroughputKBps > 0 {
		perfConfig.MinThroughputKBPerSec = float64(u.settings.BlockValidation.CatchupMinThroughputKBps)
	}

	catchupCtx := &CatchupContext{
		blockUpTo:            blockUpTo,
		baseURL:              baseURL,
		peerID:               peerID,
		startTime:            time.Now(),
		performanceMonitor:   NewCatchupPerformanceMonitor(u.logger, peerID, baseURL, perfConfig),
		enableParallelFetch:  u.settings.BlockValidation.CatchupParallelFetchEnabled,
		parallelFetchWorkers: u.settings.BlockValidation.CatchupParallelFetchWorkers,
		checkpoints:          checkpoints,
	}

	// Default parallel fetch workers if not configured
	if catchupCtx.parallelFetchWorkers <= 0 {
		catchupCtx.parallelFetchWorkers = 3
	}

	// Step 1: Acquire exclusive catchup lock
	if err = u.acquireCatchupLock(catchupCtx); err != nil {
		return err
	}
	defer u.releaseCatchupLock(catchupCtx, &err)

	// BV-STARTUP-007: this defer runs before releaseCatchupLock (LIFO). Without it a panic
	// unwinds with err still nil, and releaseCatchupLock records the cycle as a success: the
	// health check reads lastCatchupResult true, catchupSuccesses goes up and the duration is
	// observed with success="true". panicked makes releaseCatchupLock score the error as local,
	// so the primary peer is not charged for a bug in this node. The re-panic lets the recover
	// in processCatchupChItem log the stack, count the attempt and clear the markers.
	defer func() {
		if r := recover(); r != nil {
			catchupCtx.panicked = true
			err = errors.NewProcessingError("[catchup][%s] panic during catchup, see the PANIC log line", blockUpTo.Hash().String())

			panic(r)
		}
	}()

	// Step 2: Fetch block headers from peer
	if err = u.fetchHeaders(ctx, catchupCtx); err != nil {
		return err
	}

	// Early exit if no headers to process
	if len(catchupCtx.headersFetchResult.Headers) == 0 {
		// The target is already stored, so the fork checks below never see it. It can be a
		// fork stored before the tip passed a checkpoint above it, and is no longer valid.
		breaker := u.catchupCircuitBreaker(catchupCtx.peerID, catchupCtx.baseURL)

		if err = u.validateStoredTargetBelowCheckpoint(ctx, catchupCtx); err != nil {
			if breaker != nil && errors.Is(err, errors.ErrNetworkInvalidResponse) {
				breaker.RecordFailure()
			}

			return err
		}

		if breaker != nil {
			breaker.RecordSuccess()
		}

		u.logger.Infof("[catchup][%s] block already exists or no headers needed", blockUpTo.Hash().String())
		return nil
	}

	// Step 3: Find common ancestor between chains
	if err = u.findCommonAncestor(ctx, catchupCtx); err != nil {
		return err
	}

	// Step 3.1: A list whose every header we already hold, at or below our tip, offers nothing new,
	// so nothing below may act on a fork depth measured from where it ended: not the
	// coinbase-maturity check, the secret-mining check, the netted-route refusal or the mined_set
	// clear.
	if catchupCtx.walkExhausted {
		return u.handleExhaustedAncestorWalk(ctx, catchupCtx)
	}

	// Step 4: Validate fork depth against coinbase maturity
	if err = u.validateForkDepth(catchupCtx); err != nil {
		return u.preferNettedRouteForkRefusal(catchupCtx, err)
	}

	// Step 5: Check for secret mining attempts. Its error is returned as it is, not through
	// preferNettedRouteForkRefusal: only one of its returns is a rejection of the peer, and the
	// others are local faults documented as not penalising the peer. A secretly mined netted fork
	// therefore takes the same path as one off the netted route: reported malicious, not rotated.
	if err = u.checkSecretMining(ctx, catchupCtx); err != nil {
		return err
	}

	// Step 5.1: Refuse a fork below the checkpoint on the netted route, at any depth, before the
	// mined_set clear below un-stamps this node's own blocks for a fork this route can never take.
	// It runs after the fork-depth and secret-mining checks, which read headers only, so a fork
	// deeper than coinbase maturity, or a secretly mined one, is still reported as malicious
	// (recordMaliciousAttempt). When the fork-depth check rejects a netted fork, this refusal is
	// returned in place of its error (preferNettedRouteForkRefusal), so the peer is rotated.
	if err = u.refuseNettedRouteFork(catchupCtx); err != nil {
		return err
	}

	// Step 5.2: Refuse a chain that forks below a checkpoint the tip has passed (bitcoin-sv's
	// bad-fork-prior-to-checkpoint), on any route, before any of its blocks is fetched or
	// skipped as already stored. It runs before the less-work check, so such a chain is the
	// peer's fault even when it is lighter than ours.
	if err = u.validateForkBelowCheckpoint(catchupCtx); err != nil {
		return err
	}

	// Step 5.3: Refuse a chain with less work than ours, before anything is fetched or
	// un-stamped. Both Bitcoin nodes treat such a peer as offering nothing of interest, so
	// this ends the run as a no-op and charges no one (issue 2067). findCommonAncestor has
	// already refused offered headers that do not link up, so the weight here is a chain's weight.
	if u.offeredChainHasLessWork(catchupCtx) {
		return nil
	}

	// Step 6: Filter headers to only those we need to catchup
	if err = u.filterHeaders(ctx, catchupCtx); err != nil {
		return err
	}

	// Early exit if no new blocks to process.
	if len(catchupCtx.blockHeaders) == 0 {
		return u.handleNoNewHeaders(ctx, blockUpTo)
	}

	// Step 7: Build header chain cache for validation
	if err = u.buildHeaderCache(catchupCtx); err != nil {
		return err
	}

	// Step 8: Verify chain continuity
	if err = u.verifyChainContinuity(ctx, catchupCtx); err != nil {
		return err
	}

	// Step 9: Verify checkpoints and determine if quick validation can be used
	// This step ensures we're on the correct chain by validating checkpoint hashes
	if err = u.verifyCheckpointsInHeaderChain(catchupCtx); err != nil {
		u.logger.Errorf("[catchup][%s] Checkpoint verification failed: %v", blockUpTo.Hash().String(), err)
		return err
	}

	u.reportValidatedHeaderProgress(catchupCtx)

	// Step 9.5: Validate header-chain difficulty (DAA) before fetching full blocks.
	// Header-fetch validation only checks each header's PoW against its own nBits; this
	// computes the required nBits for every header, reading the window below the common
	// ancestor from the store, and rejects a peer that supplied a header mined against a
	// target of its own choosing. It must stay ahead of step 10, whose subtree prewarm
	// fetches block data before any block is validated.
	//
	// Then, on the netted route, refuse a window with no verified checkpoint above its first
	// block, before any block body is fetched. It runs after the difficulty check, so a
	// self-consistent low-difficulty chain in such a window is still reported as malicious.
	if err = u.validateHeaderWindow(ctx, catchupCtx); err != nil {
		return err
	}

	// Step 9.6: If a fork can replace our tip, reset mined_set on the local blocks it replaces,
	// for transaction state consistency. This runs only once every check on the offered chain has
	// passed (fork depth, secret mining, linkage, checkpoints, difficulty), immediately before the
	// blocks are fetched. Run any earlier, and a peer offering a fork that a later check rejects
	// would un-stamp this node's own still-canonical txs for no reorg (issue #1145).
	u.clearMinedSetOnForkedBlocks(ctx, catchupCtx)

	// Step 10: Fetch and validate blocks
	if err = u.fetchAndValidateBlocks(ctx, catchupCtx); err != nil {
		return err
	}

	// Step 11: Clean up resources
	u.cleanup(catchupCtx)

	// Report successful catchup to P2P service
	u.reportCatchupSuccess(ctx, catchupCtx.peerID, time.Since(catchupCtx.startTime))

	return nil
}

// clearMinedSetOnForkedBlocks clears mined_set on the local blocks above the common ancestor and
// sends a BlockMinedUnset notification for each, ahead of a possible reorg in
// fetchAndValidateBlocks. It does nothing when the offered chain does not fork our own, or a
// checkpoint-truncated prefix weighed from the ancestor's stored chain work has no more work than
// our tip. Failures are logged, not returned, as they were when this ran inline as step 5.5.
func (u *Server) clearMinedSetOnForkedBlocks(ctx context.Context, catchupCtx *CatchupContext) {
	if catchupCtx.forkDepth == 0 {
		return
	}

	// A checkpoint-ended window can stop before the announced target. Its genuine
	// checkpoint does not prove that this prefix can replace a tip with at least as much
	// work (the store keeps the block stored first on a tie), so leave the selected
	// chain's mined status intact while fetching the side chain. An ancestor without
	// stored chain work would understate the prefix's work, so it clears as before.
	if catchupCtx.headersFetchResult != nil && catchupCtx.headersFetchResult.EndsOnCheckpoint &&
		catchupCtx.commonAncestorMeta != nil && len(catchupCtx.commonAncestorMeta.ChainWork) == 0 {
		u.logger.Warnf("[catchup][%s] Common ancestor at height %d has no stored chain work, so the checkpoint window cannot be weighed against our tip: clearing mined_set as for any fork",
			catchupCtx.blockUpTo.Hash().String(), catchupCtx.commonAncestorMeta.Height)
	}

	if catchupCtx.headersFetchResult != nil && catchupCtx.headersFetchResult.EndsOnCheckpoint &&
		catchupCtx.bestBlockMeta != nil && catchupCtx.commonAncestorMeta != nil &&
		len(catchupCtx.commonAncestorMeta.ChainWork) > 0 &&
		offeredChainWork(catchupCtx.commonAncestorMeta, offeredHeadersAfterAncestor(catchupCtx)).Cmp(
			new(big.Int).SetBytes(catchupCtx.bestBlockMeta.ChainWork)) <= 0 {
		return
	}

	u.logger.Infof("[catchup][%s] Fork detected (depth %d), clearing mined_set on old blocks",
		catchupCtx.blockUpTo.Hash().String(), catchupCtx.forkDepth)

	currentHeight := catchupCtx.currentHeight
	headers, _, err := u.blockchainClient.GetBlockHeadersByHeight(ctx,
		catchupCtx.commonAncestorMeta.Height+1, currentHeight)
	if err != nil {
		u.logger.Errorf("[catchup][%s] Failed to get fork block headers: %v",
			catchupCtx.blockUpTo.Hash().String(), err)
	} else {
		var clearErrors, notifyErrors int
		for _, header := range headers {
			if err := u.blockchainClient.ClearBlockMinedSet(ctx, header.Hash()); err != nil {
				clearErrors++
			} else {
				// Send BlockMinedUnset notification to trigger immediate transaction status update
				// This ensures BlockValidation processes the block immediately instead of waiting
				// for the periodic job (which runs every 1 minute). Same pattern as InvalidateBlock RPC.
				if err := u.blockchainClient.SendNotification(ctx, &blockchain_api.Notification{
					Type: model.NotificationType_BlockMinedUnset,
					Hash: header.Hash().CloneBytes(),
				}); err != nil {
					notifyErrors++
				}
			}
		}
		if clearErrors > 0 || notifyErrors > 0 {
			u.logger.Errorf("[catchup][%s] Fork block cleanup: %d/%d clear failures, %d notification failures",
				catchupCtx.blockUpTo.Hash().String(), clearErrors, len(headers), notifyErrors)
		}
		u.logger.Infof("[catchup][%s] Cleared mined_set on %d fork blocks and sent notifications",
			catchupCtx.blockUpTo.Hash().String(), len(headers))
	}
}

// handleExhaustedAncestorWalk ends a catchup whose served headers are all ones we already hold, at
// or below our tip. A held header may be a stored side-chain block, so this is not proof the list
// is our main chain, but the walk found no header we lack: it never reached the point where the
// peer's chain leaves what we hold, and nothing the peer offered is new.
//
// Why the list ended decides who is at fault. If our own accumulated-header cap or iteration limit
// cut it, we stopped asking: the peer would have gone on, and the list says nothing about its
// chain. That holds only when the list starts where our locator does. An honest peer serves from
// the newest locator entry on its chain, and includes that block, so a peer holding our first
// entry starts its list there. The locator starts below our tip only while the UTXO store lags the
// chain (catchupGetBlockHeaders), and then the cap can end that honest list below our tip. That is
// returned as a ServiceError marked with localHeaderCapKey, a local fault, so the peer is not
// charged and the per-block attempt cap bounds the retries. The same locator truncates the same
// way, so the retry cannot get further until the lag shrinks below the cap.
//
// A capped list that starts anywhere else is charged to the peer as an invalid response. Either
// the peer ignored the locator, for instance serving our own chain from genesis to trip our cap
// and dodge any charge, or it lacks our first locator entry, and then the list shows its chain
// leaving ours more than one cap deep, far past coinbase maturity.
//
// Otherwise the peer ended the list itself, short of the block it announced, which is the case
// handleNoNewHeaders already judges.
//
// Treating the depth as zero instead would be wrong: a long genuine fork is exactly what the cap
// truncates, so the depth checks must be skipped, not fed a zero.
func (u *Server) handleExhaustedAncestorWalk(ctx context.Context, catchupCtx *CatchupContext) error {
	result := catchupCtx.headersFetchResult
	lastHeight := catchupCtx.commonAncestorMeta.Height

	if result.StoppedOnCap {
		if !listStartsAtLocator(result) {
			firstHash := "none"
			if len(result.Headers) > 0 {
				firstHash = result.Headers[0].Hash().String()
			}

			return errors.NewNetworkInvalidResponseError("[catchup][%s] peer %s served a header list starting at %s, not at our block locator's first entry, that our header cap (%s) cut at height %d below our tip at %d with every header one we hold", catchupCtx.blockUpTo.Hash().String(), catchupCtx.peerID, firstHash, result.StopReason, lastHeight, catchupCtx.currentHeight)
		}

		return newLocalHeaderCapRefusal("[catchup][%s] header fetch stopped on our own header cap (%s) at height %d, below our tip at %d, with every header one we hold: no evidence of a fork, not charging peer %s", catchupCtx.blockUpTo.Hash().String(), result.StopReason, lastHeight, catchupCtx.currentHeight, catchupCtx.peerID)
	}

	u.logger.Infof("[catchup][%s] every header peer %s served is one we hold, up to height %d (our tip %d): nothing new", catchupCtx.blockUpTo.Hash().String(), catchupCtx.peerID, lastHeight, catchupCtx.currentHeight)

	return u.handleNoNewHeaders(ctx, catchupCtx.blockUpTo)
}

// listStartsAtLocator reports whether the served header list starts at the first entry of the
// block locator we sent, which GetBlockLocator sets to the block the locator was built from.
func listStartsAtLocator(result *catchup.Result) bool {
	if len(result.Headers) == 0 || len(result.LocatorHashes) == 0 || result.LocatorHashes[0] == nil {
		return false
	}

	return result.Headers[0].Hash().IsEqual(result.LocatorHashes[0])
}

// localHeaderCapKey is the error-data key newLocalHeaderCapRefusal sets on the local fault
// handleExhaustedAncestorWalk returns when our own header cap cut a list that starts at our
// locator. releaseCatchupLock scores an error that carries it as local_header_cap, not as a peer
// error (isLocalHeaderCapRefusal).
const localHeaderCapKey = "local_header_cap"

// newLocalHeaderCapRefusal builds that local fault: a ServiceError, so no peer is charged, marked
// with localHeaderCapKey.
func newLocalHeaderCapRefusal(message string, params ...interface{}) *errors.Error {
	err := errors.NewServiceError(message, params...)
	err.SetData(localHeaderCapKey, true)

	return err
}

// isLocalHeaderCapRefusal reports whether err is a local fault that newLocalHeaderCapRefusal built.
func isLocalHeaderCapRefusal(err error) bool {
	if err == nil || !isLocalCatchupFault(err) {
		return false
	}

	return hasErrorMarker(err, localHeaderCapKey)
}

// handleNoNewHeaders is invoked when filterHeaders leaves zero headers to process.
// A peer on a dead or shorter fork can legitimately return zero new headers even when
// blockUpTo is unknown to us. Returning nil unconditionally would make the outer
// peer-selection loop treat this as success and stop trying other peers, leaving the
// node unable to sync past the announced block. Only treat it as "already synced"
// when blockUpTo is known locally (present in our blocks table); otherwise surface
// an error so the caller moves on to the next peer.
//
// Note: this uses GetBlockExists, which is a local-existence check — it returns true
// for blocks on the main chain as well as for known off-chain (stale) blocks. That is
// intentional here: if we already have the announced block in any form, we have at
// least caught up to (or past) it and there is no value in asking another peer for it.
func (u *Server) handleNoNewHeaders(ctx context.Context, blockUpTo *model.Block) error {
	exists, err := u.blockchainClient.GetBlockExists(ctx, blockUpTo.Hash())
	if err != nil {
		return errors.NewProcessingError("[catchup][%s] peer returned no new headers and block existence check failed", blockUpTo.Hash().String(), err)
	}
	if !exists {
		return errors.NewNetworkInvalidResponseError("[catchup][%s] peer returned no new headers but target block is not known locally - peer may be on a dead fork", blockUpTo.Hash().String())
	}
	u.logger.Infof("[catchup][%s] no new blocks to fetch - target block already known locally", blockUpTo.Hash().String())
	return nil
}

// acquireCatchupLock ensures only one catchup runs at a time.
// Sets the catchup flag and initializes metrics.
//
// Parameters:
//   - ctx: Catchup context containing operation state
//
// Returns:
//   - error: If another catchup is already in progress
func (u *Server) acquireCatchupLock(ctx *CatchupContext) error {
	if !u.isCatchingUp.CompareAndSwap(false, true) {
		return errors.NewCatchupInProgressError("[catchup][%s] another catchup is currently in progress", ctx.blockUpTo.Hash().String())
	}

	// Initialize metrics (check for nil in tests)
	if prometheusCatchupActive != nil {
		prometheusCatchupActive.Set(1)
	}
	u.catchupAttempts.Add(1)

	// Store the active catchup context for status reporting
	u.activeCatchupCtxMu.Lock()
	u.activeCatchupCtx = ctx
	u.activeCatchupCtxMu.Unlock()

	// Reset progress counters
	u.blocksFetched.Store(0)
	u.blocksValidated.Store(0)

	return nil
}

// releaseCatchupLock releases the catchup lock and records metrics.
// Updates health check tracking and records success/failure metrics.
// If catchup failed, stores details in previousCatchupAttempt for dashboard display.
//
// Parameters:
//   - ctx: Catchup context containing operation state
//   - err: Pointer to error from catchup operation
func (u *Server) releaseCatchupLock(ctx *CatchupContext, err *error) {
	u.isCatchingUp.Store(false)
	if prometheusCatchupActive != nil {
		prometheusCatchupActive.Set(0)
	}

	// Reputation reporting decisions captured under the lock, executed after release.
	// We must NOT make gRPC calls while holding activeCatchupCtxMu: a slow or hung P2P
	// service would block the lock indefinitely, which in turn blocks GetCatchupStatus
	// (it RLocks the same mutex) and prevents the active catchup context from clearing.
	var (
		reportMalicious       bool
		reportPeerErr         bool
		reportIncompleteBlock bool
		reportCorruptBlock    bool
		peerID                string
		errorMsg              string
		incompleteBlockHash   string
		corruptBlockHash      string
		failedPeers           map[string]string
	)

	// Capture failure details for dashboard before clearing context
	u.activeCatchupCtxMu.Lock()
	if *err != nil && ctx != nil {
		// Determine error type based on error characteristics
		errorType := "unknown_error"
		errorMsg = (*err).Error()
		peerID = ctx.peerID
		isPeerError := true // Track if this is a peer-related error

		// TODO: all of these should be using error types, and not checking the strings (!)
		switch {
		case ctx.panicked || isLocalPanic(*err):
			// catchup() recovered a panic and set *err only to stop this function from recording
			// a success (BV-STARTUP-007). Or an errgroup goroutine in this catchup panicked
			// and recoverChildPanic returned its error (issue 4993). Or a validation in this
			// catchup waited in runOncePerBlock on a validation of the same block that panicked
			// on another goroutine, and got that panic's error. A panic is a bug in this node,
			// not evidence against the peer, so no case below may score it. It must come first:
			// the ERR_PROCESSING error would otherwise fall through to unknown_error with
			// isPeerError left true.
			errorType = "local_panic"
			isPeerError = false
		case isBlockCommitted(*err) || isSubtreeWritesNotLanded(*err):
			// tryQuickValidation aborted the run on one of its two markers
			// (bitcoin-sv/teranode#4978, bitcoin-sv/teranode#4987): a .subtree write for
			// the block did not land, or commitBlock's AddBlock stored the block, or may
			// have, and the run could not finish or rule out the commit. Both are this
			// node's own storage or its own blockchain service, never the peer's, and
			// isLocalCatchupFault already calls them local, so processCatchupChItem
			// charges no one for them.
			//
			// This case must come straight after the panic case. A block_committed
			// error is a ServiceError, which no code case below matches, so without it
			// the error fell to the text cases: a flattened gRPC deadline from our own blockchain service was
			// labelled local_context_cancelled only because of its wording, and a plain
			// connection failure to it was labelled network_error and charged to the
			// primary. It also precedes the storage case, which would otherwise take
			// subtree_writes_not_landed (a StorageError) under the generic
			// local_storage_fault label. Putting it this early shadows nothing
			// peer-attributable: both markers are set only around this node's own
			// .subtree writes, AddBlock and its existence probe, after
			// the block's subtree processing and coinbase checks have passed.
			if isBlockCommitted(*err) {
				errorType = "local_block_maybe_committed"
			} else {
				errorType = "local_subtree_writes_not_landed"
			}
			isPeerError = false
		case errors.Is(*err, errors.ErrStorageError):
			// A failed read or write of our own store — a torn, stale or mis-keyed
			// external transaction blob (issue 1439), a full disk — is this node's
			// fault, never the peer's. recordCatchupPeerFailure already exempts
			// storage errors, so this makes the terminal-error path agree with the
			// per-fetch one.
			//
			// This case must come first after the quick-validation marker case above,
			// and specifically ahead of the consensus
			// case below, because an error chain can carry both codes and errors.Is
			// walks the whole chain. The aerospike UTXO store wraps its own bins'
			// read failures — including a live client.Get on a paginated record —
			// and those inner StorageErrors used to be re-wrapped in TxInvalid. Any
			// such chain reaching here would be scored a validation_failure with
			// reportMalicious set, blaming an honest peer for our own store. It also
			// has to precede the IsNetworkError case, for the reason documented on
			// the ErrExternal case: IsNetworkError falls back to substring matching
			// and a truncated blob surfaces as "unexpected EOF", which would
			// otherwise be mislabelled a network error against the primary.
			//
			// Server.go's processCatchupChItem tests storage before it tests
			// isUnvalidatablePeerError, and validateBlocksOnChannel's malicious
			// report carries the same exemption, so this ordering is what keeps all
			// three classifiers from reaching opposite verdicts on the same error.
			errorType = "local_storage_fault"
			isPeerError = false
		case model.IsLaneParentUnjudged(*err):
			// At lanes this node could not judge a parent, from its lane index or its subtree
			// files. It is matched by its data marker, ahead of the cases that match on text.
			errorType = "local_lane_parent_unjudged"
			isPeerError = false
		case errors.Is(*err, errors.ErrServiceUnavailable):
			// A local service we depend on was unreachable — ours, not the peer's.
			// Moved above the consensus and IsNetworkError cases: it was previously
			// below both, so although it set isPeerError = false, any chain also
			// carrying a consensus code, or whose text tripped the network substring
			// match, never reached it and was charged to the peer anyway. The
			// aerospike batch-read timeout is the common producer.
			errorType = "local_service_unavailable"
			isPeerError = false
		case errors.Is(*err, errors.ErrContextCanceled):
			// Our own cancellation — a shutdown, or the catchup context being torn
			// down. Never the peer's doing. There was no case for this at all, so it
			// fell past every branch to "unknown_error" with isPeerError left true,
			// charging an honest primary for our own shutdown.
			//
			// Matched by CODE, not by errors.IsContextError, even though that helper
			// is what processCatchupChItem uses. IsContextError falls back to a
			// substring match over the rendered chain (errors.go Is, error_utils.go
			// IsContextError), so at this position it also swallowed every error
			// whose text merely CONTAINED "context canceled" or "context deadline
			// exceeded". fetchSubtreeFromPeer wraps a failed peer fetch as a
			// ServiceError naming the peer URL, so an HTTP deadline against a peer,
			// rolled up into the all-peers-failed ErrExternal, was scored
			// local_context_cancelled instead of peer_data_unavailable — the label
			// issue 1368 exists to make visible. The text-matched form still runs,
			// below ErrExternal where it can no longer take those labels.
			errorType = "local_context_cancelled"
			isPeerError = false
		case errors.Is(*err, errors.ErrBlockHeaderContext):
			// The parent-header run our own store returned was not anchored at the block's
			// parent, was not linked, or was too short for the median-time-past window (issue
			// #1467). Purely local: the serving peer had no part in producing it, so charging it
			// would demote an honest peer and tear down the session over our own state. Same
			// reasoning as the 1368 and 1031 fixes below.
			//
			// Must precede IsNetworkError and the strings.Contains cases, which match on message
			// text: IsNetworkError counts a message merely containing "http" or "eof" as a network
			// error, so an outer wrapper carrying a peer baseURL would reclassify this as a peer
			// error — exactly what this case exists to prevent.
			//
			// It must also precede the consensus case below, for the reason set out on the
			// storage case at the top of this switch: errors.Is walks the whole chain, so a
			// wrapper carrying both codes would otherwise be scored a validation_failure with
			// reportMalicious set. It sat below the consensus case until this change.
			errorType = "local_header_context_error"
			isPeerError = false
		case errors.Is(*err, errors.ErrStateError):
			// An authoritative FSM refusal (including operator IDLE) is local,
			// not an error to store against the peer. Earlier data-serving failures
			// remain attributable through the failedPeers drain below.
			errorType = "local_fsm_refusal"
			isPeerError = false
		case isUnboundTxInvalidVerdict(*err):
			// An invalid transaction in an unbound subtree list (bitcoin-sv/teranode#4844): corrupt
			// on the direct peer path, but on catch-up a consensus rejection, scored exactly like
			// the validation_failure case below. Must precede the corrupt case, which would
			// otherwise classify it corrupt_block_body and suppress the malicious report.
			errorType = "validation_failure"
			reportMalicious = true
		case errors.IsBlockCorrupt(*err):
			// Corrupt block body (bitcoin-sv/teranode#4692): classify for the dashboard but do NOT flag
			// the peer malicious and do NOT open a generic peer-error window here. The serving
			// peer was already struck via AddBanScore at the corrupt site, and the block is
			// re-downloaded; double-charging here would penalize a possibly-sole-source peer
			// twice. Must precede the ErrBlockInvalid case (corrupt uses a dedicated sentinel,
			// so it would not match it anyway).
			//
			// What the peer does carry from here is one generic catch-up failure charge below,
			// which feeds the reputation counters (services/blockchain/peer_registry.go's
			// RecordCatchupFailure path) — the only selection input this route takes — plus a
			// display-only diagnostic in LastCatchupError. No penalty window is opened, and that
			// is deliberate: the selection gates key on FullStoragePenaltyUntil, which belongs to
			// the block-incomplete fault and also demotes a "full" storage claim, so reusing it
			// for a peer that did deliver a body would record a storage contradiction that never
			// happened. Excluding a possibly-sole-source peer for a body an honest relay could
			// have corrupted also risks the self-isolation this work exists to prevent; the DoS
			// bound is the decaying +10 corrupt-body ban score already applied at the corrupt
			// site (bitcoin-sv/teranode#4692).
			errorType = "corrupt_block_body"
			isPeerError = false
			reportCorruptBlock = true
			corruptBlockHash = ctx.corruptBlockHash
		case isNettedRouteRefusal(*err):
			// A local netted-route refusal: the window has no verified checkpoint, or a quick
			// validation there is retried. Server.go scores it local through isLocalCatchupFault.
			// Matched by the data marker only these refusals carry (nettedRouteRefusalKey), not by
			// the word "checkpoint", and below the corrupt-body and unbound-tx cases, so a chain that
			// also carries one of those codes is scored by the code. It stays above every
			// text-matched case, because the wrapped cause of a retried quick validation can
			// contain "eof", "http" or "connection", and those cases charge the peer.
			errorType = "local_no_verified_checkpoint"
			isPeerError = false
		case isLocalHeaderCapRefusal(*err):
			// Our own header cap cut a list that starts at our locator, with every header one we
			// hold (handleExhaustedAncestorWalk). Matched by its data marker, like the case above.
			errorType = "local_header_cap"
			isPeerError = false
		case !isLocalCatchupFault(*err) && isInheritedInvalidError(*err):
			// The block is invalid only because this node holds its parent invalid. The serving
			// peer delivered an honest descendant of a block we condemned, so it is not reported
			// malicious and no peer-error text is stored. processCatchupChItem still records a
			// generic catch-up failure for it (reportCatchupFailureForError) and rotates away from
			// the peer. Must precede the consensus case below, which reports malicious.
			errorType = "inherited_invalid"
			isPeerError = false
		case !isLocalCatchupFault(*err) && (errors.Is(*err, errors.ErrBlockInvalid) || errors.Is(*err, errors.ErrTxInvalid)):
			// Gated on the same predicate validateBlocksOnChannel and
			// processCatchupChItem use, rather than on the case ordering above it.
			// The ordering already exempts storage and service-unavailable chains by
			// placing them first, but that only works for codes this switch happens
			// to have a case for, and it breaks the moment a case moves. Since this
			// branch sets reportMalicious, an error that any sibling classifier calls
			// local must not reach it. Making the exemption explicit is also what
			// lets the text-matched context case sit safely below here.
			errorType = "validation_failure"
			// Mark peer as malicious for validation failure (reported after unlock)
			reportMalicious = true
		case errors.Is(*err, errors.ErrBlockPolicyDeclined):
			// This node declined the block under its own local policy (excessiveblocksize). Entirely
			// our decision: the serving peer delivered the honest chain, so do not charge it — it may
			// be the sole source ahead (bitcoin-sv/teranode#4692). Its own code, so it is separable
			// from the retryable wait timeout in the case below, which processCatchupChItem must keep
			// retrying while it ends the cycle on this one. Must precede the ErrBlockError case: were
			// the decline ever to be re-wrapped in an ERR_BLOCK_ERROR chain, errors.Is walks the whole
			// chain and the wait-timeout label would otherwise shadow this one.
			errorType = "local_block_policy_decline"
			isPeerError = false
		case errors.Is(*err, errors.ErrBlockError):
			// A bare ERR_BLOCK_ERROR on the catchup path is now exactly one thing: the "given up
			// waiting on previous blocks" ordering timeout (BlockValidation.go's wait loop). It is a
			// LOCAL timing decision, not the serving peer's fault. The excessiveblocksize decline that
			// used to share this code moved to ERR_BLOCK_POLICY_DECLINED and is handled in the case
			// above; peer-attributable failures use dedicated sentinels (corrupt / invalid /
			// incomplete) handled further above. Do not charge the peer — it may be the sole source
			// ahead (bitcoin-sv/teranode#4692). Must follow the corrupt and invalid cases so it never
			// shadows a peer-attributable verdict.
			errorType = "local_block_wait_timeout"
			isPeerError = false
		case blockDataGoneFrom(*err) != nil:
			// Every peer asked answered 404 for a block's subtree data, which points at pruned
			// data rather than a failing peer. Must precede the ErrExternal case.
			errorType = "peer_data_gone"
			isPeerError = false
		case errors.Is(*err, errors.ErrExternal):
			// Every peer attempt failed to fetch subtree data. The individual failures
			// were already attributed to the peers that produced them
			// (recordCatchupPeerFailure), so charging the catchup primary here as well
			// would penalize a healthy peer for another peer's failure — the 0%-success
			// symptom in issue 1368. Must precede the IsNetworkError case: one peer's
			// connection error inside the chain would otherwise classify the whole
			// all-peers-failed error as a network error against the primary.
			errorType = "peer_data_unavailable"
			isPeerError = false
		case errors.IsContextError(*err):
			// The text-matched half of the context check, deliberately down here.
			// A context deadline that reaches us without a teranode error code —
			// context.DeadlineExceeded wrapped by a constructor that does not set
			// one — is still our own timeout and must not be charged to the primary,
			// which is what this case was added for. But it matches on rendered
			// text, so it belongs below every case that matches on a code: storage,
			// service-unavailable, header-context, consensus and ErrExternal all get
			// their own label first, and only an otherwise-unclassified context
			// error lands here. It stays above IsNetworkError, which matches "http"
			// and "eof" as substrings and would take it.
			errorType = "local_context_cancelled"
			isPeerError = false
		case isLocalProcessingFault(*err):
			// A ProcessingError with no peer code in its chain is this node's own fault,
			// e.g. conflict resolution missing a pruned counter-spend record. Below the
			// context case so that keeps its label, and above IsNetworkError and the
			// strings.Contains cases, which match on message text and would otherwise
			// store a processing error carrying a peer URL as the peer's.
			errorType = "local_processing_fault"
			isPeerError = false
		case hasErrorMarker(*err, nettedDeepForkRefusalKey):
			// A fork deeper than coinbase maturity on the netted route. preferNettedRouteForkRefusal
			// returns it as a peer fault so the peer is rotated, and that code would otherwise make
			// the IsNetworkError case below label it network_error. It stays a peer error.
			errorType = "coinbase_maturity_violation"
		case errors.IsNetworkError(*err):
			errorType = "network_error"
		case strings.Contains(errorMsg, "secret mining") || strings.Contains(errorMsg, "secretly mined"):
			errorType = "secret_mining"
		case strings.Contains(errorMsg, "coinbase maturity"):
			errorType = "coinbase_maturity_violation"
		case strings.Contains(errorMsg, "checkpoint"):
			errorType = "checkpoint_verification_failed"
		case strings.Contains(errorMsg, "connection") || strings.Contains(errorMsg, "timeout"):
			errorType = "connection_error"
		case strings.Contains(errorMsg, "block assembly is behind"):
			// Block assembly being behind is a local system error, not a peer error
			errorType = "local_system_not_ready"
			isPeerError = false
		case errors.IsTransientBlockIncomplete(*err):
			// Transient LOCAL catchup-ordering gap (unabsorbed parent, issue 1031). Shares the
			// ErrBlockIncomplete code, so this case must precede the generic one below. Abort
			// and retry another peer, but do NOT report a peer failure or open a full-storage
			// penalty window: the serving peer is honest and possibly the sole source ahead.
			errorType = "block_incomplete_transient"
			isPeerError = false
		case errors.Is(*err, errors.ErrBlockIncomplete):
			// Peer-attributable incomplete block: the peer served header work it could not back
			// with a full block body (e.g. seeded peer without full block data). Penalize so a
			// header-only non-deliverer stops holding top-tier sync eligibility.
			errorType = "block_incomplete"
			isPeerError = false
			reportIncompleteBlock = true
			incompleteBlockHash = ctx.incompleteBlockHash
		}

		ctx.failedPeersMu.Lock()
		if len(ctx.failedPeers) > 0 {
			failedPeers = make(map[string]string, len(ctx.failedPeers))
			for id, msg := range ctx.failedPeers {
				failedPeers[id] = msg
			}
		}
		ctx.failedPeersMu.Unlock()

		u.previousCatchupAttempt = &PreviousAttempt{
			PeerID:            ctx.peerID,
			PeerURL:           ctx.baseURL,
			TargetBlockHash:   ctx.blockUpTo.Hash().String(),
			TargetBlockHeight: ctx.blockUpTo.Height,
			ErrorMessage:      blockchain.SanitizeCatchupError(errorMsg), // served by Asset /catchup/status (bitcoin-sv/teranode#4855)
			ErrorType:         errorType,
			AttemptTime:       time.Now().UnixMilli(),
			DurationMs:        time.Since(ctx.startTime).Milliseconds(),
			BlocksValidated:   u.blocksValidated.Load(),
		}

		// Only store generic peer errors in the peer registry. Local system errors
		// and non-malicious incomplete-block reports use their own handling.
		if isPeerError {
			reportPeerErr = true
		} else {
			u.logger.Infof("[catchup][%s] Skipping generic peer error report for catchup error type: %s", ctx.blockUpTo.Hash().String(), errorType)
		}
	}

	// Clear the active catchup context
	u.activeCatchupCtx = nil
	u.activeCatchupCtxMu.Unlock()

	// Make the fire-and-forget reputation gRPC calls outside the lock with a bounded
	// context, so a stalled P2P service can neither hold activeCatchupCtxMu nor outlive
	// shutdown. These are best-effort; failures are logged inside the helpers.
	if reportMalicious || reportPeerErr || reportIncompleteBlock || reportCorruptBlock || len(failedPeers) > 0 {
		rpcCtx, cancel := context.WithTimeout(context.Background(), catchupReputationReportTimeout)
		defer cancel()

		// Charge each peer that actually failed to serve data, once, with its own
		// error text (issue 1368: a healthy peer used to carry another peer's 404).
		//
		// Accounting note: this charges a CatchupFailure without a paired
		// CatchupAttempt for the failing peer (only the primary gets a
		// reportCatchupAttempt call, at the start of catchup — see catchup.go's
		// call site). That is new to this change, and there is no precedent for it
		// in this package: the other sites that charge non-primary peers reach them
		// through catchup()/catchupFunc(), which calls reportCatchupAttempt
		// unconditionally, so those charges do have a paired attempt. Accepted
		// regardless, because CatchupAttempts/CatchupFailures are display/telemetry
		// counters, not reputation inputs (reputation is computed from the separate
		// Interaction* counters, which RecordCatchupFailureWithKind keeps internally
		// consistent). The tradeoff: the displayed attempts/failures ratio for a
		// fallback-only peer is not a rate.
		//
		// This loop is authoritative for every peer in failedPeers, including the
		// primary — deliberately, even though that means a peer which both failed
		// a subtree fetch mid-cycle AND caused the cycle's terminal error gets
		// charged twice for one attempt. An earlier version tried to skip the
		// primary here whenever the terminal error was a generic peer error, on
		// the assumption that Server.go's processCatchupChItem would charge it
		// once instead, using the terminal error. That assumption does not hold
		// for every terminal error shape: a genuinely local failure produced by
		// fetchAndStoreSubtreeAndSubtreeData (e.g. its "Local error fetching
		// subtree ... not retrying with other peers" wrap) is coded
		// ErrServiceError, which this switch has no specific case for (it falls
		// to the unknown_error default with isPeerError left true, unless it
		// happens to wrap a storage error, which the case above now catches), and
		// Server.go's ErrServiceError branch returns early WITHOUT ever calling
		// reportCatchupFailureForError. Skipping the primary here in that case
		// charged it zero times for a real subtree failure it caused — an
		// under-charge that hides a genuine failure entirely, which is worse
		// than an over-charge that is at least directionally accurate. Both
		// increments feed InteractionAttempts/InteractionFailures consistently
		// (see the peer registry), so the occasional double-charge is a
		// telemetry precision cost, not a reputation-math break. The two
		// exceptions are reportIncompleteBlock and reportCorruptBlock, guarded
		// below, where both charges live in this same function and the skip
		// carries no such cross-file risk.
		for failedPeerID, failedMsg := range failedPeers {
			if (reportIncompleteBlock || reportCorruptBlock) && failedPeerID == peerID {
				// The terminal verdict already charges the primary below: the
				// incomplete case via reportCatchupFailureWithKind with the more
				// specific catchupFailureKindBlockIncomplete (which drives a
				// documented incomplete-block penalty window a generic charge would
				// not), and the corrupt case via the single generic charge that
				// replaces the kinded one. Both calls are local to this function,
				// so — unlike the cross-file assumption described above — the skip
				// is safe. Still store the subtree-level error text so it isn't
				// lost; only the generic failure counter is skipped. On a corrupt
				// cycle the terminal corrupt message is written after this loop, so
				// it is the later write and wins in LastCatchupError — correct, the
				// terminal verdict is the more informative one.
				u.reportCatchupError(rpcCtx, failedPeerID, failedMsg)
				continue
			}

			u.reportCatchupFailure(rpcCtx, failedPeerID)
			u.reportCatchupError(rpcCtx, failedPeerID, failedMsg)
		}

		if reportMalicious {
			u.reportCatchupMalicious(rpcCtx, peerID, "validation_failure")
		}

		if reportPeerErr {
			u.reportCatchupError(rpcCtx, peerID, errorMsg)
		}

		if reportIncompleteBlock {
			u.reportCatchupFailureWithKind(rpcCtx, peerID, catchupFailureKindBlockIncomplete, incompleteBlockHash)
		}

		if reportCorruptBlock {
			// Exactly one reputation charge, of the same magnitude a kinded report would have
			// carried (the p2p side resolves every kind other than block_incomplete to a plain
			// RecordCatchupFailure), plus the peer-visible diagnostic written to LastCatchupError
			// and surfaced by the dashboard. No penalty window — see the corrupt case in the
			// classification switch above for why (bitcoin-sv/teranode#4692).
			u.reportCatchupFailure(rpcCtx, peerID)

			corruptMsg := "corrupt block body during catchup"
			if corruptBlockHash != "" {
				corruptMsg = "corrupt block body during catchup: " + corruptBlockHash
			}

			u.reportCatchupError(rpcCtx, peerID, corruptMsg)
		}
	}

	// Update catchup tracking for health checks
	u.catchupStatsMu.Lock()
	u.lastCatchupTime = time.Now()
	u.lastCatchupResult = *err == nil
	u.catchupStatsMu.Unlock()

	// Record catchup duration metric
	success := "true"
	if *err != nil {
		success = "false"
	} else {
		u.catchupSuccesses.Add(1)
	}

	if prometheusCatchupDuration != nil {
		prometheusCatchupDuration.WithLabelValues(ctx.baseURL, success).Observe(time.Since(ctx.startTime).Seconds())
	}
}

// recordCatchupPeerFailure attributes a data-serving failure to the peer that caused
// it, charging it against whichever catchup cycle is active when the call is made.
// Best-effort: with no cycle active the call is a no-op.
//
// errors.IsLocalError is checked here — not at each call site — so every caller
// gets the guard for free: a context cancellation (catchup abort / peer switch /
// shutdown landing mid-retry) or a local storage failure (subtreeStore.Set) is ours,
// not the peer's, and must never land an innocent peer in failedPeers.
//
// Attribution reads the server-wide u.activeCatchupCtx rather than taking a cycle
// from the caller. Two properties define the limits of that read, and both are worth
// re-checking before changing anything on this path.
//
// A catchup cycle outlives every fetch it starts. fetchAndStoreSubtreeData detaches
// its context (context.WithoutCancel) so an aborted fetch still finishes writing,
// but the goroutine stays inside the errgroup fetchSubtreeDataForBlock waits on,
// which blockWorker waits on, which catchup waits on before releaseCatchupLock
// clears the context. A slow peer can therefore delay the end of its cycle but can
// never outlive it. That delay is not a single subtree_data fetch timeout: the
// deadline is installed per call with no shared budget, and one subtree makes up to
// two calls per peer (a cache-bypass retry) across each alternative peer, so the
// drain ceiling is a multiple of that timeout — see fetchAndStoreSubtreeAndSubtreeData.
// The bound is larger in magnitude but still finite, so a failure raised by a
// catchup's own fetch is never charged to a later cycle nor dropped into a cleared
// context. Making any fetch on that path fire-and-forget breaks this and requires the
// cycle to be threaded from the caller instead — as would an injected
// fetchSubtreeDataForBlockFn that does not preserve that join.
// In adaptive-fetch optimistic mode the per-subtree fetch is skipped entirely, so on
// that branch there is nothing to join and the guarantee holds vacuously rather than
// by the join above.
//
// Not every caller is a catchup. RevalidateBlock reaches this path through
// fetchSubtreeDataForBlock on its own gRPC goroutine with no interlock against a
// running catchup, so its per-subtree failures land in whatever catchup cycle is
// active. releaseCatchupLock drains failedPeers only inside its *err != nil branch,
// so those failures are charged only if that concurrent cycle itself ends in error;
// a cycle that succeeds discards the map untouched and the RevalidateBlock failure is
// then charged to no one. When a failure is charged, it lands on the peer that
// returned it for that fetch, not on some other peer; that does not prove the peer
// deserves a reputational charge, because a peer that 404s subtree data the pruner
// removed did nothing wrong.
func (u *Server) recordCatchupPeerFailure(peerID string, err error) {
	if peerID == "" || err == nil || errors.IsLocalError(err) || isLocalProcessingFault(err) {
		return
	}

	u.activeCatchupCtxMu.RLock()
	catchupCtx := u.activeCatchupCtx
	u.activeCatchupCtxMu.RUnlock()

	if catchupCtx == nil {
		return
	}

	catchupCtx.failedPeersMu.Lock()
	defer catchupCtx.failedPeersMu.Unlock()

	if catchupCtx.failedPeers == nil {
		catchupCtx.failedPeers = make(map[string]string)
	}

	catchupCtx.failedPeers[peerID] = err.Error()
}

// fetchHeaders retrieves block headers from the peer using block locator pattern.
// Uses the headers_from_common_ancestor endpoint for efficient fetching.
// IMPORTANT: Headers should extend to at least a checkpoint when possible to ensure
// we can verify we're on the correct chain.
//
// Parameters:
//   - ctx: Context for cancellation
//   - catchupCtx: Catchup context to store results
//
// Returns:
//   - error: If fetching headers fails
func (u *Server) fetchHeaders(ctx context.Context, catchupCtx *CatchupContext) error {
	u.logger.Debugf("[catchup][%s] Step 1: Fetching headers from peer %s", catchupCtx.blockUpTo.Hash().String(), catchupCtx.baseURL)

	result, _, err := u.catchupGetBlockHeaders(ctx, catchupCtx.blockUpTo, catchupCtx.peerID, catchupCtx.baseURL)
	if err != nil {
		return errors.NewProcessingError("[catchup][%s] failed to get block headers", catchupCtx.blockUpTo.Hash().String(), err)
	}

	catchupCtx.headersFetchResult = result

	u.logger.Infof("[catchup][%s] Fetched %d headers from peer", catchupCtx.blockUpTo.Hash().String(), len(result.Headers))

	return nil
}

// findCommonAncestor locates the newest block that exists in both chains.
// Uses block locator pattern for O(log n) search efficiency.
//
// Parameters:
//   - ctx: Context for cancellation
//   - catchupCtx: Catchup context to store ancestor information
//
// Returns:
//   - error: If common ancestor cannot be found
func (u *Server) findCommonAncestor(ctx context.Context, catchupCtx *CatchupContext) error {
	u.logger.Debugf("[catchup][%s] Step 2: Finding common ancestor", catchupCtx.blockUpTo.Hash().String())

	// Headers from headers_from_common_ancestor endpoint are already in oldest-to-newest order
	peerHeaders := catchupCtx.headersFetchResult.Headers
	if len(peerHeaders) == 0 {
		return errors.NewProcessingError("[catchup][%s] no headers received from peer", catchupCtx.blockUpTo.Hash().String())
	}

	// Where the two chains diverge is a property of the accepted chain, so the baseline is
	// the blockchain store's tip — the same tip checkSecretMiningFromCommonAncestor weighs
	// against. It used to be the UTXO store's height, which is a counter refreshed
	// asynchronously on each block notification and can trail the accepted chain by an
	// unbounded amount while that subscription is starved or during bulk sync. Mixing the two
	// sources made the fork depth wrong in both directions: understated here (the ancestor was
	// pinned at the lagging height, and the depth measured from that same height), so a
	// genuinely too-deep fork could slip under the coinbase-maturity gate; and overstated in
	// the secret-mining check, which measures from the real tip, so an honest peer offering a
	// shallow fork could be accused of withholding a chain. Nothing here needs the ancestor's
	// UTXOs to be present — catchup validates forward and never unspends or rewinds.
	//
	// This is the only place the ancestor search, the fork-depth baseline and the work
	// comparison take their tip from: it is stashed on the context and handed to the later
	// steps rather than re-read, so all three measure against one fixed tip.
	// catchupGetBlockHeaders reads the tip too, earlier in this same catchup, but only to seed
	// the block locator and the startHash/startHeight it reports — neither feeds a decision
	// here, so a tip that moves between the two reads costs at most a locator that starts
	// lower than it needed to.
	_, bestMeta, err := u.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		// Our own RPC failed. ServiceError so the caller retries without charging the peer for
		// a local fault (see processCatchupChItem's ErrServiceError branch).
		return errors.NewServiceError("[catchup][%s] failed to read best block header for the common-ancestor search", catchupCtx.blockUpTo.Hash().String(), err)
	}

	currentHeight := bestMeta.Height
	catchupCtx.currentHeight = currentHeight
	catchupCtx.bestBlockMeta = bestMeta

	// Walk through peer's headers (oldest to newest) to find the last one we store. That is only
	// a candidate: a stored block can sit on a side branch we validated but never adopted, so
	// the ancestor is narrowed to our current chain below.
	commonAncestorIndex := -1
	var commonAncestorMeta *model.BlockHeaderMeta
	storedMetas := make([]*model.BlockHeaderMeta, 0, len(peerHeaders))
	stoppedAboveTip := false
	u.logger.Debugf("[catchup][%s] Checking %d peer headers for common ancestor (current height: %d)", catchupCtx.blockUpTo.Hash().String(), len(peerHeaders), currentHeight)

	// The walk ends in one of two ways: it stops on a header we do not hold, or one above our tip,
	// which is where the peer's list leaves what we hold, or it runs off the end of the list with every
	// header one we hold. Only the first is evidence of a fork; walkExhausted records the second.
	walkExhausted := true

	for i, header := range peerHeaders {
		// GetBlockHeader conveys both existence and height in a single RPC: a
		// not-found error means the block is absent from our chain (stop the search),
		// while any other error is a genuine failure.
		_, meta, err := u.blockchainClient.GetBlockHeader(ctx, header.Hash())
		if err != nil {
			if errors.Is(err, errors.ErrBlockNotFound) {
				u.logger.Debugf("[catchup][%s] Block %s not in our chain - stopping search", catchupCtx.blockUpTo.Hash().String(), header.Hash().String())
				walkExhausted = false

				break // Once we find a header we don't have, stop
			}

			return errors.NewProcessingError("[catchup][%s] failed to get header for block %s: %v", catchupCtx.blockUpTo.Hash().String(), header.Hash().String(), err)
		}

		// A candidate ancestor must be at or below our accepted tip. GetBlockHeader reports
		// any block held in the store, including one on a side chain we did not adopt, which
		// can sit above our tip — so without this the walk could pick an ancestor higher than
		// the chain we are measuring divergence from, tripping the invariant
		// checkSecretMiningFromCommonAncestor asserts. This is the same ceiling as before;
		// what changed is only where the height comes from.
		if meta.Height > currentHeight {
			u.logger.Debugf("[catchup][%s] Block %s at height %d is ahead of our tip %d - stopping search", catchupCtx.blockUpTo.Hash().String(), header.Hash().String(), meta.Height, currentHeight)
			stoppedAboveTip = true
			walkExhausted = false

			break
		}

		commonAncestorIndex = i // Keep updating to find the LAST match
		commonAncestorMeta = meta
		storedMetas = append(storedMetas, meta)
		u.logger.Debugf("[catchup][%s] Block %s exists in our chain at height %d (index %d)", catchupCtx.blockUpTo.Hash().String(), header.Hash().String(), meta.Height, i)
	}

	if commonAncestorIndex == -1 {
		return errors.NewNetworkInvalidResponseError("[catchup][%s] no common ancestor found in peer headers", catchupCtx.blockUpTo.Hash().String())
	}

	commonAncestorIndex, err = u.lastOnCurrentChain(ctx, catchupCtx, peerHeaders, storedMetas, bestMeta)
	if err != nil {
		return err
	}

	if commonAncestorIndex == -1 {
		// Our locator is built from our current chain, so an honest peer's reply starts on it,
		// unless our own chain reorged during the header fetch.
		return u.noAncestorOnCurrentChainError(ctx, catchupCtx, bestMeta)
	}

	commonAncestorMeta = storedMetas[commonAncestorIndex]

	// The common ancestor's metadata was already fetched during the walk above.
	commonAncestorHash := peerHeaders[commonAncestorIndex].Hash()

	// The ancestor and the stored headers after it must all be valid. Before the ancestor was
	// narrowed to our current chain, a stored invalid side block was itself the ancestor and
	// failed here. Now it sits after the ancestor, and accepting the offer would un-stamp our
	// blocks above the ancestor (step 9.6) before validation rejected the invalid block again.
	// Block validation relies on catchup aborting here for the invalid block's descendants.
	for i := commonAncestorIndex; i < len(storedMetas); i++ {
		if storedMetas[i].Invalid {
			return invalidStoredHeaderError(catchupCtx, peerHeaders[i:], storedMetas[i].Height, commonAncestorHash)
		}
	}

	// The height ceiling ended the ancestor search, not the offer, so stored headers above our tip
	// have not been checked yet. The same un-stamping applies: with s6..s10 valid and s11 invalid
	// on b5, against a tip at b10, the ancestor is b5 and step 9.6 would un-stamp b6..b10.
	if stoppedAboveTip {
		if err := u.rejectInvalidStoredHeader(ctx, catchupCtx, peerHeaders[len(storedMetas):], commonAncestorHash); err != nil {
			return err
		}
	}

	// The headers after the ancestor must form one chain built on it. Every later step assigns
	// heights as ancestor+1+index, so a first header built on some other stored block would be
	// validated at the wrong heights (checkpoint matching included), and a break further up would
	// only surface in the header cache. An honest peer serves every batch on the path back from
	// one fixed tip, so a break here is the peer's fault: NetworkInvalidResponse, charged to it.
	if commonAncestorIndex+1 < len(peerHeaders) {
		offered := peerHeaders[commonAncestorIndex+1:]
		if !catchup.ValidateChainConnection(offered, commonAncestorHash) {
			return errors.NewNetworkInvalidResponseError("[catchup][%s] headers offered after common ancestor %s do not link to common ancestor as one chain (first header %s has parent %s)", catchupCtx.blockUpTo.Hash().String(), commonAncestorHash.String(), offered[0].Hash().String(), offered[0].HashPrevBlock.String())
		}
	}

	// Calculate fork depth, only where the walk found the divergence. A list that ran out with every
	// header held ends where the peer, or our own header cap, stopped serving, not where the chains
	// part, so the distance from there to our tip is no fork depth.
	forkDepth := uint32(0)
	if !walkExhausted && commonAncestorMeta.Height < currentHeight {
		forkDepth = currentHeight - commonAncestorMeta.Height
	}

	catchupCtx.commonAncestorHash = commonAncestorHash
	catchupCtx.commonAncestorMeta = commonAncestorMeta
	catchupCtx.commonAncestorIndex = commonAncestorIndex
	catchupCtx.forkDepth = forkDepth
	catchupCtx.walkExhausted = walkExhausted

	u.logger.Infof("[catchup][%s] Found common ancestor: %s at height %d (index %d), fork depth: %d, ran out of headers: %t", catchupCtx.blockUpTo.Hash().String(), commonAncestorHash.String(), commonAncestorMeta.Height, commonAncestorIndex, forkDepth, walkExhausted)

	return nil
}

// rejectInvalidStoredHeader walks headers oldest to newest, up to the first one we do not store,
// and returns a BlockInvalidError for the first one stored marked invalid. A failed lookup is our
// own fault, so it is a ServiceError, which the caller retries without charging the peer.
func (u *Server) rejectInvalidStoredHeader(ctx context.Context, catchupCtx *CatchupContext, headers []*model.BlockHeader, commonAncestorHash *chainhash.Hash) error {
	for i, header := range headers {
		_, meta, err := u.blockchainClient.GetBlockHeader(ctx, header.Hash())
		if err != nil {
			if errors.Is(err, errors.ErrBlockNotFound) {
				return nil
			}

			return errors.NewServiceError("[catchup][%s] failed to get header for block %s", catchupCtx.blockUpTo.Hash().String(), header.Hash().String(), err)
		}

		if meta.Invalid {
			return invalidStoredHeaderError(catchupCtx, headers[i:], meta.Height, commonAncestorHash)
		}
	}

	return nil
}

// invalidStoredHeaderError is the abort for an offered header this node stores as invalid. offered
// starts at that header. The verdict is marked inherited only when the served headers prove the
// announced block descends from it: they link from the invalid header, one chain, up to the
// announced block. A short reply that stops before the announced block, or one with a break,
// proves nothing, so the peer stays chargeable. The same holds when the invalid header is the
// announced block itself.
func invalidStoredHeaderError(catchupCtx *CatchupContext, offered []*model.BlockHeader, height uint32, commonAncestorHash *chainhash.Hash) error {
	err := errors.NewBlockInvalidError("[catchup][%s] offered block %s at height %d (common ancestor %s) is marked invalid, not catching up", catchupCtx.blockUpTo.Hash().String(), offered[0].Hash().String(), height, commonAncestorHash.String())

	if !headersReachBlock(offered, catchupCtx.blockUpTo.Hash()) {
		return err
	}

	return markInheritedInvalid(err)
}

// headersReachBlock reports whether target is a strict descendant of headers[0] along headers: the
// headers link one chain from headers[0] and target is one of them after the first.
func headersReachBlock(headers []*model.BlockHeader, target *chainhash.Hash) bool {
	for i := 1; i < len(headers); i++ {
		if !headers[i].HashPrevBlock.IsEqual(headers[i-1].Hash()) {
			return false
		}

		if headers[i].Hash().IsEqual(target) {
			return true
		}
	}

	return false
}

// lastOnCurrentChain returns the index of the last header in the stored prefix of peerHeaders
// that is on our current chain, or -1 if none is. storedMetas[i] is the stored meta of
// peerHeaders[i].
//
// The last stored header is not enough. Take a local chain A0..A10 and a stored side branch
// S6..S9 on A5 that we validated but never adopted. A peer offering [A5, S6..S9, P10, P11] has
// every header up to S9 stored, so the walk alone picks S9, measures a fork depth of 1 instead
// of 5, and the mined_set clear un-stamps only A10 while A6..A9 are reorged out. The header-link
// checks cannot see it, because the side branch is linked internally.
//
// The stored prefix is a run of current-chain blocks followed by side-chain ones. The header
// fetch rejects a batch that does not link as one chain, and once a header leaves our current
// chain none of its descendants can rejoin it. So the answer is a binary search over that
// prefix, which costs about log2(n) chain checks and one in the common case where the last
// stored header is on our chain. If the prefix were not ordered that way, the search would
// still return a current-chain header whose successor is off it, and the link check after
// this call rejects any offer that does not build on what it returns.
func (u *Server) lastOnCurrentChain(ctx context.Context, catchupCtx *CatchupContext, peerHeaders []*model.BlockHeader, storedMetas []*model.BlockHeaderMeta, bestMeta *model.BlockHeaderMeta) (int, error) {
	onChain := func(i int) (bool, error) {
		if storedMetas[i].ID == bestMeta.ID {
			return true, nil
		}

		ok, err := u.blockchainClient.CheckBlockIsInCurrentChain(ctx, []uint32{storedMetas[i].ID})
		if err != nil {
			// Our own RPC failed, so the caller retries without charging the peer.
			return false, errors.NewServiceError("[catchup][%s] failed to check whether block %s is on our current chain", catchupCtx.blockUpTo.Hash().String(), peerHeaders[i].Hash().String(), err)
		}

		return ok, nil
	}

	last := len(storedMetas) - 1

	ok, err := onChain(last)
	if err != nil {
		return -1, err
	}

	if ok {
		return last, nil
	}

	ok, err = onChain(0)
	if err != nil {
		return -1, err
	}

	if !ok {
		return -1, nil
	}

	// Invariant: lo is on our current chain, hi is not.
	lo, hi := 0, last
	for hi-lo > 1 {
		mid := lo + (hi-lo)/2

		ok, err := onChain(mid)
		if err != nil {
			return -1, err
		}

		if ok {
			lo = mid
		} else {
			hi = mid
		}
	}

	u.logger.Infof("[catchup][%s] Last stored offered header %s is on a side branch, common ancestor narrowed to %s on our current chain", catchupCtx.blockUpTo.Hash().String(), peerHeaders[last].Hash().String(), peerHeaders[lo].Hash().String())

	return lo, nil
}

// noAncestorOnCurrentChainError returns the error for an offer whose stored prefix holds no
// block on our current chain. The block locator is built from one block on our current chain,
// headersFetchResult.StartHash, so an honest peer's reply starts on that chain. If StartHash is
// still on our current chain, the reply is the peer's fault. If it is not, our own chain
// reorged during the header fetch and the offer may be honest, so the error is a ServiceError:
// the caller retries and the peer is not charged.
func (u *Server) noAncestorOnCurrentChainError(ctx context.Context, catchupCtx *CatchupContext, bestMeta *model.BlockHeaderMeta) error {
	target := catchupCtx.blockUpTo.Hash().String()
	peerFault := errors.NewNetworkInvalidResponseError("[catchup][%s] no common ancestor on our current chain found in peer headers", target)

	if catchupCtx.headersFetchResult == nil || catchupCtx.headersFetchResult.StartHash == nil {
		return peerFault
	}

	startHash := catchupCtx.headersFetchResult.StartHash

	_, startMeta, err := u.blockchainClient.GetBlockHeader(ctx, startHash)
	if err != nil {
		return errors.NewServiceError("[catchup][%s] failed to read locator start block %s", target, startHash.String(), err)
	}

	if startMeta.ID == bestMeta.ID {
		return peerFault
	}

	onChain, err := u.blockchainClient.CheckBlockIsInCurrentChain(ctx, []uint32{startMeta.ID})
	if err != nil {
		return errors.NewServiceError("[catchup][%s] failed to check whether locator start block %s is on our current chain", target, startHash.String(), err)
	}

	if onChain {
		return peerFault
	}

	return errors.NewServiceError("[catchup][%s] no common ancestor on our current chain found in peer headers, but our chain reorged away from locator start block %s during the header fetch, retrying", target, startHash.String())
}

// validateForkDepth ensures the fork doesn't exceed coinbase maturity limits.
// Prevents deep reorganizations that could invalidate spent coinbase outputs.
//
// Parameters:
//   - catchupCtx: Catchup context with fork depth information
//
// Returns:
//   - error: If fork depth exceeds coinbase maturity
func (u *Server) validateForkDepth(catchupCtx *CatchupContext) error {
	u.logger.Debugf("[catchup][%s] Step 3: Validating fork depth against coinbase maturity", catchupCtx.blockUpTo.Hash().String())

	// Reject only when fork depth strictly exceeds CoinbaseMaturity. A reorg of depth d
	// invalidates a coinbase at height G iff G >= H - d + 1; for that coinbase to have
	// been spent in the old chain we need G + CoinbaseMaturity <= H, which has a solution
	// only when d > CoinbaseMaturity. So d == CoinbaseMaturity is safe (no matured
	// coinbase in the reorged range can yet have been spent), and `>` is the correct
	// operator here, not `>=`. See issue #4592.
	if catchupCtx.forkDepth > uint32(u.settings.ChainCfgParams.CoinbaseMaturity) {
		u.logger.Errorf("[catchup][%s] fork depth (%d blocks) exceeds coinbase maturity (%d blocks)", catchupCtx.blockUpTo.Hash().String(), catchupCtx.forkDepth, u.settings.ChainCfgParams.CoinbaseMaturity)

		// Record malicious attempt
		u.recordMaliciousAttempt(catchupCtx.peerID, "coinbase_maturity_violation")

		// Record error metric
		if prometheusCatchupErrors != nil {
			prometheusCatchupErrors.WithLabelValues(catchupCtx.peerID, "coinbase_maturity_violation").Inc()
		}

		return errors.NewServiceError("[catchup][%s] fork depth (%d) exceeds coinbase maturity (%d)", catchupCtx.blockUpTo.Hash().String(), catchupCtx.forkDepth, u.settings.ChainCfgParams.CoinbaseMaturity)
	}

	u.logger.Infof("[catchup][%s] Fork depth %d is within coinbase maturity limit of %d", catchupCtx.blockUpTo.Hash().String(), catchupCtx.forkDepth, u.settings.ChainCfgParams.CoinbaseMaturity)

	return nil
}

// validateForkBelowCheckpoint applies bitcoin-sv's bad-fork-prior-to-checkpoint rule to the
// offered chain: its first block after the common ancestor must not sit below a checkpoint the
// tip has reached. Checked on headers, as bitcoin-sv does, so a block of such a chain that is
// already stored is refused with the rest rather than skipped as known.
func (u *Server) validateForkBelowCheckpoint(catchupCtx *CatchupContext) error {
	if catchupCtx.commonAncestorMeta == nil || catchupCtx.bestBlockMeta == nil {
		return nil
	}

	firstForkHeight := catchupCtx.commonAncestorMeta.Height + 1
	if !model.ForkBelowCheckpoint(u.settings.ChainCfgParams.Checkpoints, firstForkHeight, catchupCtx.bestBlockMeta.Height) {
		return nil
	}

	u.logger.Errorf("[catchup][%s] bad-fork-prior-to-checkpoint: chain forks at height %d, below a checkpoint the tip (height %d) has passed", catchupCtx.blockUpTo.Hash().String(), firstForkHeight, catchupCtx.bestBlockMeta.Height)

	u.recordMaliciousAttempt(catchupCtx.peerID, "bad_fork_prior_to_checkpoint")

	if prometheusCatchupErrors != nil {
		prometheusCatchupErrors.WithLabelValues(catchupCtx.peerID, "bad_fork_prior_to_checkpoint").Inc()
	}

	// The peer's fault, as for a header that contradicts a checkpoint: a ServiceError would read
	// as a local fault, and the same peer would be asked for the same chain again.
	return errors.NewNetworkInvalidResponseError("[catchup][%s] bad-fork-prior-to-checkpoint: chain forks at height %d, below a checkpoint the tip (height %d) has passed", catchupCtx.blockUpTo.Hash().String(), firstForkHeight, catchupCtx.bestBlockMeta.Height)
}

// catchupCircuitBreaker returns the circuit breaker catchupGetBlockHeaders uses for the peer, nil
// when there are none.
func (u *Server) catchupCircuitBreaker(peerID, baseURL string) *catchup.CircuitBreaker {
	if u.peerCircuitBreakers == nil {
		return nil
	}

	identifier := peerID
	if identifier == "" {
		identifier = baseURL
	}

	return u.peerCircuitBreakers.GetBreaker(identifier)
}

// validateStoredTargetBelowCheckpoint applies the checkpoint fork rule to a catchup target that
// is already stored, as ValidateBlock does for a stored hash: one below a checkpoint the tip has
// passed that is not on the main chain is refused, and the peer charged, as
// validateForkBelowCheckpoint refuses an offered chain. A target that is not stored passes; the
// fork checks after the header fetch cover it.
func (u *Server) validateStoredTargetBelowCheckpoint(ctx context.Context, catchupCtx *CatchupContext) error {
	if u.settings.ChainCfgParams == nil || len(u.settings.ChainCfgParams.Checkpoints) == 0 {
		return nil
	}

	hash := catchupCtx.blockUpTo.Hash()

	header, meta, err := u.blockchainClient.GetBlockHeader(ctx, hash)
	if err != nil {
		if errors.Is(err, errors.ErrBlockNotFound) || errors.Is(err, errors.ErrNotFound) {
			return nil
		}

		return errors.NewServiceError("[catchup][%s] failed to get the stored target for the checkpoint fork rule", hash.String(), err)
	}

	if meta == nil || meta.Invalid {
		return nil
	}

	if err = u.blockValidation.rejectStoredForkBelowCheckpoint(ctx, header, meta.Height); err != nil {
		if !errors.Is(err, errors.ErrBlockInvalid) {
			return err
		}

		u.logger.Errorf("[catchup][%s] %v", hash.String(), err)

		u.recordMaliciousAttempt(catchupCtx.peerID, "bad_fork_prior_to_checkpoint")

		if prometheusCatchupErrors != nil {
			prometheusCatchupErrors.WithLabelValues(catchupCtx.peerID, "bad_fork_prior_to_checkpoint").Inc()
		}

		return errors.NewNetworkInvalidResponseError("[catchup][%s] bad-fork-prior-to-checkpoint: the stored target at height %d is below a checkpoint the tip has passed and is not on the main chain", hash.String(), meta.Height)
	}

	return nil
}

// checkSecretMining detects if the peer withheld blocks (secret mining attack).
// Delegates to checkSecretMiningFromCommonAncestor for the actual check.
//
// Parameters:
//   - ctx: Context for cancellation
//   - catchupCtx: Catchup context with ancestor information
//
// Returns:
//   - error: If secret mining is detected
func (u *Server) checkSecretMining(ctx context.Context, catchupCtx *CatchupContext) error {
	u.logger.Debugf("[catchup][%s] Step 4: Checking for secret mining", catchupCtx.blockUpTo.Hash().String())

	// A window that ends on the next hardcoded checkpoint offers the chain consensus requires up to
	// that height, so a prefix of it no heavier than ours is not a withheld chain.
	if catchupCtx.headersFetchResult != nil && catchupCtx.headersFetchResult.EndsOnCheckpoint {
		return nil
	}

	// The headers the peer offers beyond the common ancestor form the candidate chain
	// whose cumulative work we weigh against our local chain. Not yet filtered at this
	// point, so slice directly after the common ancestor index.
	return u.checkSecretMiningFromCommonAncestor(ctx, catchupCtx.blockUpTo, catchupCtx.peerID, catchupCtx.baseURL, catchupCtx.commonAncestorHash, catchupCtx.commonAncestorMeta, catchupCtx.bestBlockMeta, offeredHeadersAfterAncestor(catchupCtx))
}

// offeredHeadersAfterAncestor returns the peer's headers after the common ancestor: the
// candidate chain whose cumulative work is weighed against ours.
func offeredHeadersAfterAncestor(catchupCtx *CatchupContext) []*model.BlockHeader {
	if catchupCtx.headersFetchResult == nil {
		return nil
	}

	peerHeaders := catchupCtx.headersFetchResult.Headers
	if catchupCtx.commonAncestorIndex >= 0 && catchupCtx.commonAncestorIndex+1 < len(peerHeaders) {
		return peerHeaders[catchupCtx.commonAncestorIndex+1:]
	}

	return nil
}

// offeredChainHasLessWork reports whether the chain the peer offers through the announced
// block carries less cumulative work than our best tip. Such a chain can never become the
// best tip, so fetching it only writes transactions that no main-chain block holds, and a
// child of one of them would then be accepted into the pool alone (issue 2067). SV Node and
// Bitcoin Core both skip such a peer and process an unrequested block only with at least as
// much work. Equal work is still fetched, matching both.
//
// The test applies only when the header fetch reached the announced block. The fetch may run
// past it, up to the peer's registry tip, and the whole list is weighed: work only grows along
// a linked chain, so a full list lighter than our tip means the chain through the announced
// block is lighter too. A fetch that stopped on a cap before the announced block holds only a
// prefix, whose work says nothing about the tip, and refusing on it would wedge a heavier fork
// longer than the cap. Without a tip or an ancestor to weigh, it returns false and leaves the
// run to the existing checks.
//
// findCommonAncestor has already checked that the list links from the common ancestor, so the
// list cannot weigh less than the chain it claims to be by skipping a block.
func (u *Server) offeredChainHasLessWork(catchupCtx *CatchupContext) bool {
	bestMeta := catchupCtx.bestBlockMeta
	if bestMeta == nil || catchupCtx.commonAncestorMeta == nil || catchupCtx.commonAncestorHash == nil ||
		catchupCtx.headersFetchResult == nil || !catchupCtx.headersFetchResult.ReachedTarget {
		return false
	}

	offeredHeaders := offeredHeadersAfterAncestor(catchupCtx)
	if len(offeredHeaders) == 0 {
		return false
	}

	localWork := new(big.Int).SetBytes(bestMeta.ChainWork)
	offeredWork := offeredChainWork(catchupCtx.commonAncestorMeta, offeredHeaders)

	if offeredWork.Cmp(localWork) >= 0 {
		return false
	}

	u.logger.Infof("[catchup][%s] peer %s offers a chain with less work than our best tip at height %d (fork from height %d, %d headers), not fetching it", catchupCtx.blockUpTo.Hash().String(), catchupCtx.peerID, bestMeta.Height, catchupCtx.commonAncestorMeta.Height, len(offeredHeaders))

	return true
}

// filterHeaders filters headers to only those after the common ancestor that we don't have.
// Removes headers we already have in our blockchain to avoid redundant processing.
//
// Parameters:
//   - ctx: Context for cancellation
//   - catchupCtx: Catchup context with headers to filter
//
// Returns:
//   - error: If filtering fails
func (u *Server) filterHeaders(ctx context.Context, catchupCtx *CatchupContext) error {
	u.logger.Debugf("[catchup][%s] Step 5: Filtering headers to process", catchupCtx.blockUpTo.Hash().String())

	peerHeaders := catchupCtx.headersFetchResult.Headers
	if len(peerHeaders) == 0 {
		return errors.NewProcessingError("[catchup][%s] no headers to filter", catchupCtx.blockUpTo.Hash().String())
	}

	// Take everything after the common ancestor. The ancestor is the last offered header on our
	// current chain, so the headers after it can still include stored side blocks. The block fetch
	// trims the stored-valid ones before it requests anything (see storedHeaderPrefix).
	if catchupCtx.commonAncestorIndex < 0 || catchupCtx.commonAncestorIndex >= len(peerHeaders) {
		return errors.NewProcessingError("[catchup][%s] invalid common ancestor index: %d", catchupCtx.blockUpTo.Hash().String(), catchupCtx.commonAncestorIndex)
	}

	// Extract headers after common ancestor (commonAncestorIndex+1 onwards)
	headersToProcess := make([]*model.BlockHeader, 0)
	if catchupCtx.commonAncestorIndex+1 < len(peerHeaders) {
		headersToProcess = peerHeaders[catchupCtx.commonAncestorIndex+1:]
	}

	catchupCtx.blockHeaders = headersToProcess

	u.logger.Infof("[catchup][%s] Taking %d headers after common ancestor (index %d)", catchupCtx.blockUpTo.Hash().String(), len(headersToProcess), catchupCtx.commonAncestorIndex)

	return nil
}

// buildHeaderCache builds the header chain cache for efficient validation.
// Pre-computes validation headers to reduce database queries during block validation.
//
// Parameters:
//   - catchupCtx: Catchup context with headers to cache
//
// Returns:
//   - error: If cache building fails
func (u *Server) buildHeaderCache(catchupCtx *CatchupContext) error {
	u.logger.Debugf("[catchup][%s] Step 6: Building header chain cache", catchupCtx.blockUpTo.Hash().String())

	// Verify first header connects to common ancestor. findCommonAncestor already rejects a
	// mis-linked offer; this guards the cache against being built from headers that bypassed it.
	if len(catchupCtx.blockHeaders) > 0 {
		firstHeaderParent := catchupCtx.blockHeaders[0].HashPrevBlock
		if !firstHeaderParent.IsEqual(catchupCtx.commonAncestorHash) {
			return errors.NewNetworkInvalidResponseError("[catchup][%s] first header parent %s does not link to common ancestor %s", catchupCtx.blockUpTo.Hash().String(), firstHeaderParent.String(), catchupCtx.commonAncestorHash.String())
		}
	}

	// Build the cache
	if err := u.headerChainCache.BuildFromHeaders(catchupCtx.blockHeaders, u.settings.BlockValidation.PreviousBlockHeaderCount); err != nil {
		return errors.NewNetworkInvalidResponseError("[catchup][%s] failed to build header chain cache: %v", catchupCtx.blockUpTo.Hash().String(), err)
	}

	u.logger.Infof("[catchup][%s] Built header chain cache with %d headers", catchupCtx.blockUpTo.Hash().String(), len(catchupCtx.blockHeaders))

	// Record metric
	if len(catchupCtx.blockHeaders) > 0 && prometheusCatchupHeadersFetched != nil {
		prometheusCatchupHeadersFetched.WithLabelValues(catchupCtx.baseURL).Add(float64(len(catchupCtx.blockHeaders)))
	}

	return nil
}

// verifyCheckpointsInHeaderChain verifies that any checkpoints within our header range match.
// This ensures we're on the correct chain before proceeding with catchup.
//
// Parameters:
//   - catchupCtx: Catchup context with block information
//
// Returns:
//   - error: If checkpoint verification fails
func (u *Server) verifyCheckpointsInHeaderChain(catchupCtx *CatchupContext) error {
	catchupCtx.useQuickValidation = false
	catchupCtx.provenWithQuickValidationOff = false

	// A store that nets below the checkpoint (utxoset) takes those blocks only through quick
	// validation, so it ignores the setting. With the setting off the checkpoints are still
	// verified, so a block whose quick validation already started can be finished.
	allowed := u.settings.BlockValidation.QuickValidateBelowCheckpoint || utxo.NetsBelowCheckpoint(u.utxoStore)

	// Get checkpoints from catchup context
	if len(catchupCtx.checkpoints) == 0 {
		u.logger.Debugf("[catchup][%s] No checkpoints configured", catchupCtx.blockUpTo.Hash().String())
		return nil // No checkpoints to verify
	}

	// Cannot verify checkpoints if there's a fork
	if catchupCtx.forkDepth > 0 {
		u.logger.Debugf("[catchup][%s] Fork detected (depth %d), checkpoint verification not applicable", catchupCtx.blockUpTo.Hash().String(), catchupCtx.forkDepth)
		return nil // Fork handling takes precedence
	}

	// Calculate the height range - much simpler now since headers are sequential with no gaps
	if len(catchupCtx.blockHeaders) == 0 {
		u.logger.Debugf("[catchup][%s] No headers to verify", catchupCtx.blockUpTo.Hash().String())
		return nil
	}

	// Verify checkpoints and determine if quick validation can be used
	checkpointsChecked, err := u.verifyCheckpointsAgainstHeaders(catchupCtx)
	if err != nil {
		if !allowed {
			// With quick validation off a mismatch never stopped catch-up; full validation judges it.
			return nil
		}

		return err
	}

	if checkpointsChecked > 0 && !allowed {
		catchupCtx.provenWithQuickValidationOff = true
	} else if checkpointsChecked > 0 {
		u.logger.Infof("[catchup][%s] Successfully verified %d checkpoint(s) in header chain", catchupCtx.blockUpTo.Hash().String(), checkpointsChecked)
		catchupCtx.useQuickValidation = true // enabled: BlockAssembly sync check added in tryQuickValidation
	}

	return nil
}

// validateHeaderWindow runs the checks on the fetched header window that need no block body, in
// sequence: the DAA (difficulty adjustment algorithm) check, which reports a peer that serves a
// low-difficulty chain, and then the netted-route refusal of a window without a verified
// checkpoint, which is a local fault and reports no peer.
func (u *Server) validateHeaderWindow(ctx context.Context, catchupCtx *CatchupContext) error {
	if err := u.validateCatchupHeaderDifficulty(ctx, catchupCtx); err != nil {
		return err
	}

	return u.refuseNettedRouteWindowWithoutCheckpoint(catchupCtx)
}

// nettedRouteFirstBlock reports whether the first block after the common ancestor is on the
// netted route (mustStayOnQuickValidationAt), and that block's height.
func (u *Server) nettedRouteFirstBlock(catchupCtx *CatchupContext) (uint32, bool) {
	if u.blockValidation == nil || catchupCtx.commonAncestorMeta == nil {
		return 0, false
	}

	first := catchupCtx.commonAncestorMeta.Height + 1

	return first, u.blockValidation.mustStayOnQuickValidationAt(first)
}

// refuseNettedRouteFork refuses a fork whose first block is on the netted route, as the peer's
// fault (a NetworkInvalidResponseError, as for a header that contradicts a checkpoint: a bare
// ProcessingError is a local fault and charges no peer). verifyCheckpointsInHeaderChain does not
// check a fork, so none of its blocks can be quick validated, and on this route no block can take
// another route. The fork is off the checkpointed chain: on this route each block this node holds below the checkpoint was
// written through quick validation under a verified checkpoint at or above it, or through the
// legacy route under a header proof that ends at a checkpoint, so a different block at the same
// height is not an ancestor of that checkpoint. Refused before the mined_set clear and before any
// block body is fetched.
func (u *Server) refuseNettedRouteFork(catchupCtx *CatchupContext) error {
	if catchupCtx.forkDepth == 0 {
		return nil
	}

	first, netted := u.nettedRouteFirstBlock(catchupCtx)
	if !netted {
		return nil
	}

	return errors.NewNetworkInvalidResponseError("[catchup][%s] peer serves a fork of depth %d from height %d, below the hardcoded checkpoint, and a netting UTXO store takes those blocks only on the checkpointed chain", catchupCtx.blockUpTo.Hash().String(), catchupCtx.forkDepth, first)
}

// preferNettedRouteForkRefusal returns refuseNettedRouteFork's refusal in place of err when the
// fork is on the netted route, and err otherwise. err is validateForkDepth's rejection, its only
// error. That check has already reported the peer malicious, but it returns a ServiceError,
// which processCatchupChItem reads as a local fault (isLocalCatchupFault): it reports no peer
// failure, keeps the same sync peer and retries the same hash. On the netted
// route the fork is the peer's fault at any depth, so the refusal, a NetworkInvalidResponseError,
// is returned instead, and the peer is rotated as it is for a shallower netted fork. The
// refusal carries nettedDeepForkRefusalKey, so releaseCatchupLock still labels it
// coinbase_maturity_violation, and its message names the fork depth.
//
// The peer is therefore charged more here than for the same fork off the netted route. Both get
// validateForkDepth's malicious report. This route adds the catch-up failure charge and the
// rotation signal processCatchupChItem sends for every peer fault. That is intended: the
// rotation is what this swap is for, and processCatchupChItem gives no rotation without the
// charge. Off the netted route the ServiceError gets neither, which is upstream behaviour this
// change leaves alone.
func (u *Server) preferNettedRouteForkRefusal(catchupCtx *CatchupContext, err error) error {
	refusal := u.refuseNettedRouteFork(catchupCtx)
	if refusal == nil {
		return err
	}

	u.logger.Warnf("[catchup][%s] fork deeper than coinbase maturity is on the netted route, refused as the peer's fault: %v", catchupCtx.blockUpTo.Hash().String(), err)

	var marked *errors.Error
	if errors.As(refusal, &marked) {
		marked.SetData(nettedDeepForkRefusalKey, true)
	}

	return refusal
}

// nettedDeepForkRefusalKey is the error-data key preferNettedRouteForkRefusal sets on the
// refusal it returns in place of validateForkDepth's rejection.
const nettedDeepForkRefusalKey = "netted_deep_fork_refusal"

// nettedRouteRefusalKey is the error-data key newNettedRouteRefusal sets on each local refusal of
// the netted route: the window without a verified checkpoint (here and in tryQuickValidation),
// the retried quick validation, and processBlockFound's block with no header proof yet.
// releaseCatchupLock scores an error that carries it, and is a local fault, as
// local_no_verified_checkpoint (isNettedRouteRefusal). It is a marker on the error rather than
// text in the message, so no other error can match it by its wording.
const nettedRouteRefusalKey = "netted_route_refusal"

// newNettedRouteRefusal builds a local refusal of the netted route: a ServiceError, so no peer is
// charged, marked with nettedRouteRefusalKey. Pass a cause as the last parameter, as for
// errors.NewServiceError.
func newNettedRouteRefusal(message string, params ...interface{}) *errors.Error {
	err := errors.NewServiceError(message, params...)
	err.SetData(nettedRouteRefusalKey, true)

	return err
}

// isNettedRouteRefusal reports whether err is a local refusal of the netted route: a local fault
// with a link in its chain, within hasErrorMarker's depth bound, that newNettedRouteRefusal built.
func isNettedRouteRefusal(err error) bool {
	if err == nil || !isLocalCatchupFault(err) {
		return false
	}

	return hasErrorMarker(err, nettedRouteRefusalKey)
}

// refuseNettedRouteWindowWithoutCheckpoint refuses a window on the netted route whose first block
// has no verified checkpoint at or above it, as a local fault (a ServiceError). An honest peer
// that is still syncing, or a blockUpTo below the next checkpoint, gives such a window, so no
// peer is charged, and the per-block attempt cap bounds the retries. tryQuickValidation makes the
// same refusal for each block; this one stops the catch-up before a block body is fetched.
func (u *Server) refuseNettedRouteWindowWithoutCheckpoint(catchupCtx *CatchupContext) error {
	if catchupCtx.forkDepth > 0 || len(catchupCtx.blockHeaders) == 0 {
		return nil
	}

	first, netted := u.nettedRouteFirstBlock(catchupCtx)
	if !netted {
		return nil
	}

	if catchupCtx.useQuickValidation && catchupCtx.highestCheckpointHeight >= first {
		return nil
	}

	return newNettedRouteRefusal("[catchup][%s] block at height %d is below the hardcoded checkpoint on a netting UTXO store and can only be quick validated, but this catch-up window holds no verified checkpoint above it", catchupCtx.blockUpTo.Hash().String(), first)
}

// verifyCheckpointsAgainstHeaders verifies checkpoints against the fetched headers
// and determines the highest checkpoint height for quick validation eligibility.
//
// Parameters:
//   - catchupCtx: Catchup context with headers and checkpoints to verify
//
// Returns:
//   - int: Number of checkpoints successfully verified
//   - error: If checkpoint verification fails (hash mismatch)
func (u *Server) verifyCheckpointsAgainstHeaders(catchupCtx *CatchupContext) (int, error) {
	// Track the highest checkpoint height actually verified (hash-matched) in this run.
	// Quick validation eligibility must be bound to what was genuinely proven this run,
	// not to the highest checkpoint in the globally configured list - a checkpoint that
	// is merely configured but falls outside the current catchup range (or is never
	// reached by the loop below) provides no cryptographic guarantee for this session.
	var highestVerifiedCheckpointHeight uint32

	firstBlockHeight := catchupFirstBlockHeight(catchupCtx)
	lastBlockHeight := firstBlockHeight + uint32(len(catchupCtx.blockHeaders)) - 1

	u.logger.Debugf("[catchup][%s] Verifying checkpoints in height range %d-%d (common ancestor at %d)", catchupCtx.blockUpTo.Hash().String(), firstBlockHeight, lastBlockHeight, catchupCtx.commonAncestorMeta.Height)

	checkpointsChecked := 0
	for _, checkpoint := range catchupCtx.checkpoints {
		checkpointHeight := uint32(checkpoint.Height)

		// Skip checkpoints at or below the common ancestor height
		if checkpointHeight <= catchupCtx.commonAncestorMeta.Height {
			u.logger.Debugf("[catchup][%s] Skipping checkpoint at height %d (at/below common ancestor height %d)", catchupCtx.blockUpTo.Hash().String(), checkpointHeight, catchupCtx.commonAncestorMeta.Height)
			continue
		}

		// Check if checkpoint is within our header range
		if checkpointHeight >= firstBlockHeight && checkpointHeight <= lastBlockHeight {
			// Calculate the index in blockHeaders (simple sequential calculation)
			headerIndex := checkpointHeight - firstBlockHeight
			if int(headerIndex) >= len(catchupCtx.blockHeaders) {
				return 0, errors.NewProcessingError("[catchup][%s] internal error: checkpoint height %d maps to invalid header index %d", catchupCtx.blockUpTo.Hash().String(), checkpointHeight, headerIndex)
			}

			headerHash := catchupCtx.blockHeaders[headerIndex].Hash()
			if !headerHash.IsEqual(checkpoint.Hash) {
				// CRITICAL: Checkpoint hash mismatch - we're on the wrong chain!
				return 0, errors.NewNetworkInvalidResponseError("[catchup][%s] CHECKPOINT VERIFICATION FAILED: checkpoint at height %d requires hash %s but got %s - stopping catchup", catchupCtx.blockUpTo.Hash().String(), checkpointHeight, checkpoint.Hash.String(), headerHash.String())
			}

			u.logger.Infof("[catchup][%s] Verified checkpoint at height %d with hash %s", catchupCtx.blockUpTo.Hash().String(), checkpointHeight, checkpoint.Hash.String())
			checkpointsChecked++

			if checkpointHeight > highestVerifiedCheckpointHeight {
				highestVerifiedCheckpointHeight = checkpointHeight
			}
		}
	}

	catchupCtx.highestCheckpointHeight = highestVerifiedCheckpointHeight

	return checkpointsChecked, nil
}

// verifyChainContinuity ensures the first block properly connects to our chain.
// Validates that the parent of the first new block exists in our blockchain.
//
// Parameters:
//   - ctx: Context for cancellation
//   - catchupCtx: Catchup context with headers to verify
//
// Returns:
//   - error: If chain continuity is broken
func (u *Server) verifyChainContinuity(ctx context.Context, catchupCtx *CatchupContext) error {
	u.logger.Debugf("[catchup][%s] Step 7: Verifying chain continuity", catchupCtx.blockUpTo.Hash().String())

	if len(catchupCtx.blockHeaders) == 0 {
		return nil
	}

	firstBlock := catchupCtx.blockHeaders[0]

	// Verify parent exists (should be common ancestor)
	parentExists, err := u.blockValidation.GetBlockExists(ctx, firstBlock.HashPrevBlock)
	if err != nil {
		return errors.NewProcessingError("[catchup][%s] failed to check if parent block exists: %v", catchupCtx.blockUpTo.Hash().String(), err)
	}

	if !parentExists {
		return errors.NewNetworkInvalidResponseError("[catchup][%s] parent block %s not found - cannot establish chain connection", catchupCtx.blockUpTo.Hash().String(), firstBlock.HashPrevBlock.String())
	}

	u.logger.Infof("[catchup][%s] Chain continuity verified, parent %s exists", catchupCtx.blockUpTo.Hash().String(), firstBlock.HashPrevBlock.String())

	return nil
}

// fetchAndValidateBlocks fetches full blocks from peer and validates them.
// Coordinates concurrent fetching and sequential validation for optimal performance.
//
// Parameters:
//   - ctx: Context for cancellation
//   - catchupCtx: Catchup context with headers of blocks to fetch
//
// Returns:
//   - error: If fetching or validation fails
func (u *Server) fetchAndValidateBlocks(ctx context.Context, catchupCtx *CatchupContext) error {
	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "fetchAndValidateBlocks",
		tracing.WithParentStat(u.stats),
		tracing.WithLogMessage(u.logger, "[catchup:fetchAndValidateBlocks][%s] starting to fetch and validate %d blocks", catchupCtx.blockUpTo.Hash().String(), len(catchupCtx.blockHeaders)),
	)
	defer deferFn()

	// Blocks at the front of the header list may have been stored since the header phase, by the
	// normal path while this catchup was starting. Fetching them again is pure waste (a large
	// block's subtree data runs to hundreds of GB), and moving to CATCHINGBLOCKS for nothing makes
	// the subtree validator drop live peer subtrees.
	stored, lastStoredHeight, err := u.storedHeaderPrefix(ctx, catchupCtx.blockHeaders)
	if err != nil {
		return storedLookupError(ctx, err, "[catchup:fetchAndValidateBlocks][%s] failed to check for stored blocks", catchupCtx.blockUpTo.Hash().String())
	}

	if stored > 0 {
		u.logger.Infof("[catchup:fetchAndValidateBlocks][%s] %d of %d blocks were stored since the header phase, not fetching them", catchupCtx.blockUpTo.Hash().String(), stored, len(catchupCtx.blockHeaders))
		catchupCtx.blockHeaders = catchupCtx.blockHeaders[stored:]
		// Blocks are numbered by their position in blockHeaders, so the numbering moves with the
		// trim. commonAncestorMeta stays as found: status and progress report it.
		catchupCtx.firstBlockHeight = lastStoredHeight + 1

		if len(catchupCtx.blockHeaders) == 0 {
			// Nothing to fetch, so no CATCHINGBLOCKS, but the node may already be in it: a
			// successful catchup still asks the authority for RUN (no-op when RUNNING, refused
			// from operator IDLE).
			u.restoreFSMState(ctx, catchupCtx)
			return nil
		}
	}

	// Set up channels and counters
	var size atomic.Int64
	size.Store(int64(len(catchupCtx.blockHeaders)))

	// Limit validation channel buffer to prevent workers from racing too far ahead
	// This creates backpressure so workers don't fetch blocks 2000+ ahead of validation
	const maxValidationBuffer = 50
	validationBufferSize := min(int(size.Load()), maxValidationBuffer)
	validateBlocksChan := make(chan blockForValidation, validationBufferSize)

	// Channel for async subtree file writes (only used by quick validation)
	var writeJobsChan chan *SubtreeWriteJob

	// Decide the block-assembly hand-off from the state this run starts in, before it moves to
	// CATCHINGBLOCKS and the state no longer says where it came from.
	catchupCtx.keepBlockAssemblyHandoff = u.keepBlockAssemblyHandoff(ctx, catchupCtx, int(size.Load()))

	// Transition FSM to CATCHINGBLOCKS for all catchup (chain-extending and fork blocks).
	// If the FSM rejects the transition, the error propagates
	// up to the catchupCh handler which handles it gracefully without penalizing the peer.
	if err := u.setFSMCatchingBlocks(ctx, catchupCtx, &size); err != nil {
		return err
	}
	defer u.restoreFSMState(ctx, catchupCtx)

	// Create error group for concurrent operations
	errorGroup, gCtx := errgroup.WithContext(ctx)

	// Start async write workers only if quick validation may run, including to finish a block whose
	// quick validation started while it is off.
	if catchupCtx.useQuickValidation || catchupCtx.provenWithQuickValidationOff {
		const writeJobsBufferSize = 256
		writeJobsChan = make(chan *SubtreeWriteJob, writeJobsBufferSize)

		numWriteWorkers := u.settings.BlockValidation.SubtreeBatchWriteConcurrency
		if numWriteWorkers <= 0 {
			numWriteWorkers = 16
		}
		for i := 0; i < numWriteWorkers; i++ {
			errorGroup.Go(func() (err error) {
				defer recoverChildPanic(u.logger, recoveredPanicPathCatchupFetch, &err, nil, "[catchup] subtreeWriteWorker")
				return u.blockValidation.subtreeWriteWorker(gCtx, writeJobsChan)
			})
		}
	}

	// A block whose data is gone from every peer ends the fetch after the blocks before it are
	// delivered. Its error is kept out of the group, so the group does not cancel their validation,
	// and returned once validation has finished.
	var dataGoneErr error

	// Start fetching blocks
	errorGroup.Go(func() (err error) {
		defer recoverChildPanic(u.logger, recoveredPanicPathCatchupFetch, &err, nil, "[catchup][%s] fetchBlocksConcurrently", catchupCtx.blockUpTo.Hash().String())

		err = u.fetchBlocksConcurrently(gCtx, catchupCtx, validateBlocksChan, &size)
		if err != nil && blockDataGoneFrom(err) != nil {
			dataGoneErr = err
			return nil
		}

		return err
	})

	// Start validation in parallel
	errorGroup.Go(func() (err error) {
		defer recoverChildPanic(u.logger, recoveredPanicPathCatchupFetch, &err, nil, "[catchup][%s] validateBlocksOnChannel", catchupCtx.blockUpTo.Hash().String())
		if writeJobsChan != nil {
			defer close(writeJobsChan)
		}
		return u.validateBlocksOnChannel(validateBlocksChan, gCtx, catchupCtx, &size, writeJobsChan)
	})

	// Wait for both operations to complete
	err = errorGroup.Wait()

	// Release any wait barrier still blocked on a job no worker will ever receive
	// (bitcoin-sv/teranode#4692). A job is only ever Done()'d by a worker that actually receives it,
	// so when the pool tears down on a cancelled context — an external shutdown, or any
	// subtreeWriteWorker's own Serialize/Set failure cancelling gCtx for the whole group — the jobs
	// left in the buffer are never counted down. tryQuickValidation's select on ctx.Done() stops the
	// CALLER hanging; it does not release the helper goroutine it spawned, which stays blocked in
	// wg.Wait() for the life of the process holding the WaitGroup and the closure. Draining here
	// counts every stranded job down exactly once, which is what lets that goroutine finish.
	//
	// This terminates: close(writeJobsChan) is deferred inside the goroutine the errgroup waits on
	// above, so the channel is always already closed by the time Wait returns.
	drainWriteJobs(writeJobsChan)

	if err == nil {
		err = dataGoneErr
	}

	if err != nil {
		catchupCtx.catchupError = err
	}

	return err
}

// drainWriteJobs receives every subtree write job left in ch and counts it down, so a caller blocked
// in wg.Wait() for a job no worker will ever receive is released (bitcoin-sv/teranode#4692). Each
// drained job was never written, so its Unwritten flag is raised first (bitcoin-sv/teranode#4978).
//
// Only safe to call once the producing errgroup has settled, because it relies on the channel being
// closed to terminate. Nil-safe on every axis: ch is nil when quick validation is disabled (no worker
// pool, no channel), and job.Done or job.Unwritten is nil for a job constructed without a barrier.
func drainWriteJobs(ch <-chan *SubtreeWriteJob) {
	if ch == nil {
		return
	}

	for job := range ch {
		if job == nil {
			continue
		}

		// Never written, so flag it before releasing the waiter (bitcoin-sv/teranode#4978).
		if job.Unwritten != nil {
			job.Unwritten.Store(true)
		}

		if job.Done != nil {
			job.Done.Done()
		}
	}
}

// cleanup cleans up resources after catchup.
// Clears the header chain cache to free memory.
//
// Parameters:
//   - catchupCtx: Catchup context for logging
func (u *Server) cleanup(catchupCtx *CatchupContext) {
	u.logger.Debugf("[catchup][%s] Step 9: Cleaning up resources", catchupCtx.blockUpTo.Hash().String())

	// Clear the header chain cache
	u.headerChainCache.Clear()

	u.logger.Infof("[catchup][%s] Catchup completed successfully", catchupCtx.blockUpTo.Hash().String())
}

// ============================================================================
// Helper functions for catchup process
// ============================================================================

// extractHeadersAfterAncestor returns headers that come after the common ancestor.
// Filters out headers up to and including the common ancestor.
//
// Parameters:
//   - headers: All headers in oldest-to-newest order
//   - ancestorHash: Hash of the common ancestor
//
// Returns:
//   - []*model.BlockHeader: Headers after the common ancestor
func (u *Server) extractHeadersAfterAncestor(headers []*model.BlockHeader, ancestorHash *chainhash.Hash) []*model.BlockHeader {
	// Headers are in oldest-to-newest order after reversal
	for i, header := range headers {
		if header.Hash().IsEqual(ancestorHash) {
			// Found ancestor, return everything after it
			if i+1 < len(headers) {
				return headers[i+1:]
			}
			return nil
		} else if i == 0 && header.HashPrevBlock.IsEqual(ancestorHash) {
			// Common ancestor is parent of first header
			return headers
		}
	}

	// Default: assume first header's parent is ancestor
	if len(headers) > 0 && headers[0].HashPrevBlock.IsEqual(ancestorHash) {
		return headers
	}

	// Fallback: return all headers with warning
	if len(headers) > 0 {
		u.logger.Warnf("Could not determine relationship to common ancestor, using all headers")
		return headers
	}

	return nil
}

// storedHeaderPrefix returns how many headers at the front of headers are stored as valid, and the
// height of the last of them. It stops at the first block that is not stored or is stored invalid,
// so a block stored invalid is still validated and returns its invalid verdict. Stored blocks
// always form a prefix of a connected header list, because a block is only stored after its parent.
func (u *Server) storedHeaderPrefix(ctx context.Context, headers []*model.BlockHeader) (int, uint32, error) {
	var lastStoredHeight uint32

	for i, header := range headers {
		// One RPC for existence, validity and height: not-found means not stored.
		_, meta, err := u.blockchainClient.GetBlockHeader(ctx, header.Hash())
		if err != nil {
			if errors.Is(err, errors.ErrBlockNotFound) {
				return i, lastStoredHeight, nil
			}

			return 0, 0, err
		}

		if meta == nil || meta.Invalid {
			return i, lastStoredHeight, nil
		}

		lastStoredHeight = meta.Height
	}

	return len(headers), lastStoredHeight, nil
}

// storedLookupError wraps a failed stored-block lookup. The failure is always local, never the
// peer's: shutdown and an unreachable blockchain service keep their own labels in
// releaseCatchupLock, and anything else, a deadline included, is a storage fault. Shutdown is read
// from ctx because the gRPC client's UnwrapGRPC drops a transport Canceled status.
func storedLookupError(ctx context.Context, err error, message string, params ...interface{}) error {
	params = append(params, err)

	switch {
	case ctx.Err() != nil || errors.Is(err, context.Canceled):
		return errors.NewContextCanceledError(message, params...)
	case errors.Is(err, errors.ErrServiceUnavailable):
		return errors.NewServiceUnavailableError(message, params...)
	default:
		return errors.NewStorageError(message, params...)
	}
}

// catchupFirstBlockHeight returns the height of catchupCtx.blockHeaders[0].
func catchupFirstBlockHeight(catchupCtx *CatchupContext) uint32 {
	if catchupCtx.firstBlockHeight != 0 {
		return catchupCtx.firstBlockHeight
	}

	return catchupCtx.commonAncestorMeta.Height + 1
}

// reportValidatedHeaderProgress records locally verified header work for the
// peer that served the header chain. The report is advisory and best-effort.
//
// This runs after the per-header proof-of-work checks but before Step 10's full
// block validation, so the credited value is per-header-PoW work, not yet
// difficulty-adjustment-validated work. That is safe against upward forgery: a
// higher credited value requires correspondingly harder bits backed by real PoW,
// so a peer cannot inflate its rank. A valid-PoW but wrong-difficulty chain can
// still be credited here; it is rejected later by full block validation.
func (u *Server) reportValidatedHeaderProgress(catchupCtx *CatchupContext) {
	height, blockHash, workBytes, ok := u.computeValidatedHeaderProgress(catchupCtx)
	if !ok {
		return
	}

	// Advisory best-effort report made while the global catchup single-flight lock is
	// held: bound it with the same timeout releaseCatchupLock uses for its reputation
	// gRPC calls so a wedged p2p service whose transport still answers keepalives cannot
	// stall all node catchup on the unbounded service context.
	rpcCtx, cancel := context.WithTimeout(context.Background(), catchupReputationReportTimeout)
	defer cancel()

	u.reportValidatedChainProgress(rpcCtx, catchupCtx.peerID, height, blockHash.String(), workBytes)
}

func (u *Server) computeValidatedHeaderProgress(catchupCtx *CatchupContext) (uint32, *chainhash.Hash, []byte, bool) {
	if catchupCtx == nil || catchupCtx.commonAncestorMeta == nil {
		return 0, nil, nil, false
	}

	if len(catchupCtx.blockHeaders) == 0 {
		return 0, nil, nil, false
	}

	if len(catchupCtx.commonAncestorMeta.ChainWork) == 0 {
		u.logger.Warnf("[catchup][%s] Skipping validated progress report: common ancestor chainwork is empty", catchupCtx.blockUpTo.Hash().String())
		return 0, nil, nil, false
	}

	totalWork := new(big.Int).SetBytes(catchupCtx.commonAncestorMeta.ChainWork)
	if totalWork.Sign() <= 0 {
		u.logger.Warnf("[catchup][%s] Skipping validated progress report: common ancestor chainwork is malformed", catchupCtx.blockUpTo.Hash().String())
		return 0, nil, nil, false
	}

	// Work and height accumulate from the common ancestor, so this must run on the untrimmed
	// header list, before fetchAndValidateBlocks drops the stored front.
	height := catchupCtx.commonAncestorMeta.Height
	var lastHash *chainhash.Hash

	for _, header := range catchupCtx.blockHeaders {
		if header == nil {
			u.logger.Warnf("[catchup][%s] Skipping validated progress report: nil header in validated range", catchupCtx.blockUpTo.Hash().String())
			return 0, nil, nil, false
		}

		bits := binary.LittleEndian.Uint32(header.Bits.CloneBytes())
		totalWork.Add(totalWork, work.CalcBlockWork(bits))
		height++
		lastHash = header.Hash()
	}

	if lastHash == nil {
		return 0, nil, nil, false
	}

	return height, lastHash, totalWork.Bytes(), true
}

// recordMaliciousAttempt records a malicious attempt from a peer.
// Updates peer metrics and logs security warnings.
//
// Parameters:
//   - peerID: P2P peer identifier of the malicious peer
//   - reason: Description of the malicious behavior
func (u *Server) recordMaliciousAttempt(peerID string, reason string) {
	if peerID == "" {
		return
	}

	// Report to P2P service (uses helper that falls back to local metrics)
	u.reportCatchupMalicious(context.Background(), peerID, reason)
}

// keepBlockAssemblyHandoff reports whether a catchup run of the given number of blocks should
// keep handing unseen transactions to block assembly. Every catchup moves the FSM to
// CATCHINGBLOCKS, and subtree validation turns the hand-off off in that state because bulk
// history does not belong in the template. A short run from RUNNING is not bulk history: it
// is how a running node fetches a missing ancestor or a short competing branch. Without the
// hand-off a transaction that only a fork block carried is written to the UTXO store but never
// reaches the pool, and a child spending it later enters the pool alone (issue 2067).
//
// A failed state read, or any state other than RUNNING, keeps the hand-off off, which is the
// behaviour before this check existed.
func (u *Server) keepBlockAssemblyHandoff(ctx context.Context, catchupCtx *CatchupContext, blocks int) bool {
	maxBlocks := u.settings.BlockValidation.CatchupKeepBlockAssemblyMaxBlocks
	if maxBlocks <= 0 || blocks > maxBlocks {
		return false
	}

	state, err := u.blockchainClient.GetFSMCurrentState(ctx)
	if err != nil || state == nil {
		u.logger.Warnf("[catchup][%s] could not read FSM state, block assembly hand-off stays off for this run: %v", catchupCtx.blockUpTo.Hash().String(), err)
		return false
	}

	if *state != blockchain.FSMStateRUNNING {
		return false
	}

	u.logger.Infof("[catchup][%s] short catchup of %d blocks from RUNNING, keeping block assembly hand-off on", catchupCtx.blockUpTo.Hash().String(), blocks)

	return true
}

// setFSMCatchingBlocks sets the FSM state to CATCHINGBLOCKS.
// Notifies the blockchain service that we're syncing new blocks.
//
// Parameters:
//   - ctx: Context for cancellation
//   - catchupCtx: Catchup context for logging
//   - size: Number of blocks to catch up
//
// Returns:
//   - error: If FSM state change fails
func (u *Server) setFSMCatchingBlocks(ctx context.Context, catchupCtx *CatchupContext, size *atomic.Int64) error {
	u.logger.Infof("[catchup][%s] Setting node to CATCHINGBLOCKS state for %d blocks", catchupCtx.blockUpTo.Hash().String(), size.Load())

	if err := u.blockchainClient.CatchUpBlocks(ctx); err != nil {
		if errors.Is(err, errors.ErrStateError) {
			return errors.NewStateError("[catchup][%s] FSM rejected CATCHUPBLOCKS transition", catchupCtx.blockUpTo.Hash().String(), err)
		}
		return errors.NewServiceError("[catchup][%s] failed to transition FSM to CATCHINGBLOCKS", catchupCtx.blockUpTo.Hash().String(), err)
	}

	return nil
}

// restoreFSMState restores the FSM state after catchup.
// Requests RUN from the blockchain authority, which serializes promotion with
// operator STOP and refuses automatic promotion from IDLE. Transient failures
// receive bounded retries because a caught-up node may not run catchup again.
//
// Parameters:
//   - ctx: Context for cancellation
//   - catchupCtx: Catchup context for logging
func (u *Server) restoreFSMState(ctx context.Context, catchupCtx *CatchupContext) {
	if ctx.Err() != nil {
		return // Normal shutdown has no promotion to attempt.
	}

	if u.catchupFailedBehindTarget(ctx, catchupCtx) {
		return
	}
	var err error
	attempts := 0
	for attempts < catchupPromotionAttempts {
		if err = ctx.Err(); err != nil {
			break
		}
		attempts++
		// Never use a cached state read as admission. Only the authority can
		// decide atomically whether RUN is still permitted after operator STOP.
		err = u.blockchainClient.Run(ctx, "blockvalidation/Server")
		if err == nil {
			return
		}
		if ctx.Err() != nil || !retryableFSMPromotionError(err) || attempts == catchupPromotionAttempts {
			break
		}
		u.logger.Warnf("[catchup][%s] RUN promotion attempt %d failed; retrying in %s: %v", catchupCtx.blockUpTo.Hash().String(), attempts, catchupPromotionRetryDelay, err)
		timer := time.NewTimer(catchupPromotionRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			err = ctx.Err()
		case <-timer.C:
		}
		if ctx.Err() != nil {
			break
		}
	}
	if ctx.Err() != nil {
		return // Cancellation during backoff is also normal shutdown.
	}
	// This message match only selects log severity. State admission and retry
	// classification remain controlled by the authority and typed errors.
	if errors.Is(err, errors.ErrStateError) && strings.Contains(err.Error(), "automatic RUN refused from IDLE") {
		u.logger.Infof("[catchup][%s] Automatic RUN declined while operator IDLE after %d attempts; explicit operator action is required: %v", catchupCtx.blockUpTo.Hash().String(), attempts, err)
		return
	}
	u.logger.Warnf("[catchup][%s] RUNNING not durably confirmed after %d attempts; inspect FSM state, mining readiness and store health before retrying RUN: %v", catchupCtx.blockUpTo.Hash().String(), attempts, err)
}

// catchupBehindAfterFailureBlocks is how far below a failed run's last header the tip may be and
// still ask for RUN. It is legacy sync's threshold for moving to CATCHINGBLOCKS (startSync).
const catchupBehindAfterFailureBlocks = 10

// catchupTipReadTimeout bounds the tip read after a failed run, which happens while the run still
// holds the catchup slot. When it expires the run asks for RUN, as it did before the read existed.
const catchupTipReadTimeout = 10 * time.Second

// catchupFailedBehindTarget reports whether a failed run's last fetched header is more than
// catchupBehindAfterFailureBlocks above the tip. restoreFSMState then skips RUN, so a syncing node
// keeps subtree validation's batch path instead of the per-transaction path that RUNNING selects.
// It compares heights only: the headers passed their proof-of-work checks, but their bodies may be
// invalid or unavailable, so a node at its valid tip offered a longer failing chain also skips RUN.
// It returns false for a successful run and for a tip unreadable within catchupTipReadTimeout.
func (u *Server) catchupFailedBehindTarget(ctx context.Context, catchupCtx *CatchupContext) bool {
	if catchupCtx.catchupError == nil || len(catchupCtx.blockHeaders) == 0 ||
		(catchupCtx.firstBlockHeight == 0 && catchupCtx.commonAncestorMeta == nil) {
		return false
	}

	lastHeaderHeight := catchupFirstBlockHeight(catchupCtx) + uint32(len(catchupCtx.blockHeaders)) - 1 //nolint:gosec // a header run is far shorter than 2^32

	readCtx, cancel := context.WithTimeout(ctx, catchupTipReadTimeout)
	defer cancel()

	_, tipMeta, err := u.blockchainClient.GetBestBlockHeaderUncached(readCtx)
	if err != nil || tipMeta == nil {
		u.logger.Warnf("[catchup][%s] could not read the tip after a failed catchup, asking for RUN as before: %v", catchupCtx.blockUpTo.Hash().String(), err)
		return false
	}

	if uint64(tipMeta.Height)+catchupBehindAfterFailureBlocks >= uint64(lastHeaderHeight) {
		return false
	}

	u.logger.Infof("[catchup][%s] catchup failed with the tip at %d, %d blocks below its last header at %d, so the node stays in CATCHINGBLOCKS: %v",
		catchupCtx.blockUpTo.Hash().String(), tipMeta.Height, lastHeaderHeight-tipMeta.Height, lastHeaderHeight, catchupCtx.catchupError)

	return true
}

func retryableFSMPromotionError(err error) bool {
	if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
		return false
	}
	// A failed checkpoint read is a StateError wrapping a deadline or storage
	// cause. Retry those causes; plain below-checkpoint/IDLE refusals have none.
	if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
		return true
	}
	return errors.Is(err, errors.ErrStorageError) || errors.Is(err, errors.ErrStorageUnavailable) ||
		errors.Is(err, errors.ErrServiceUnavailable) || status.Code(err) == codes.Unavailable
}

// validateBlocksOnChannel processes and validates blocks received from the channel.
// Validates blocks sequentially to maintain chain order.
//
// Parameters:
//   - validateBlocksChan: Channel providing blocks to validate
//   - gCtx: Context for cancellation
//   - catchupCtx: Catchup context with validation mode information
//   - size: Atomic counter for remaining blocks
//   - writeJobsChan: Channel for async subtree writes (used only by quick validation)
//
// Returns:
//   - error: If validation fails or context is cancelled
func (u *Server) validateBlocksOnChannel(validateBlocksChan chan blockForValidation, gCtx context.Context, catchupCtx *CatchupContext, size *atomic.Int64, writeJobsChan chan<- *SubtreeWriteJob) error {
	i := 0
	blockUpTo := catchupCtx.blockUpTo
	baseURL := catchupCtx.baseURL
	peerID := catchupCtx.peerID

	// validate the blocks while getting them from the other node
	// this will block until all blocks are validated
	for item := range validateBlocksChan {
		block := item.block
		// Check context cancellation before processing each block
		select {
		case <-gCtx.Done():
			u.logger.Infof("[catchup:validateBlocksOnChannel][%s] context cancelled during block validation", blockUpTo.Hash().String())
			return gCtx.Err()
		default:
			i++
			// Use debug logging during catchup, with progress logs every 100 blocks
			if i%100 == 0 || i == 1 {
				u.logger.Infof("[catchup:validateBlocksOnChannel][%s] validating block %s %d/%d", blockUpTo.Hash().String(), block.Hash().String(), i, size.Load())
			} else {
				u.logger.Debugf("[catchup:validateBlocksOnChannel][%s] validating block %s %d/%d", blockUpTo.Hash().String(), block.Hash().String(), i, size.Load())
			}

			// Wait for block assembly to be ready if needed
			if err := blockassemblyutil.WaitForBlockAssemblyReady(gCtx, u.logger, u.blockAssemblyClient, block.Height, u.settings.BlockValidation.MaxBlocksBehindBlockAssembly); err != nil {
				return errors.NewProcessingError("[catchup:validateBlocksOnChannel][%s] failed to wait for block assembly for block %s: %v", blockUpTo.Hash().String(), block.Hash().String(), err)
			}

			// Get cached headers for validation
			cachedHeaders, _ := u.headerChainCache.GetValidationHeaders(block.Hash())

			// A block stored since the header phase goes straight to normal validation, which finds
			// it stored (or stored invalid) and stops; quick validation's commit would collide with
			// it. The worker's mark only saves the prewarm: a block can also be stored after that
			// check, so validation checks again here. This narrows the window to quick validation's
			// own run; it does not close it.
			alreadyStored := item.alreadyStored
			if !alreadyStored {
				var err error

				alreadyStored, err = u.blockStoredSinceHeaders(gCtx, block)
				if err != nil {
					return err
				}
			}

			tryNormalValidation := true
			if !alreadyStored {
				var err error

				// Try quick validation if applicable
				tryNormalValidation, err = u.tryQuickValidation(gCtx, block, catchupCtx, peerID, baseURL, writeJobsChan, item.freshlyWritten)
				if err != nil {
					return err
				}
			}

			if tryNormalValidation {
				// Standard validation path for blocks not verified by checkpoints
				// Create validation options with cached headers
				opts := &ValidateBlockOptions{
					CachedHeaders: cachedHeaders,
					IsCatchupMode: true,
					// UNCONDITIONAL, and deliberately not derived from the peer-path opt-in helper
					// that processBlockFound uses. This caller supplies CachedHeaders, whose run holds
					// only the block's in-batch predecessors, so the optimistic branch's synchronous
					// CheckHeaderContextual would evaluate the median-time-past window against a run of
					// 1..10 headers that does not reach genesis, reject the first ten blocks of every
					// batch with a header-context error, abort the cycle and charge the honest primary a
					// catch-up failure. This is the precondition recorded on the cached-header read in
					// ValidateBlockWithOptions; lifting it needs the header cache to top up short windows
					// from the store first (issue 1499). The optimistic-mining peer opt-in therefore
					// governs only the peer-served new-block path (bitcoin-sv/teranode#4692).
					DisableOptimisticMining: true,
					// The catch-up primary, which is the right party for any corrupt verdict that
					// reaches ValidateBlockWithOptions from here: per-subtree bytes were hash-verified
					// against the requested hash at fetch time and any mismatch was already struck
					// against the serving peer there (fetchAndStoreSubtree), so a surviving whole-body
					// merkle mismatch is a property of the primary's own subtree list, not of whichever
					// peer parallel fetch happened to assign a subtree to (bitcoin-sv/teranode#4692).
					PeerID: peerID,
					// A short run that started from RUNNING keeps handing unseen transactions to
					// block assembly, decided once in fetchAndValidateBlocks (issue 2067).
					KeepBlockAssemblyHandoff: catchupCtx.keepBlockAssemblyHandoff,
				}

				// Validate the block using standard validation
				// Note: ValidateBlockWithOptions now automatically stores invalid blocks with invalid=true
				err := u.blockValidation.ValidateBlockWithOptions(gCtx, block, baseURL, opts)
				if err != nil && catchupCtx.canFinishStartedQuickValidation(block, err) {
					err = u.finishStartedQuickValidation(gCtx, block, catchupCtx, err, peerID, baseURL, writeJobsChan, item.freshlyWritten)
				}

				if err != nil {
					u.logger.Errorf("[catchup:validateBlocksOnChannel][%s] failed to validate block %s at position %d: %v", blockUpTo.Hash().String(), block.Hash().String(), i, err)

					// Incomplete block (e.g. no coinbase from seeded peer) — abort catchup on this peer
					// Block was NOT stored as invalid, so another peer can provide the full version
					// Failure reporting is centralized in releaseCatchupLock.
					if errors.Is(err, errors.ErrBlockIncomplete) {
						catchupCtx.incompleteBlockHash = block.Hash().String()
						u.logger.Warnf("[catchup:validateBlocksOnChannel][%s] block %s from peer %s is incomplete, aborting catchup", blockUpTo.Hash().String(), block.Hash().String(), peerID)
					} else if isUnboundTxInvalidVerdict(err) {
						// An invalid transaction in the primary's subtree list (bitcoin-sv/teranode#4844).
						// Corrupt on the direct path, but a consensus rejection here, so it is tested
						// ahead of the corrupt branch below. No corruptBlockHash and no blob deletion:
						// each blob was verified against its name at fetch time, so a retry reads the
						// right bytes, and an honest different subtree list uses different keys.
						// This abort does not end the cycle: processCatchupChItem still walks the
						// alternative peers for this verdict, because the list is unbound. If the primary
						// named its own subtrees, another peer serves a different, valid list. If the fault
						// is in the miner's real body, every alternative fails the same way, bounded by
						// CatchupMaxAttemptsPerBlock. The primary is responsible under the attribution
						// rule on the options above.
						u.logger.Warnf("[catchup:validateBlocksOnChannel][%s] block %s from peer %s carries an invalid transaction, rejected as a consensus failure", blockUpTo.Hash().String(), block.Hash().String(), peerID)
						u.reportCatchupMalicious(gCtx, peerID, "invalid_block_validation")
					} else if errors.IsBlockCorrupt(err) {
						// Corrupt block body (bitcoin-sv/teranode#4692): the serving peer was already struck via
						// AddBanScore inside ValidateBlockWithOptions and the block was NOT stored
						// invalid. Do NOT report the peer malicious — an honest relay can forward a
						// corrupted body. Abort so the shared dispatch re-downloads a fresh body from
						// another peer (releaseCatchupLock classifies it as corrupt_block_body).
						u.logger.Warnf("[catchup:validateBlocksOnChannel][%s] block %s from peer %s has a corrupt body, aborting for re-download", blockUpTo.Hash().String(), block.Hash().String(), peerID)

						// Capture the hash so releaseCatchupLock can name it in the peer-visible
						// catch-up diagnostic (LastCatchupError) and in the dashboard's
						// PreviousAttempt (bitcoin-sv/teranode#4692).
						catchupCtx.corruptBlockHash = block.Hash().String()

						// Delete the peer-supplied .subtree blobs this attempt wrote for the body that
						// just failed. Each of them DOES hash to the subtree the primary named — that is
						// verified at the fetch site before the write — but the roots of the named set do
						// not combine to the header merkle root, so the assembled body is the thing that
						// failed (see this function's twin argument on tryQuickValidation, the ATTRIBUTION
						// INVARIANT block). findLocalSubtreeFile consults the SubtreeToCheck marker first,
						// so leaving these on disk lets the same failing body be re-read on retry. The
						// fresh re-download re-writes them, so removal is safe. On a delete failure,
						// preserve the corrupt classification (see the quick path) — never downgrade it.
						if delErr := u.removeCatchupSubtreeFiles(gCtx, catchupCtx, item.freshlyWritten); delErr != nil {
							u.logger.Errorf("[catchup:validateBlocksOnChannel][%s] block %s: failed to remove corrupt .subtree files: %v", blockUpTo.Hash().String(), block.Hash().String(), delErr)
						}
					} else if shouldReportConsensusMalicious(err) {
						// The block violated a consensus rule and was rejected. Whether
						// ValidateBlockWithOptions ALSO persisted a record depends on whether the
						// verdict was bound to the header: the header-only verdicts (proof-of-work
						// limit, declared target, checkpoint conflict, expected difficulty bits,
						// contextual header rules) deliberately persist nothing, because they are
						// final and the header behind them is cheap to fabricate
						// (bitcoin-sv/teranode#4844). Do not assume a stored invalid row exists here.
						u.logger.Warnf("[catchup:validateBlocksOnChannel][%s] block %s violates consensus rules, rejected (a record is persisted only for a header-bound verdict)", blockUpTo.Hash().String(), block.Hash().String())
						u.reportCatchupMalicious(gCtx, peerID, "invalid_block_validation")
					}

					// Record metric for validation failure. A local fault is not the
					// peer's doing, so it is charged neither to reputation (the
					// consensus branch above carries the same exemption, via the same
					// predicate) nor to telemetry, which would otherwise leave the
					// dashboards blaming an honest peer for this node's disk, its
					// aerospike timeout or its own shutdown.
					//
					// Gated on isLocalCatchupFault rather than ErrStorageError alone so
					// this agrees with releaseCatchupLock and processCatchupChItem on
					// every code, not just one. errors.Is walks the whole chain, so any
					// wrap carrying both a consensus code and a local one would
					// otherwise be scored local there and charged here.
					if prometheusCatchupErrors != nil && !isLocalCatchupFault(err) {
						prometheusCatchupErrors.WithLabelValues(peerID, "validation_failure").Inc()
					}

					return err
				}
			}

			// The one point both the quick-validation success (tryQuickValidation returning
			// false, nil) and the normal-validation success converge, so it is where this run
			// learns that the chain now depends on this block's subtrees. Registering here — and
			// the fact that this consumer loop is sequential — guarantees the hashes are protected
			// before any LATER block's corrupt cleanup runs (bitcoin-sv/teranode#4692).
			catchupCtx.markSubtreesCommitted(block)

			// Block validated successfully — credit reputation to all peers that contributed data
			u.reportValidBlockForPeers(gCtx, peerID, block.Hash().String(), item.contributingPeers)

			// Update the remaining block count
			remaining := size.Add(-1)
			if remaining%100 == 0 && remaining > 0 {
				u.logger.Infof("[catchup:validateBlocksOnChannel][%s] %d blocks remaining", blockUpTo.Hash().String(), remaining)
			}

			// Update validated counter for progress tracking
			u.blocksValidated.Add(1)
		}
	}

	u.logger.Infof("[catchup:validateBlocksOnChannel][%s] completed validation of %d blocks", blockUpTo.Hash().String(), i)

	return nil
}

// tryQuickValidation attempts quick validation for checkpointed blocks.
// fetchFreshlyWritten is the fetch phase's own freshness set for this block (get_blocks.go,
// carried on blockForValidation.freshlyWritten) — the (hash, fileType) pairs the earlier
// fetchSubtreeDataForBlock call itself wrote for FileTypeSubtreeToCheck/FileTypeSubtreeData,
// before this block ever reached quick validation. It is merged into the corrupt-cleanup set
// below but never mutated here (bitcoin-sv/teranode#4692).
//
// ATTRIBUTION INVARIANT relied on by the corrupt strike below. Both peer-supplied blobs for a
// subtree are bound to the hash the catch-up primary named in its block message: fetchAndStoreSubtree
// verifies the node bytes hash to the requested subtree before storing FileTypeSubtreeToCheck, and
// fetchAndStoreSubtreeData validates the data against that subtree's own nodes
// (subtreepkg.NewSubtreeDataFromReader plus model.MissingSubtreeDataTxs). A per-subtree fault is
// therefore struck at the fetch site, against the peer that served the bytes. What can still reach
// here is a WHOLE-BODY merkle mismatch, and that is a property of the primary's own subtree list —
// so catchupCtx.peerID / peerID is the correct party by argument, not by default.
// Returns true if normal validation should be tried, false if quick validation succeeded
func (u *Server) tryQuickValidation(ctx context.Context, block *model.Block, catchupCtx *CatchupContext, peerID, baseURL string, writeJobsChan chan<- *SubtreeWriteJob, fetchFreshlyWritten map[chainhash.Hash]map[fileformat.FileType]struct{}) (bool, error) {
	// Determine if this specific block can use quick validation
	// A block can use quick validation if it's at or below the highest verified checkpoint height
	// If block is not eligible for quick validation, use normal validation
	if !catchupCtx.quickValidates(block.Height) {
		// A ServiceError, not a ProcessingError: the window holds no verified checkpoint above this
		// block, which an honest peer that is still syncing, or a blockUpTo below the next
		// checkpoint, also produces. The terminal handler scores a ServiceError as a local fault
		// (isLocalCatchupFault), so no peer is charged and the per-block attempt cap still bounds
		// the retries.
		if u.blockValidation.mustStayOnQuickValidation(block) {
			return false, newNettedRouteRefusal("[tryQuickValidation][%s] block at height %d is below the hardcoded checkpoint on a netting UTXO store and can only be quick validated, but this catch-up window holds no verified checkpoint above it", block.Hash().String(), block.Height)
		}

		return true, nil
	}

	return u.runQuickValidation(ctx, block, catchupCtx, peerID, baseURL, writeJobsChan, fetchFreshlyWritten)
}

// quickValidates reports whether catch-up quick validates the block at height in this window: this
// run verified a checkpoint at or above it. model.CatchupWindow sizes a window below the hardcoded
// checkpoint to end at the next one; a peer chain short of it, or a peer that does not start at our locator, can leave none verified.
func (c *CatchupContext) quickValidates(height uint32) bool {
	return c.useQuickValidation && height <= c.highestCheckpointHeight
}

// canFinishStartedQuickValidation reports whether the store refused block's full validation because
// a quick validation of it started and did not finish, and this run proved the block's headers to a
// checkpoint although quick validation is off.
func (c *CatchupContext) canFinishStartedQuickValidation(block *model.Block, err error) bool {
	return c.provenWithQuickValidationOff && block.Height <= c.highestCheckpointHeight &&
		errors.Is(err, errors.ErrBlockQuickValidationUnfinished)
}

// finishStartedQuickValidation finishes by quick validation a block whose quick validation started
// and did not finish, with blockvalidation_quick_validate_below_checkpoint off. Full validation would
// skip the records the cut run wrote and leave inputs it never spent unspent, so only quick validation
// can finish the block. If quick validation falls back to full validation, the refusal is returned
// and the block is retried.
func (u *Server) finishStartedQuickValidation(ctx context.Context, block *model.Block, catchupCtx *CatchupContext, refusal error, peerID, baseURL string, writeJobsChan chan<- *SubtreeWriteJob, fetchFreshlyWritten map[chainhash.Hash]map[fileformat.FileType]struct{}) error {
	u.logger.Warnf("[catchup:validateBlocksOnChannel][%s] an id reservation for block %s is held; finishing it with quick validation although quick validation is off", catchupCtx.blockUpTo.Hash().String(), block.Hash().String())

	tryNormalValidation, err := u.runQuickValidation(ctx, blockForQuickValidationRetry(block), catchupCtx, peerID, baseURL, writeJobsChan, fetchFreshlyWritten)
	if err != nil {
		return err
	}

	if tryNormalValidation {
		return refusal
	}

	return nil
}

// runQuickValidation quick validates block once tryQuickValidation has found it eligible. It returns
// true when block assembly is not ready and the block should be validated normally instead.
func (u *Server) runQuickValidation(ctx context.Context, block *model.Block, catchupCtx *CatchupContext, peerID, baseURL string, writeJobsChan chan<- *SubtreeWriteJob, fetchFreshlyWritten map[chainhash.Hash]map[fileformat.FileType]struct{}) (bool, error) {
	// Wait for block assembly to be ready before quick validation.
	// This ensures coinbase UTXOs are created by BlockAssembly before we try to spend them.
	// Without this check, quick validation could outpace BlockAssembly by more than the
	// coinbase maturity period (100 blocks), causing attempts to spend non-existent UTXOs.
	if err := blockassemblyutil.WaitForBlockAssemblyReady(
		ctx,
		u.logger,
		u.blockAssemblyClient,
		block.Height,
		u.settings.BlockValidation.MaxBlocksBehindBlockAssembly,
	); err != nil {
		if u.blockValidation.mustStayOnQuickValidation(block) {
			return false, errors.NewServiceError("[tryQuickValidation][%s] block assembly not ready for a block that can only be quick validated; retry", block.Hash().String(), err)
		}

		u.logger.Warnf("[tryQuickValidation][%s] block assembly not ready, falling back to normal validation: %v",
			block.Hash().String(), err)
		return true, nil // Fall back to normal validation
	}

	// Quick validation: create UTXOs for the block and validate transactions in parallel.
	// wg tracks every write job THIS block queued to the shared async subtree writer;
	// freshlyWritten records exactly which (hash, FileTypeSubtree) pairs quick validation's own
	// build phase wrote. Both are populated even on a failure return, since subtree processing
	// runs to completion (or to its own failure point) before quickValidateBlockAsync ever
	// returns (bitcoin-sv/teranode#4692).
	wg, freshlyWritten, err := u.blockValidation.quickValidateBlockAsync(ctx, block, peerID, baseURL, writeJobsChan)
	if err != nil {
		// As in validateBlocksOnChannel: do not charge a local fault to the peer,
		// even in telemetry, and use the same predicate the other two sites use.
		if prometheusCatchupErrors != nil && !isLocalCatchupFault(err) {
			prometheusCatchupErrors.WithLabelValues(peerID, "validation_failure").Inc()
		}

		// Block is incomplete (e.g. seeded peer without full block data) — abort catchup for this peer
		// Keep subtree files — they contain valid data that the next peer's validation can reuse
		// Failure reporting is centralized in releaseCatchupLock.
		if errors.Is(err, errors.ErrBlockIncomplete) {
			catchupCtx.incompleteBlockHash = block.Hash().String()
			u.logger.Warnf("[catchup:tryQuickValidation][%s] block %s from peer %s is incomplete (no coinbase), aborting catchup",
				catchupCtx.blockUpTo.Hash().String(), block.Hash().String(), peerID)

			return false, err
		}

		// wg.Wait() must never be a bare wait, or this can hang: once a job has been Add(1)'d and
		// handed to the channel, it is only ever Done()'d by a worker actually receiving and
		// processing it. If the SHARED catch-up context (ctx here IS gCtx, the errgroup context
		// created around the write-worker pool) is cancelled before that happens — an external
		// shutdown, or any SIBLING subtreeWriteWorker returning its own Serialize/Set error, which
		// cancels gCtx for the whole pool — every worker can exit via ctx.Done() without ever
		// draining this block's remaining jobs, stranding them un-counted-down forever. So wait on
		// wg and ctx together, never on wg alone (bitcoin-sv/teranode#4692).
		waitDone := make(chan struct{})
		go func() {
			wg.Wait()
			close(waitDone)
		}()

		if errors.IsBlockCorrupt(err) {
			// Corrupt body on the quick path (bitcoin-sv/teranode#4692). This path bypasses
			// ValidateBlockWithOptions, so strike the serving peer here, then abort for a
			// FRESH re-download from another peer — do NOT re-run normal validation on the SAME
			// corrupt body (it would just re-fail).
			//
			// peerID is the catch-up primary, and under parallel fetch it may not be the peer that
			// served every subtree. That is correct here rather than approximate: per-subtree bytes
			// are hash-verified at fetch and struck there (see this function's ATTRIBUTION INVARIANT),
			// so what survives to a whole-body merkle mismatch is the primary's own subtree list.
			u.blockValidation.penalizeCorruptBlockPeer(ctx, peerID, block, "quick validation: corrupt block body")
			u.logger.Warnf("[catchup:tryQuickValidation][%s] block %s from peer %s has a corrupt body, aborting for re-download",
				catchupCtx.blockUpTo.Hash().String(), block.Hash().String(), peerID)

			// Capture the hash so releaseCatchupLock can name it in the peer-visible catch-up
			// diagnostic (LastCatchupError) and in the dashboard's PreviousAttempt
			// (bitcoin-sv/teranode#4692).
			catchupCtx.corruptBlockHash = block.Hash().String()

			select {
			case <-waitDone:
				// Every write job this block queued has been fully handled (written or
				// skipped) by a worker. Safe to clean up: delete the (hash, fileType) pairs
				// THIS attempt itself freshly wrote across BOTH producers, merged into a new
				// map (bitcoin-sv/teranode#4692) — quick validation's own FileTypeSubtree writes
				// (freshlyWritten) AND the earlier fetch phase's FileTypeSubtreeToCheck /
				// FileTypeSubtreeData writes (fetchFreshlyWritten, carried on
				// blockForValidation.freshlyWritten). A corrupt verdict taints the WHOLE body
				// this attempt assembled, not just the part quick validation itself built, so
				// leaving the fetched blobs behind would let findLocalSubtreeFile reuse them on
				// retry — the same reuse bug this cleanup exists to close, just for the fetched
				// types instead of the built one. Merging never mutates fetchFreshlyWritten:
				// validateBlocksOnChannel's item still owns it for the rest of this loop
				// iteration. The fresh re-download re-writes everything deleted here, so removal
				// is safe.
				merged := mergeFreshlyWritten(freshlyWritten, fetchFreshlyWritten)
				if delErr := u.removeCatchupSubtreeFiles(ctx, catchupCtx, merged); delErr != nil {
					// A failed cleanup must not downgrade the corrupt classification to a local
					// ProcessingError: returning delErr here would make the caller retry the SAME
					// corrupt body as a transient local failure instead of re-downloading a fresh one.
					// Log the cleanup failure and preserve the corrupt error.
					u.logger.Errorf("[catchup:tryQuickValidation][%s] block %s: failed to remove corrupt .subtree files: %v",
						catchupCtx.blockUpTo.Hash().String(), block.Hash().String(), delErr)
				}
			case <-ctx.Done():
				// The shared catch-up context was cancelled — either a genuine external
				// shutdown/abort, or a sibling write-worker's own failure elsewhere in the
				// pool cancelling gCtx via the errgroup. Either way this catch-up run is
				// already tearing down: some of this block's own queued jobs may now never
				// be received by any worker (they all exited on ctx.Done() too), so
				// continuing to wait on wg could hang forever. Skip cleanup — do NOT call
				// removeCatchupSubtreeFiles — and fall through. This is safe: skipping cleanup
				// can only fail to delete something, never delete the wrong thing, so it never
				// destroys another block's promoted data; every blob left behind was written
				// with a finite DAH, so it self-expires; and a stale leftover re-fails the same
				// merkle/shape check on retry rather than being trusted blindly, bounded on this
				// catchup path by CatchupMaxAttemptsPerBlock per cycle (recorded via
				// recordCatchupAttemptUnlessProgress) — not the corrupt-attempt cap, which gates
				// only the processBlockFound and legacy-manager paths, not catchup.
				// The corrupt classification below is unaffected either way.
				u.logger.Warnf("[catchup:tryQuickValidation][%s] block %s: catch-up context cancelled while waiting for subtree writes to settle, skipping cleanup",
					catchupCtx.blockUpTo.Hash().String(), block.Hash().String())
			}

			return false, err
		}

		// A locally stored subtree blob whose nodes do not hash to its key, which
		// quick validation could NOT confirm removed (bitcoin-sv/teranode#4838).
		// Falling through is worse than useless here: normal validation's loader
		// checks only the .subtree header's claimed root against its key, so it would
		// be handed the one blob this route has just proved is forged, by the one
		// route that cannot detect it. Abort the catch-up run instead — loudly, since
		// this is local storage corruption, and with no ban score, since no peer can
		// have caused it.
		if isUnquarantinedLocalSubtree(err) {
			u.logger.Errorf("[catchup:tryQuickValidation][%s] block %s: a local subtree blob does not hash to its key and could not be removed, aborting rather than falling through to normal validation: %v",
				catchupCtx.blockUpTo.Hash().String(), block.Hash().String(), err)

			// This branch used to return immediately, doing neither of the two things its
			// sibling branches above and below both do: join the write waiter, and sweep
			// this attempt's own freshly written .subtree output.
			//
			// Sweeping does NOT soften the fail-closed abort, and the two sets are
			// different objects. What could not be removed is the blob that FAILED its
			// key check; what is deleted here is this attempt's own promoted build
			// product, which is stale either way. And this is the only opportunity: the
			// branch returns false, so no normal-validation pass follows to clean up
			// after it, and validateBlocksOnChannel aborts the run — leave the blobs and
			// they survive to the next attempt, where findLocalSubtreeFile may reuse
			// them, which is precisely the reuse bug the cleanup exists to close. If the
			// un-deletable blob happens to be in this set too, deletion simply fails
			// again and re-confirms the abort.
			//
			// freshlyWritten ONLY — deliberately not merged with fetchFreshlyWritten, for
			// the same reason the local-fault branch below gives: the fault is local
			// storage corruption, so the peer-supplied FileTypeSubtreeToCheck /
			// FileTypeSubtreeData are not implicated and a retry should reuse them. Only
			// the corrupt branch merges, because a corrupt verdict taints the whole
			// assembled body.
			select {
			case <-waitDone:
				if delErr := u.removeCatchupSubtreeFiles(ctx, catchupCtx, freshlyWritten); delErr != nil {
					// LOGGED, never returned — the corrupt branch's discipline, not the
					// local-fault branch's. Returning delErr would replace the error carrying
					// the isUnquarantinedLocalSubtree marker with a plain storage error, and
					// that marker is the entire signal this branch exists to surface. The
					// abort verdict does not depend on whether the cleanup succeeded.
					u.logger.Errorf("[catchup:tryQuickValidation][%s] block %s: failed to remove this attempt's .subtree files after a fail-closed abort: %v",
						catchupCtx.blockUpTo.Hash().String(), block.Hash().String(), delErr)
				}
			case <-ctx.Done():
				// See the corrupt-branch comment above: skip cleanup rather than risk
				// hanging on jobs no worker will ever receive.
				u.logger.Warnf("[catchup:tryQuickValidation][%s] block %s: catch-up context cancelled while waiting for subtree writes to settle, skipping cleanup",
					catchupCtx.blockUpTo.Hash().String(), block.Hash().String())
			}

			return false, err
		}

		// This check must come before the local-panic one below, so an error that carries both
		// markers keeps the files the stored block is recorded as having. Returning err unchanged
		// keeps the panic marker, so releaseCatchupLock still labels the run local_panic.
		//
		// Two outcomes abort here, without a sweep, rather than fall through to the local-fault
		// branch below. Its sweep and its fall-through are each wrong for both of them.
		//
		// The .subtree writes did not all land, so quickValidateBlockAsync refused to commit the
		// block (bitcoin-sv/teranode#4978). The failing write worker has already cancelled the
		// shared catch-up context, so normal validation would only fail on that and bury the
		// storage fault. The block is not stored, so the next catch-up run validates it again from
		// scratch. Do not sweep, whichever way the barrier failed. When a write failed and the
		// barrier released, every job had been handled; when the context ended first, jobs may
		// still be in flight and a delete could race them, as in the ctx.Done branches above.
		// Leaving the files is harmless either way: the content is honest, every blob carries a
		// finite DAH, and the next run rewrites it with AllowOverwrite.
		//
		// The block IS committed, or may be: AddBlock returned an error and commitBlock could not
		// prove the block not stored, because every existence probe failed or ctx had ended
		// (bitcoin-sv/teranode#4987). The files this attempt wrote can belong to a block recorded
		// as having them, so a sweep can corrupt it, and normal validation would find the block
		// stored and do nothing. No write can still be in flight: awaitSubtreeWrites returned nil
		// before commitBlock ran, so no waitDone join is needed. commitBlock unlocked the outputs
		// before the store, so a stored block's outputs are not left locked.
		if isSubtreeWritesNotLanded(err) || isBlockCommitted(err) {
			u.logger.Errorf("[catchup:tryQuickValidation][%s] block %s: aborting without removing this attempt's .subtree files: %v",
				catchupCtx.blockUpTo.Hash().String(), block.Hash().String(), err)

			return false, err
		}

		// A goroutine of quick validation panicked (issue 4993). recoverChildPanic turned the
		// panic into an error, so it ends up here and not in catchup's own recover. Falling
		// through to normal validation would drop the error, and with it the local-panic
		// marker: the run would carry on as if nothing happened, releaseCatchupLock would never
		// reach its local_panic case, and the same bug could fire again on the next block.
		// Stop this catch-up attempt instead and return the error unchanged.
		//
		// Settle and sweep exactly as the local-fault branch below does, for the same reason:
		// the panic is this node's fault, so only quick validation's own build output is
		// stale, and the fetched blobs stay for the retry. The cleanup error is logged, not
		// returned, because returning it would replace the error that carries the marker.
		if isLocalPanic(err) {
			u.logger.Errorf("[catchup:tryQuickValidation][%s] block %s: a goroutine panicked during quick validation, aborting this catch-up attempt, see the PANIC log line: %v",
				catchupCtx.blockUpTo.Hash().String(), block.Hash().String(), err)

			select {
			case <-waitDone:
				if delErr := u.removeCatchupSubtreeFiles(ctx, catchupCtx, freshlyWritten); delErr != nil {
					u.logger.Errorf("[catchup:tryQuickValidation][%s] block %s: failed to remove this attempt's .subtree files after a local panic: %v",
						catchupCtx.blockUpTo.Hash().String(), block.Hash().String(), delErr)
				}
			case <-ctx.Done():
				// See the corrupt-branch comment above: skip cleanup rather than risk hanging.
				u.logger.Warnf("[catchup:tryQuickValidation][%s] block %s: catch-up context cancelled while waiting for subtree writes to settle, skipping cleanup",
					catchupCtx.blockUpTo.Hash().String(), block.Hash().String())
			}

			return false, err
		}

		u.logger.Warnf("[catchup:validateBlocksOnChannel][%s] quick validation failed for block %s, removing .subtree files: %v",
			catchupCtx.blockUpTo.Hash().String(), block.Hash().String(), err)

		// Since the quick validation failed for a LOCAL reason (not corrupt, not incomplete —
		// e.g. a UTXO-store hiccup or block-ID assignment failure), the peer-supplied body
		// itself is not implicated: only quick validation's own build output is stale.
		// Deliberately do NOT merge in fetchFreshlyWritten here (bitcoin-sv/teranode#4692): the
		// retry, by quick validation for a block that holds its reserved id or sits on a netting
		// store below the checkpoint and by normal validation otherwise, is meant to REUSE the already-fetched
		// FileTypeSubtreeToCheck/FileTypeSubtreeData rather than re-fetch them from a peer —
		// that reuse is the whole point of catch-up's prefetch phase. Deleting them on a purely
		// local failure would force a needless re-fetch for a body nothing has accused of being
		// bad. Clearing quick validation's own FileTypeSubtree is still correct: either retry
		// rebuilds it.
		select {
		case <-waitDone:
			if delErr := u.removeCatchupSubtreeFiles(ctx, catchupCtx, freshlyWritten); delErr != nil {
				return false, delErr
			}
		case <-ctx.Done():
			// See the corrupt-branch comment above: skip cleanup rather than risk hanging.
			u.logger.Warnf("[catchup:tryQuickValidation][%s] block %s: catch-up context cancelled while waiting for subtree writes to settle, skipping cleanup",
				catchupCtx.blockUpTo.Hash().String(), block.Hash().String())
		}
		if u.blockValidation.mustStayOnQuickValidation(block) {
			// Normal validation would read spend-journal rows the netting store did not
			// write for the part of this block it applied. Retry quick validation instead.
			return false, newNettedRouteRefusal("[tryQuickValidation][%s] quick validation of a block below the checkpoint on a netting UTXO store failed; it is retried, not validated another way", block.Hash().String(), err)
		}

		// The block holds the id quick validation reserved, so its records may be partly written,
		// and normal validation would skip each one it finds and store the block under that id.
		// Retry quick validation instead: it spends again and skips what exists.
		if block.ID != 0 {
			return false, errors.NewServiceError("[tryQuickValidation][%s] quick validation failed after it reserved the block's id and may have written part of its records; it is retried, not validated another way", block.Hash().String(), err)
		}

		// Quick validation failed, try normal validation
		return true, nil
	}

	// Quick validation succeeded, skip normal validation
	return false, nil
}

// subtreeFreshness tracks, for a single block's single fetch/validation attempt, exactly which
// (hash, fileType) pairs THIS attempt itself freshly wrote — as opposed to found already present
// locally. Only these pairs are ever safe for removeCatchupSubtreeFiles to delete on a corrupt
// verdict: provenance is genuinely per-(hash, fileType), not per-hash (bitcoin-sv/teranode#4692) — a
// peer can name an already-persisted, permanently-promoted hash in a doctored body, and a per-hash
// design would delete every type for it, including siblings this attempt never touched. Scoped to
// one attempt (constructed fresh, discarded once that attempt's outcome is known): a hash fetched
// fresh for one block can be promoted by the time a later block or run names the same hash, so a
// longer-lived map would accumulate entries that are no longer safe to act on. Mutex-protected
// because the subtrees making up one block are fetched/built concurrently.
type subtreeFreshness struct {
	mu   sync.Mutex
	data map[chainhash.Hash]map[fileformat.FileType]struct{}

	// skipStoredBlock is set by catch-up: a subtree data body is not written when its block was
	// stored by another path while the body was being fetched. Revalidation leaves it unset, because
	// it fetches the files of a block that is already stored.
	skipStoredBlock bool
}

func newSubtreeFreshness() *subtreeFreshness {
	return &subtreeFreshness{data: make(map[chainhash.Hash]map[fileformat.FileType]struct{})}
}

// skipsStoredBlock reports whether this attempt skips writing the body of a block stored meanwhile.
func (f *subtreeFreshness) skipsStoredBlock() bool {
	return f != nil && f.skipStoredBlock
}

// markFresh records that this attempt itself just wrote (hash, fileType). Nil-safe: a nil tracker
// (e.g. the optimistic catch-up path, which skips fetching entirely) records nothing — which is
// exactly correct, since nothing was proven fresh.
func (f *subtreeFreshness) markFresh(hash chainhash.Hash, fileType fileformat.FileType) {
	if f == nil {
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.data[hash] == nil {
		f.data[hash] = make(map[fileformat.FileType]struct{})
	}

	f.data[hash][fileType] = struct{}{}
}

// snapshot returns the tracked set for removeCatchupSubtreeFiles. Only called once every producer
// for this attempt has already finished (this package always calls it after the producing
// errgroup's Wait()), so no further concurrent markFresh calls race with the read.
func (f *subtreeFreshness) snapshot() map[chainhash.Hash]map[fileformat.FileType]struct{} {
	if f == nil {
		return nil
	}

	return f.data
}

// mergeFreshlyWritten combines every (hash, fileType) pair from sets into one new map, without
// mutating any of them (bitcoin-sv/teranode#4692). This block's catch-up producers run in two
// separate phases — the fetch phase (get_blocks.go, carried on blockForValidation.freshlyWritten)
// and quick validation's own build phase (quickValidateBlockAsync) — each with its own
// attempt-scoped subtreeFreshness, so a corrupt verdict that must purge everything THIS attempt
// touched needs both. Building a fresh map (rather than writing into one of the inputs) matters
// because the fetch-phase set is still owned by validateBlocksOnChannel's item for the rest of
// this loop iteration, including the tryNormalValidation fall-through, which must see it
// unmodified.
func mergeFreshlyWritten(sets ...map[chainhash.Hash]map[fileformat.FileType]struct{}) map[chainhash.Hash]map[fileformat.FileType]struct{} {
	merged := make(map[chainhash.Hash]map[fileformat.FileType]struct{})

	for _, set := range sets {
		for hash, types := range set {
			dst := merged[hash]
			if dst == nil {
				dst = make(map[fileformat.FileType]struct{}, len(types))
				merged[hash] = dst
			}

			for fileType := range types {
				dst[fileType] = struct{}{}
			}
		}
	}

	return merged
}

// removeCatchupSubtreeFiles deletes exactly the peer-supplied subtree blobs THIS attempt itself
// wrote, type by type, for the block (bitcoin-sv/teranode#4692). Used on BOTH the plain
// quick-validation failure (before the retry, by quick validation once the block holds its reserved
// id or on a netting store below the checkpoint and by normal validation otherwise, which
// re-creates the files) and the corrupt-body path (which aborts for a fresh re-download from another peer) — on both the
// full-validation and quick-validation branches, not just a failed quick validation.
//
// freshlyWritten restricts deletion to the (hash, fileType) pairs this attempt is known to have
// freshly written; a hash absent from the map, or present with only some of its types marked
// fresh, is handled correctly by this per-type check with no special-casing needed. A doctored
// body naming a hash that was ALREADY on disk when this attempt started therefore can never
// trigger deletion of any of that hash's promoted blobs, even when a sibling type for the same
// hash happens to be freshly written for an unrelated reason: every producer marks a pair fresh
// only on the branch that ran BECAUSE the blob was not present, so an already-present (possibly
// promoted) blob is never marked. The two fetch producers mark after their own Set succeeds
// (fetchAndStoreSubtree / fetchAndStoreSubtreeData in get_blocks.go); quick validation's
// FileTypeSubtree producer marks at enqueue time instead, from the already-present full subtrees
// carried synchronously off the prefetch read, because its write is handed to an asynchronous worker
// (quick_validate.go). Marking before the write lands is harmless here: a pair whose write never
// lands is simply not on disk, and Del tolerates ErrNotFound.
//
// Per-attempt freshness is not sufficient on its own, so a RUN-scoped guard sits on top of it.
// The catch-up fetch pool runs blockvalidation_fetch_num_workers blocks concurrently and quick
// validation's own FileTypeSubtree write is handed to an asynchronous worker, so two attempts in
// one run can both pass the not-present check for the same subtree hash and both record it as
// freshly written. catchupCtx.committedSubtrees closes the case that matters: any hash a block
// which has already COMMITTED in this run depends on is skipped here, whichever attempt wrote it.
// Registration happens at validateBlocksOnChannel's single success tail, and that consumer loop is
// sequential, so it always precedes a later block's cleanup.
//
// RESIDUAL: an in-flight sibling that has NOT yet committed can still lose a blob this attempt
// also wrote, and re-fetches it. That is a transient cost — never a poisoned hash and never a peer
// strike — and it is the same residual the ctx.Done() cleanup skip already accepts by design.
// Do not "fix" any of this by widening or narrowing the type list instead: narrowing to
// SubtreeToCheck alone would leave quick validation's own FileTypeSubtree — built from the corrupt
// body — on disk for findLocalSubtreeFile to reuse on retry, which is the on-disk poison this
// tracker exists to remove safely.
//
// FileTypeSubtreeMeta is deliberately excluded from the type list entirely — this is a behaviour
// change from the wide, unconditional delete this helper used to perform. No producer in this
// package ever proves FileTypeSubtreeMeta fresh (quick validation explicitly skips writing it for
// performance; the full-validation fetch path never writes it either — it is only written by
// downstream full subtree validation), so this helper can never safely conclude it was written by
// this attempt. Leaving an untouched, non-fresh SubtreeMeta blob behind is bounded by its own
// existing retention/DAH policy, exactly like any other non-fresh blob under this design.
func (u *Server) removeCatchupSubtreeFiles(ctx context.Context, catchupCtx *CatchupContext, freshlyWritten map[chainhash.Hash]map[fileformat.FileType]struct{}) error {
	for subtreeHash, freshTypes := range freshlyWritten {
		if catchupCtx.subtreeCommitted(subtreeHash) {
			// A block already committed in this run depends on this hash — see the run-scoped
			// guard documented above. Applying the filter here covers all three call sites.
			//
			// Named by the run it belongs to, like every other log on this path, so interleaved
			// catch-up runs stay attributable. Derived on the skip path only, and guarded: this
			// helper tolerates a nil catchupCtx (and a context built without a target block).
			runHash := "unknown"
			if catchupCtx != nil && catchupCtx.blockUpTo != nil {
				runHash = catchupCtx.blockUpTo.Hash().String()
			}

			u.logger.Debugf("[catchup:removeCatchupSubtreeFiles][%s] keeping subtree %s: a committed block in this run depends on it", runHash, subtreeHash.String())

			continue
		}

		for fileType := range freshTypes {
			if fileType == fileformat.FileTypeSubtreeMeta {
				// No producer ever marks this fresh, but guard explicitly in case that
				// ever changes: SubtreeMeta is never eligible for deletion here.
				continue
			}

			if err := u.subtreeStore.Del(ctx, subtreeHash[:], fileType); err != nil {
				if !errors.Is(err, errors.ErrNotFound) {
					return errors.NewProcessingError("[catchup] failed to remove %s file %s", fileType, subtreeHash.String(), err)
				}
			}
		}
	}

	return nil
}

// getLowestCheckpointHeight returns the height of the lowest checkpoint
func getLowestCheckpointHeight(checkpoints []chaincfg.Checkpoint) uint32 {
	if len(checkpoints) == 0 {
		return 0
	}

	lowestHeight := uint32(checkpoints[0].Height)
	for _, checkpoint := range checkpoints[1:] {
		if uint32(checkpoint.Height) < lowestHeight {
			lowestHeight = uint32(checkpoint.Height)
		}
	}
	return lowestHeight
}

// checkSecretMiningFromCommonAncestor detects if a peer withheld blocks (secret mining).
//
// A common ancestor more than SecretMiningThreshold blocks back is a necessary but not
// sufficient signal: a legitimate reorg carrying more accumulated proof-of-work can fork
// just as deeply. The malicious verdict is therefore gated on WORK, not depth — a deep
// fork is only treated as secret mining when the chain the peer offers fails to exceed
// our local validated chainwork. This keeps the reputation penalty ("peer is malicious")
// separate from the policy decision of whether to auto-apply a deep reorg, which is
// enforced independently by validateForkDepth against coinbase maturity.
//
// Parameters:
//   - ctx: Context for cancellation
//   - blockUpTo: Target block being synced to
//   - baseURL: Peer URL for metrics
//   - commonAncestorHash: Hash of the common ancestor
//   - commonAncestorMeta: Metadata of the common ancestor
//   - bestMeta: The accepted chain tip findCommonAncestor measured the ancestor against,
//     supplying both the height for the depth trigger and the chainwork for the work gate
//   - offeredHeaders: Peer's headers after the common ancestor (the candidate chain)
//
// Returns:
//   - error: If secret mining is detected, or the deep fork cannot be safely followed
func (u *Server) checkSecretMiningFromCommonAncestor(ctx context.Context, blockUpTo *model.Block, peerID, baseURL string, commonAncestorHash *chainhash.Hash, commonAncestorMeta *model.BlockHeaderMeta, bestMeta *model.BlockHeaderMeta, offeredHeaders []*model.BlockHeader) error {
	// The tip arrives from findCommonAncestor rather than being read again here, so the depth
	// trigger, the work gate and the ancestor selection all reason about one fixed tip. Re-reading
	// let them disagree: the ancestor is selected against a tip that may since have moved, and a
	// decrease would make the ancestor exceed it and trip the height check below, throwing away
	// a sound catchup over our own local reorg. That trip is reported as a service error, so the
	// peer is not charged for it, but the catchup is lost all the same. A missing tip means the
	// caller skipped that step, which is our fault, not the peer's: abort without penalising it.
	if bestMeta == nil {
		u.logger.Warnf("[catchup][%s] no best block header for secret-mining check from peer %s - aborting without flagging malicious", blockUpTo.Hash().String(), baseURL)
		return errors.NewServiceError("[catchup][%s] no best block header available for secret-mining check", blockUpTo.Hash().String())
	}

	currentHeight := bestMeta.Height

	// findCommonAncestor rejects any candidate above this same tip, so this cannot trip while
	// both steps share one read — it is kept as a guard on that arrangement, and on the uint32
	// subtraction below. Both heights come from our own blockchain store, so a trip means our
	// state is inconsistent with itself, never that the peer misbehaved: ServiceError, so the
	// caller retries locally rather than charging the peer.
	if commonAncestorMeta.Height > currentHeight {
		return errors.NewServiceError("[catchup][%s] common ancestor height %d is ahead of current height %d - this should not happen", blockUpTo.Hash().String(), commonAncestorMeta.Height, currentHeight)
	}

	blocksBehind := currentHeight - commonAncestorMeta.Height

	// If we're not far enough in the chain, or the ancestor is not too far behind, it's not secret mining
	if currentHeight <= u.settings.BlockValidation.SecretMiningThreshold || blocksBehind <= u.settings.BlockValidation.SecretMiningThreshold {
		return nil
	}

	// The fork is deep. Without any offered headers we cannot weigh the candidate chain, so we
	// can prove neither that it is heavier nor that it is a withheld shorter chain. Treat this
	// like any other uncertainty: abort without penalising the peer.
	if len(offeredHeaders) == 0 {
		u.logger.Warnf("[catchup][%s] deep fork from peer %s (%d blocks behind) but no offered headers to weigh - aborting without flagging malicious", blockUpTo.Hash().String(), baseURL, blocksBehind)
		return errors.NewProcessingError("[catchup][%s] deep fork with no offered headers to compare chainwork from common ancestor at height %d", blockUpTo.Hash().String(), commonAncestorMeta.Height)
	}

	// Weigh the offered chain's cumulative work against our own before penalising.
	if offeredChainHasMoreWork(bestMeta.ChainWork, commonAncestorMeta, offeredHeaders) {
		// A legitimate heavier chain that happens to fork deep. Follow it; do not penalise the peer.
		u.logger.Infof("[catchup][%s] deep reorg (%d blocks) from peer %s carries more validated work than local chain - following heavier chain, not flagging secret mining", blockUpTo.Hash().String(), blocksBehind, baseURL)
		return nil
	}

	// A deep fork that offers no additional work: potential secret mining (withheld shorter chain).
	u.logger.Errorf("[catchup][%s] is potentially a secretly mined chain from common ancestor %s at height %d, ignoring", blockUpTo.Hash().String(), commonAncestorHash.String(), commonAncestorMeta.Height)

	// Record error metric for secret mining
	if prometheusCatchupErrors != nil && peerID != "" {
		prometheusCatchupErrors.WithLabelValues(peerID, "secret_mining").Inc()
	}

	// Log metrics for secret mining detection
	u.logger.Warnf("[catchup:secret_mining] Detected potential secret mining from peer %s: ancestor height %d, current height %d, difference %d > threshold %d | metrics: detected=1 height_difference=%d threshold=%d",
		baseURL, commonAncestorMeta.Height, currentHeight, currentHeight-commonAncestorMeta.Height, u.settings.BlockValidation.SecretMiningThreshold,
		currentHeight-commonAncestorMeta.Height, u.settings.BlockValidation.SecretMiningThreshold)

	// Record the malicious attempt for this peer
	u.reportCatchupMalicious(ctx, peerID, "secret_mining")

	// Banning is handled by the P2P service: the malicious report above raises
	// the peer's ban score, and repeated offenses cross the ban threshold.
	u.logger.Errorf("[catchup][%s] SECURITY: Peer %s attempted secret mining - reported as malicious for ban scoring", blockUpTo.Hash().String(), baseURL)

	return errors.NewServiceError("[catchup][%s] is potentially a secretly mined chain from common ancestor at height %d, ignoring", blockUpTo.Hash().String(), commonAncestorMeta.Height)
}

// offeredChainHasMoreWork reports whether the chain offered by the peer — the common
// ancestor extended by offeredHeaders — carries strictly more cumulative proof-of-work
// than our local validated best chain (localChainWork, the best block header's cumulative
// work). It distinguishes a legitimate heavier deep reorg from a withheld shorter-work
// chain ("secret mining").
//
// Parameters:
//   - localChainWork: Cumulative work of the local best chain tip (big-endian bytes)
//   - commonAncestorMeta: Metadata of the common ancestor (supplies its cumulative work)
//   - offeredHeaders: Peer's headers after the common ancestor
//
// Returns:
//   - bool: True if the offered chain has strictly more cumulative work than the local chain
func offeredChainHasMoreWork(localChainWork []byte, commonAncestorMeta *model.BlockHeaderMeta, offeredHeaders []*model.BlockHeader) bool {
	// ChainWork is stored big-endian (see stores/blockchain/sql calculateAndPrepareChainWork),
	// so SetBytes reconstructs the cumulative work value directly.
	localWork := new(big.Int).SetBytes(localChainWork)

	return offeredChainWork(commonAncestorMeta, offeredHeaders).Cmp(localWork) > 0
}

// offeredChainWork returns the cumulative work of the common ancestor extended by
// offeredHeaders: the ancestor's stored chainwork plus each offered block's work, mirroring
// work.CalculateWork (work = 2^256 / (target+1)).
func offeredChainWork(commonAncestorMeta *model.BlockHeaderMeta, offeredHeaders []*model.BlockHeader) *big.Int {
	offeredWork := new(big.Int).SetBytes(commonAncestorMeta.ChainWork)
	for _, header := range offeredHeaders {
		if header == nil {
			continue
		}

		bits := binary.LittleEndian.Uint32(header.Bits.CloneBytes())
		offeredWork.Add(offeredWork, work.CalcBlockWork(bits))
	}

	return offeredWork
}

// validateBatchHeaders validates a batch of block headers.
//
// Parameters:
//   - ctx: Context for cancellation
//   - headers: Headers to validate
//
// Returns:
//   - error: If any header fails validation
//
// Validates each header for:
// - Proof of work
// - Merkle root sanity
// - Timestamp bounds
// - Checkpoint conflicts (if height is known)
//
// Processes headers individually with context cancellation checks.
func (u *Server) validateBatchHeaders(ctx context.Context, headers []*model.BlockHeader) error {
	if len(headers) == 0 {
		return nil
	}

	// Note: Checkpoint validation is handled separately in verifyCheckpointsInHeaderChain()
	// This function focuses on basic header validation (PoW, merkle root, timestamp)

	for i, header := range headers {
		// Check context cancellation
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// Validate proof of work
		if err := catchup.ValidateHeaderProofOfWork(header, u.settings.ChainCfgParams); err != nil {
			u.logger.Errorf("[catchup:validateBatchHeaders] header %d/%d fails PoW validation: %v",
				i+1, len(headers), err)
			return err
		}

		// Validate merkle root
		if err := catchup.ValidateHeaderMerkleRoot(header); err != nil {
			u.logger.Errorf("[catchup:validateBatchHeaders] header %d/%d has invalid merkle root: %v",
				i+1, len(headers), err)
			return err
		}

		// Validate timestamp
		if err := catchup.ValidateHeaderTimestamp(header); err != nil {
			u.logger.Errorf("[catchup:validateBatchHeaders] header %d/%d has invalid timestamp: %v",
				i+1, len(headers), err)
			return err
		}

		// Checkpoint validation is handled separately in verifyCheckpointsInHeaderChain()
	}

	u.logger.Debugf("[catchup:validateBatchHeaders] validated %d headers successfully", len(headers))
	return nil
}

// newHashFromStr converts the passed big-endian hex string into a
// chainhash.Hash.  It only differs from the one available in chainhash in that
// it panics on an error since it will only (and must only) be called with
// hard-coded, and therefore known good, hashes.
func newHashFromStr(hexStr string) *chainhash.Hash {
	hash, err := chainhash.NewHashFromStr(hexStr)
	if err != nil {
		panic(err)
	}

	return hash
}
