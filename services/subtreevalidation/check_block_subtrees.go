package subtreevalidation

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/adaptivefetch"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/pkg/txrules"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation/subtreevalidation_api"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"golang.org/x/sync/errgroup"
)

// bufioReaderPool reduces GC pressure by reusing bufio.Reader instances.
// With 14,496 subtrees per block, using 32KB buffers provides excellent I/O performance
// while dramatically reducing memory pressure and GC overhead (16x reduction from previous 512KB).
var bufioReaderPool = sync.Pool{
	New: func() interface{} {
		return bufio.NewReaderSize(nil, 1024*1024) // Temp changed to 1MB buffer for scaling env - 32KB buffer - optimized for sequential I/O
	},
}

// countingReadCloser wraps an io.ReadCloser and counts bytes read
type countingReadCloser struct {
	reader    io.ReadCloser
	bytesRead *uint64 // Pointer to allow external access to count
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.reader.Read(p)
	atomic.AddUint64(c.bytesRead, uint64(n))
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.reader.Close()
}

// CheckBlockSubtrees validates that all subtrees referenced in a block exist in storage.
//
// subtree information for blocks that reference unavailable subtrees.
// loadSubtreeBatch fetches and deserializes the transactions for one batch of
// subtrees. It is the read-only LOAD phase of CheckBlockSubtrees: it reads
// subtree files (or fetches them from a peer), writes the content-addressed
// FileTypeSubtreeToCheck marker, and decodes the subtree's transactions into
// memory. It performs NO UTXO Spend/Create, so it is safe to run ahead of — and
// concurrently with — the PROCESS phase (processTransactionsInLevels) of an
// earlier batch. See the producer/consumer pipeline in CheckBlockSubtrees.
//
// On success it returns the batch's transactions consolidated into a single
// slice plus the per-subtree arenas backing their script data, and, by index in
// batchSubtrees, whether the slice carries every tx of that subtree: not for a
// subtree skipped by optimistic adaptive fetch, nor for one whose kept-aside txs
// alone were loaded. The caller MUST
// release the arenas (putSubtreeArena) once processTransactionsInLevels has
// consumed the txs. On error it releases any arenas it allocated before
// returning, so the caller never has to clean up after a failed load.
//
// ctx governs the batch load itself (errgroup, store reads) and is the
// pipeline's cancellable per-load context — when CheckBlockSubtrees aborts
// (a later batch's processing fails) this ctx is cancelled to stop the load.
// fetchCtx is the durable top-level request context, deliberately NOT derived
// from the pipeline's load-abort context: it governs only the on-demand peer
// subtree_data download (see the rationale at the fetch site) so that a
// cross-batch abort does not cancel an in-flight peer fetch and trigger the
// peer's storer.Abort. Pass the same context for both only when there is no
// pipeline (e.g. tests).
func (u *Server) loadSubtreeBatch(ctx, fetchCtx context.Context, request *subtreevalidation_api.CheckBlockSubtreesRequest, batchSubtrees []chainhash.Hash, peerID string, dah uint32) (allTransactions []*bt.Tx, batchArenas []*bt.Arena, carried []bool, err error) {
	// Load transactions for this batch of subtrees in parallel
	subtreeTxs := make([][]*bt.Tx, len(batchSubtrees))
	carried = make([]bool, len(batchSubtrees))
	batchArenas = make([]*bt.Arena, len(batchSubtrees))
	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, g, u.settings.SubtreeValidation.CheckBlockSubtreesConcurrency)

	for subtreeIdx, subtreeHash := range batchSubtrees {
		subtreeHash := subtreeHash
		subtreeIdx := subtreeIdx

		g.Go(func() (err error) {
			subtreeToCheck, err := u.getSubtreeToCheck(gCtx, request, subtreeHash, peerID, dah)
			if err != nil {
				return err
			}

			// Adaptive-fetch gate: when optimistic, skip subtreeData entirely.
			//
			// What this skip is: the work below is only a prewarm. It bulk-loads
			// the subtree's txs from subtreeData so the real validation step
			// (ValidateSubtreeInternal, run for every subtree further down) finds
			// them already cached. Skipping it leaves subtreeTxs[subtreeIdx] nil,
			// so the bulk processTransactionsInLevels does nothing for this subtree.
			//
			// What this skip is NOT: it does not skip validation. Every subtree
			// still goes through ValidateSubtreeInternal below, which checks the
			// UTXO store for each tx and fetches anything genuinely missing from
			// peers on demand (getSubtreeMissingTxs → processMissingTransactions).
			// So if the optimistic assumption is wrong — a tx was not delivered by
			// propagation — that tx is still recovered and validated normally. The
			// only cost of a wrong guess is bandwidth (the tx is fetched during
			// validation instead of being prewarmed here); correctness and data
			// integrity are never at risk.
			//
			// Capture the live mode (not just the boolean) so the
			// observation we record below can be tagged with the mode
			// the work was actually performed in. Subtree workers run
			// concurrently via the errgroup and the mode can transition
			// between sample and Record; tagging the observation lets
			// the state machine drop cross-mode samples instead of
			// applying them to the wrong window.
			modeAtSample := u.adaptiveFetch.Mode()
			optimistic := modeAtSample == adaptivefetch.ModeOptimistic

			if !optimistic {
				// PHASE 2: Exact pre-allocation. Only sized when we will actually
				// populate the slice (pessimistic path). In optimistic mode we
				// leave subtreeTxs[subtreeIdx] as nil to avoid allocating a
				// large *bt.Tx-pointer backing array that would never be filled —
				// downstream consolidation handles nil/empty entries naturally.
				subtreeTxs[subtreeIdx] = make([]*bt.Tx, 0, subtreeToCheck.Length())

				// Allocate a per-subtree arena for zero-copy script decoding.
				// The arena is stored in batchArenas[subtreeIdx] so it can be released
				// after processTransactionsInLevels consumes the batch's txs.
				// Only allocated on the pessimistic path; in optimistic mode no
				// subtreeData is fetched, so no arena is needed and
				// batchArenas[subtreeIdx] stays nil (the release loops guard on nil).
				arena := getSubtreeArena()
				batchArenas[subtreeIdx] = arena

				subtreeDataExists, err := u.subtreeStore.Exists(gCtx, subtreeHash[:], fileformat.FileTypeSubtreeData)
				if err != nil {
					return errors.NewProcessingError("[CheckBlockSubtrees][%s] failed to check if subtree data exists in store", subtreeHash.String(), err)
				}

				// A peer subtree stored with conflicting txs kept aside had its other txs
				// validated when it arrived; only the kept-aside txs need prewarming.
				keptAside, keptAsideLoaded, err := u.keptAsideToPrewarm(gCtx, subtreeToCheck, subtreeDataExists)
				if err != nil {
					return err
				}

				if keptAsideLoaded {
					subtreeTxs[subtreeIdx] = keptAside
				} else if !subtreeDataExists {
					// get the subtree data from the peer and process it directly
					url, joinErr := util.JoinPeerURL(request.BaseUrl, "subtree_data", subtreeHash.String())
					if joinErr != nil {
						// Reported on its own rather than through the fetch failure below: there
						// is no target URL when the join is what failed, so "from <empty>" reads
						// like a formatting bug rather than an unusable peer base URL. The base
						// itself is not echoed, because it may carry credentials.
						return errors.NewServiceError("[CheckBlockSubtrees][%s] invalid peer base URL", subtreeHash.String(), joinErr)
					}

					// Retry on 503 — peer's asset service may reject under admission control
					// while it generates the file on-demand from Aerospike.
					//
					// IMPORTANT: pass fetchCtx, NOT ctx or gCtx, to the HTTP fetch and the
					// stream processor. Both ctx (the pipeline's per-load context) and gCtx
					// (the errgroup's child of ctx) are cancelled when this load is aborted —
					// either by a sibling subtree failing in this batch (gCtx) or by a LATER
					// batch's processing failing, which cancels the pipeline load context
					// (ctx). Cancelling here closes the upstream connection, so the peer
					// aborts its on-demand creation (storer.Abort), discarding work already
					// paid for in Aerospike reads. fetchCtx is the durable top-level request
					// context, independent of both abort paths, so each fetch completes (or
					// hits its own http_streaming_timeout) and the peer finishes writing its
					// subtreeData file — converting otherwise-wasted Aerospike work into a
					// pre-warmed cache for the next retry. The trade-off is that abort
					// detection waits for in-flight peers instead of cancelling early;
					// acceptable here because the per-fetch streaming timeout still bounds it.
					body, subtreeDataErr := util.DoHTTPRequestBodyReaderWithRetry(fetchCtx, url)
					if subtreeDataErr != nil {
						return errors.NewServiceError("[CheckBlockSubtrees][%s] failed to get subtree data from %s", subtreeHash.String(), url, subtreeDataErr)
					}

					// Wrap with counting reader to track bytes downloaded
					var bytesRead uint64
					countingBody := &countingReadCloser{
						reader:    body,
						bytesRead: &bytesRead,
					}

					// Process transactions directly from the stream while storing to disk.
					// Same rationale as above for using fetchCtx instead of ctx/gCtx.
					err = u.processSubtreeDataStream(fetchCtx, subtreeToCheck, countingBody, &subtreeTxs[subtreeIdx], dah, arena)
					_ = countingBody.Close()

					// Track bytes downloaded from peer after stream is consumed
					// Decouple the context to ensure tracking completes even if parent context is cancelled
					if u.p2pClient != nil && peerID != "" {
						trackCtx, _, deferFn := tracing.DecoupleTracingSpan(gCtx, "subtreevalidation", "recordBytesDownloaded")
						defer deferFn()
						if err := u.p2pClient.RecordBytesDownloaded(trackCtx, peerID, bytesRead); err != nil {
							u.logger.Warnf("[CheckBlockSubtrees][%s] failed to record %d bytes downloaded from peer %s: %v", subtreeHash.String(), bytesRead, peerID, err)
						}
					}

					if err != nil {
						return errors.NewProcessingError("[CheckBlockSubtrees][%s] failed to process subtree data stream", subtreeHash.String(), err)
					}
				} else {
					// SubtreeData exists, extract transactions from stored file
					err = u.extractAndCollectTransactions(gCtx, subtreeToCheck, &subtreeTxs[subtreeIdx], arena)
					if err != nil {
						return errors.NewProcessingError("[CheckBlockSubtrees][%s] failed to extract transactions", subtreeHash.String(), err)
					}
				}

				// the whole subtree data was read, so the batch carries every tx
				carried[subtreeIdx] = !keptAsideLoaded
			}

			// Record a synthetic warm-up observation for the adaptive-fetch
			// state machine. The rationale (why MissingFetches is 0 today,
			// why that is safe, and the TODO to plumb real counts) lives
			// once on adaptivefetch.State.RecordSyntheticWarmup. The State is
			// armed on first FSM RUNNING (see Server), so a node stays
			// pessimistic through cold-start IBD and only earns optimism once
			// proven synced.
			u.adaptiveFetch.RecordSyntheticWarmup(modeAtSample, subtreeToCheck.Length(), 0)

			return nil
		})
	}

	if err = g.Wait(); err != nil {
		// Release arenas allocated by goroutines that completed before the error.
		for i := range batchArenas {
			if batchArenas[i] != nil {
				putSubtreeArena(batchArenas[i])
			}
		}

		return nil, nil, nil, errors.NewProcessingError("[CheckBlockSubtrees] failed to load subtree transactions", err)
	}

	// Collect all transactions from this batch of subtrees
	// Calculate exact capacity needed across all subtrees in this batch to avoid reallocations
	totalTxCapacity := 0
	for _, txs := range subtreeTxs {
		totalTxCapacity += len(txs)
	}

	allTransactions = make([]*bt.Tx, 0, totalTxCapacity)
	for _, txs := range subtreeTxs {
		if len(txs) > 0 {
			allTransactions = append(allTransactions, txs...)
		}
	}

	return allTransactions, batchArenas, carried, nil
}

// getSubtreeToCheck returns the node list of subtreeHash: from a local subtree
// file when one exists (FileTypeSubtreeToCheck or FileTypeSubtree), otherwise
// fetched from the peer, checked against its root, and stored as
// FileTypeSubtreeToCheck with the given DAH. A subtree with zero nodes is
// refused however it was obtained.
func (u *Server) getSubtreeToCheck(ctx context.Context, request *subtreevalidation_api.CheckBlockSubtreesRequest, subtreeHash chainhash.Hash, peerID string, dah uint32) (*subtreepkg.Subtree, error) {
	// A subtree may be available locally under either:
	//   - FileTypeSubtreeToCheck — fetched from a peer, pending validation
	//   - FileTypeSubtree        — already validated (e.g. legacy catch-up's
	//                               quickValidationMode validated txs inline
	//                               before writing the subtree)
	// We must consult both before falling back to an HTTP fetch. Otherwise
	// CheckBlockSubtrees will try to HTTP-download a subtree we already have
	// — and for baseURL="legacy" the synthetic URL has no scheme, so the
	// request fails outright.
	localFileType, localExists, err := u.findLocalSubtreeFile(ctx, subtreeHash)
	if err != nil {
		return nil, errors.NewStorageError("[CheckBlockSubtrees][%s] failed to check if subtree exists in store", subtreeHash.String(), err)
	}

	var subtreeToCheck *subtreepkg.Subtree

	if localExists {
		// read from whichever local file we found
		subtreeReader, err := u.subtreeStore.GetIoReader(ctx, subtreeHash[:], localFileType)
		if err != nil {
			return nil, errors.NewStorageError("[CheckBlockSubtrees][%s] failed to get subtree from store", subtreeHash.String(), err)
		}
		defer subtreeReader.Close()

		// Use pooled bufio.Reader to reduce allocations (eliminates 50% of GC pressure)
		bufferedReader := bufioReaderPool.Get().(*bufio.Reader)
		bufferedReader.Reset(subtreeReader)
		defer func() {
			bufferedReader.Reset(nil) // Clear reference before returning to pool
			bufioReaderPool.Put(bufferedReader)
		}()

		subtreeToCheck, err = subtreepkg.NewSubtreeFromReader(bufferedReader)
		if err != nil {
			return nil, errors.NewProcessingError("[CheckBlockSubtrees][%s] failed to deserialize subtree", subtreeHash.String(), err)
		}
	} else {
		// get the subtree from the peer
		url, joinErr := util.JoinPeerURL(request.BaseUrl, "subtree", subtreeHash.String())
		if joinErr != nil {
			return nil, errors.NewServiceError("[CheckBlockSubtrees][%s] invalid peer base URL", subtreeHash.String(), joinErr)
		}

		// Bound the body at the receive-side policy cap (MaxIncomingSubtreeBytes) so a
		// malicious peer can't OOM us by streaming oversized responses. This must be
		// independent of local BlockAssembly.MaximumMerkleItemsPerSubtree, which only
		// controls what *this node* assembles; peers may legitimately produce larger subtrees.
		maxSubtreeBytes := u.settings.SubtreeValidation.MaxIncomingSubtreeBytes

		// Retry a 429/503 rather than failing the whole block on one rate-limited GET.
		subtreeNodeBytes, err := util.DoHTTPRequestBoundedWithRetry(ctx, url, maxSubtreeBytes)
		if err != nil {
			return nil, errors.NewServiceError("[CheckBlockSubtrees][%s] failed to get subtree from %s", subtreeHash.String(), url, err)
		}

		// Track bytes downloaded from peer
		if u.p2pClient != nil && peerID != "" {
			if err := u.p2pClient.RecordBytesDownloaded(ctx, peerID, uint64(len(subtreeNodeBytes))); err != nil {
				u.logger.Warnf("[CheckBlockSubtrees][%s] failed to record %d bytes downloaded from peer %s: %v", subtreeHash.String(), len(subtreeNodeBytes), peerID, err)
			}
		}

		// Bound the leaf count by the receive-side cap (same rationale as the body cap above):
		// peers may legitimately produce subtrees larger than the local assembly policy. The
		// bounded HTTP read already enforces this, but we keep the explicit check as a guard
		// before subtreepkg.NewIncompleteTreeByLeafCount allocates against the count.
		leafCount := len(subtreeNodeBytes) / chainhash.HashSize
		maxIncomingLeaves := int(maxSubtreeBytes / int64(chainhash.HashSize))
		if err := validateSubtreeLeafCount(subtreeHash, leafCount, maxIncomingLeaves); err != nil {
			return nil, err
		}

		var subtreeBytes []byte

		subtreeToCheck, subtreeBytes, err = subtreeToCheckFromNodes(subtreeHash, leafCount, func(i int) (nodeHash chainhash.Hash) {
			copy(nodeHash[:], subtreeNodeBytes[i*chainhash.HashSize:(i+1)*chainhash.HashSize])
			return nodeHash
		})
		if err != nil {
			return nil, err
		}

		// Store the subtreeToCheck marker for later processing, with a DAH of
		// current block height + subtree-validation retention (set above).
		if err = u.subtreeStore.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck, subtreeBytes, options.WithDeleteAt(dah)); err != nil {
			// ErrBlobAlreadyExists is benign HERE: the filename is the merkle
			// root of the nodes (verified above), so an existing file holds the
			// same transaction list, which is all this call site needs. This
			// happens when the same block is validated concurrently (announced by
			// two peers) or retried after a partial attempt — racing on this
			// write must not fail the block. Mirrors the same handling for
			// FileTypeSubtree/FileTypeSubtreeMeta in ValidateSubtreeInternal.
			//
			// Do NOT generalise this to "the file is content-addressed, so the
			// bytes are identical". The ConflictingNodes trailer sits after the
			// merkle-committed nodes and is NOT covered by the root hash, and
			// markConflictingTxsInSubtrees rewrites it in place afterwards. Two
			// files under one subtree key can therefore disagree about which
			// transactions are conflicting — which is why that trailer is treated
			// as a candidate index and re-checked against the candidate chain,
			// never trusted as a per-block fact.
			if errors.Is(err, errors.ErrBlobAlreadyExists) {
				u.logger.Warnf("[CheckBlockSubtrees][%s] subtreeToCheck already exists in store", subtreeHash.String())
			} else {
				return nil, errors.NewProcessingError("[CheckBlockSubtrees][%s] failed to store subtreeToCheck", subtreeHash.String(), err)
			}
		}
	}

	// Reject a zero-node subtree however it was obtained (bitcoin-sv/teranode#4692). The fetch
	// branch above already errors on a zero-leaf count before storing, but a zero-node blob
	// already sitting on disk reaches this point through the local-read branch with no other
	// check. A subtree always carries at least one node, so an empty one here is junk; abort
	// this subtree's worker so the block never reaches block.Valid with an empty subtree. This
	// keeps the model-side "emptied first subtree" case reachable only via our own concurrent
	// node release, not via peer-supplied data. Only a blob already on our disk gets here, so the
	// error is local: it is not the serving peer's response.
	if subtreeToCheck.Length() == 0 {
		return nil, errors.NewProcessingError("[CheckBlockSubtrees][%s] subtree has zero nodes", subtreeHash.String())
	}

	return subtreeToCheck, nil
}

// feedsBlockAssembly reports whether a block's transactions may be added to
// block assembly. Only when the FSM state allows it (stateFeeds: RUNNING, or a
// short catchup from RUNNING that keeps the hand-off), and only when the block is
// not above tip+1: a height locktime final there may not be final at tip+1.
//
// A block under other transaction rules than tip+1 (a side block below Genesis or
// Chronicle) still feeds. Its txs carry the block's height, and block assembly's era
// filter drops them and records the drop, so a descendant in a later block of the
// same fork, under tip+1's rules, is dropped with them. Withholding them here would
// leave block assembly unaware of them, and let such a descendant in without its
// parent. A block that feeds even when it does not extend the tip keeps the txs of a
// competitor that loses in the template.
func (u *Server) feedsBlockAssembly(ctx context.Context, stateFeeds bool, blockHeight uint32) (bool, error) {
	if !stateFeeds {
		return false, nil
	}

	_, tipMeta, err := u.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return false, errors.NewServiceError("failed to get best block header", err)
	}

	return blockHeight <= tipMeta.Height+1, nil
}

// CheckBlockSubtrees validates every subtree a block references, fetching any it
// does not hold, and reports whether the block's transactions are valid.
//
// Every error return goes through errors.WrapGRPC. teranode's *Error has no
// GRPCStatus method and the gRPC server installs no error-converting interceptor,
// so a bare *Error crosses the wire as codes.Unknown and the caller's
// errors.UnwrapGRPC rebuilds only a generic ERR_ERROR. Block validation then
// cannot tell this node's own faults from a bad block, and charges them to the
// peer that served it (issues 1031 and 1368). WrapGRPC carries the whole chain in
// the status details, consensus verdicts included.
func (u *Server) CheckBlockSubtrees(ctx context.Context, request *subtreevalidation_api.CheckBlockSubtreesRequest) (*subtreevalidation_api.CheckBlockSubtreesResponse, error) {
	block, err := model.NewBlockFromBytes(request.Block)
	if err != nil {
		// This message is the status line the caller logs, so it names the real failure.
		return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockSubtrees] failed to deserialise block from request bytes", err))
	}

	if request.BaseUrl != "" {
		if err := util.ValidateURL(request.BaseUrl); err != nil {
			// No %v verb: errors.New* takes a trailing error as the wrapped cause,
			// so the verb would reach the caller's status line unformatted.
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[CheckBlockSubtrees] invalid BaseUrl", err))
		}
	}

	// Pre-CSV candidate block timestamp can be picked up cheaply from the block
	// header up front; the post-CSV candidate-parent MTP requires a blockchain
	// round-trip and is set up lower down, after the "all subtrees already
	// exist" early return so the no-work path skips the extra call.
	var candidateBlockTime uint32
	if block.Height < uint32(u.settings.ChainCfgParams.CSVHeight) {
		candidateBlockTime = block.Header.Timestamp
	}

	// Extract PeerID from request for tracking
	peerID := request.PeerId

	ctx, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "CheckBlockSubtrees",
		tracing.WithParentStat(u.stats),
		tracing.WithHistogram(prometheusSubtreeValidationCheckSubtree),
		tracing.WithLogMessage(u.logger, "[CheckBlockSubtrees] called for block %s at height %d", block.Hash().String(), block.Height),
	)
	defer deferFn()

	// Panic recovery to ensure pause lock is always released even on crashes
	defer func() {
		if r := recover(); r != nil {
			u.logger.Errorf("[CheckBlockSubtrees] PANIC recovered for block %s: %v", block.Hash().String(), r)
			// Panic is re-raised after this defer completes, ensuring all defers execute
			panic(r)
		}
	}()

	// Check which subtrees are missing, waiting for any in-flight validations to complete.
	// When a subtree notification and block notification arrive simultaneously, the subtree
	// handler may still be processing. Without waiting, we'd immediately mark it as missing
	// and fetch subtree_data from the peer's asset-cache (expensive Aerospike reconstruction),
	// which can fail under load and cascade into CATCHINGBLOCKS mode.
	//
	// The existence check is bounded-parallel: on NFS-backed blob stores each Exists call is
	// a network round-trip, so the sequential cost grows linearly with block size. Bounding
	// concurrency at CheckBlockSubtreesConcurrency keeps the burst predictable.
	subtreeMissing := make([]bool, len(block.Subtrees))
	existsGroup, existsCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, existsGroup, u.settings.SubtreeValidation.CheckBlockSubtreesConcurrency)

	for idx, subtreeHash := range block.Subtrees {
		idx := idx
		subtreeHash := subtreeHash

		existsGroup.Go(func() error {
			if u.quorum != nil {
				locked, exists, release, err := u.quorum.TryLockIfNotExistsWithTimeout(existsCtx, subtreeHash, fileformat.FileTypeSubtree)
				if err != nil {
					return errors.NewProcessingError("[CheckBlockSubtrees] Failed to acquire quorum lock or determine subtree existence", err)
				}

				if locked {
					// File doesn't exist and no one else is working on it — release lock and mark missing.
					release()
					subtreeMissing[idx] = true
					return nil
				}

				if !exists {
					// Timed out waiting for in-flight handler — still treat as missing.
					subtreeMissing[idx] = true
				}
				// exists==true: subtree was completed by in-flight handler — no action needed.
				return nil
			}

			subtreeExists, err := u.subtreeStore.Exists(existsCtx, subtreeHash[:], fileformat.FileTypeSubtree)
			if err != nil {
				return errors.NewProcessingError("[CheckBlockSubtrees] Failed to check if subtree exists in store", err)
			}
			if !subtreeExists {
				subtreeMissing[idx] = true
			}
			return nil
		})
	}

	if err := existsGroup.Wait(); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	missingSubtrees := make([]chainhash.Hash, 0, len(block.Subtrees))
	for idx, subtreeHash := range block.Subtrees {
		if subtreeMissing[idx] {
			missingSubtrees = append(missingSubtrees, *subtreeHash)
		}
	}

	// Every subtree we are about to reuse from the store was validated against
	// SOME chain, not against THIS block's chain. Double-spend validity depends
	// on the candidate's ancestry, so the ancestry-sensitive part of that verdict
	// has to be re-derived here even though everything else can be reused.
	//
	// This runs over the CACHED subtrees whether or not any others are missing.
	// Gating it on "all subtrees present" would leave a block that mixes one
	// fresh subtree with one replayed subtree unchecked, since the fresh-
	// validation path below only ever looks at the missing ones.
	cachedSubtrees := make([]chainhash.Hash, 0, len(block.Subtrees))

	for idx, subtreeHash := range block.Subtrees {
		if !subtreeMissing[idx] {
			cachedSubtrees = append(cachedSubtrees, *subtreeHash)
		}
	}

	// The probe below costs a store read per leaf of every listed cached subtree,
	// and the list is a peer claim until it is bound to the header. Bind it first,
	// so a repeated or unbound list is rejected before it reaches the store.
	bodyBound := false

	if len(cachedSubtrees) > 0 {
		dah := u.utxoStore.GetBlockHeight() + u.settings.GetSubtreeValidationBlockHeightRetention()

		if err = u.checkBlockBodyBound(ctx, request, block, peerID, dah); err != nil {
			return nil, errors.WrapGRPC(err)
		}

		bodyBound = true
	}

	if err = u.checkCachedSubtreesAgainstCandidateChain(ctx, block, cachedSubtrees); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	// Early return if all subtrees already exist - no need for pause logic
	if len(missingSubtrees) == 0 {
		return &subtreevalidation_api.CheckBlockSubtreesResponse{
			Blessed: true,
		}, nil
	}

	prometheusBlockMissingSubtrees.Add(float64(len(missingSubtrees)))
	prometheusBlockMissingSubtreesOutstanding.Add(float64(len(missingSubtrees)))

	defer prometheusBlockMissingSubtreesOutstanding.Sub(float64(len(missingSubtrees)))

	u.logger.Infof("[CheckBlockSubtrees] Found %d missing subtrees for block %s, proceeding with validation", len(missingSubtrees), block.Hash().String())

	// Post-CSV candidate-parent MTP for the validator's consensus-path
	// finality check (Options.CandidateParentMedianTime). Source matches
	// bitcoin-sv's pindexPrev->GetMedianTimePast() for a candidate at height H:
	// median of timestamps at [H-11, H-1] following the parent's actual chain.
	// We delegate to blockchainClient.GetBlockHeaders which has a fork-aware
	// SQL fallback (recursive parent_id CTE) — so a side-chain candidate
	// receives MTP for ITS parent chain, not the main chain at height H.
	// Required on every post-CSV consensus request: the validator hard-errors
	// when the field is missing, so failing to populate here would surface as
	// a downstream rejection rather than degrading silently.
	var candidateParentMedianTime uint32
	if block.Height >= uint32(u.settings.ChainCfgParams.CSVHeight) {
		var mtpErr error

		// fetchCandidateParentMedianTime already includes the parent hash in its
		// error messages, so we just wrap with our service tag here. Reaching the
		// inner error formatting without a nil check would dereference the parent
		// hash pointer; that nil-guard lives inside fetchCandidateParentMedianTime.
		candidateParentMedianTime, mtpErr = u.fetchCandidateParentMedianTime(ctx, block.Header.HashPrevBlock)
		if mtpErr != nil {
			return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockSubtrees] candidate-parent MTP", mtpErr))
		}
	}

	// BIP68 coin times along the candidate's own branch, for a candidate whose parent is off
	// the current chain (fetchCandidateForkMTPs).
	candidateFork, forkErr := u.fetchCandidateForkMTPs(ctx, block.Header.HashPrevBlock, block.Height)
	if forkErr != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockSubtrees] candidate branch coin times", forkErr))
	}

	// Capture the FSM state ONCE for the whole CheckBlockSubtrees call and reuse
	// it for both the per-batch processTransactionsInLevels pass and the
	// validateSubtree closure below. Querying it twice (once per pipeline) could
	// straddle an FSM transition and give the two pipelines divergent
	// WithAddTXToBlockAssembly settings for the same block. Bulk catch-up keeps
	// transactions out of block assembly; a short run can explicitly keep the hand-off.
	currentState, err := u.blockchainClient.GetFSMCurrentState(ctx)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockSubtrees] Failed to get FSM current state", err))
	}

	// Only RUNNING feeds block assembly. IDLE can follow an operator STOP while
	// a catchup batch is still validating historical blocks. The exception is a
	// short catchup that started from RUNNING: block validation asks to keep the
	// hand-off on, offering unseen fork transactions to the pool through the
	// existing RUNNING path (including its block-context queue-shed policy).
	// Either way the block must also pass feedsBlockAssembly's height gate.
	stateFeeds := *currentState == blockchain.FSMStateRUNNING ||
		(*currentState == blockchain.FSMStateCATCHINGBLOCKS && request.GetKeepBlockAssemblyHandoff())

	addTXToBlockAssembly, err := u.feedsBlockAssembly(ctx, stateFeeds, block.Height)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockSubtrees] Failed to decide block assembly feed", err))
	}

	// BATCHED SUBTREE LOADING: Get blockIds once before batching
	blockHeaderIDs, err := u.blockchainClient.GetBlockHeaderIDs(ctx, block.Header.HashPrevBlock, uint64(u.settings.GetUtxoStoreBlockHeightRetention()*2))
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockSubtrees] Failed to get block headers from blockchain client", err))
	}

	blockIds := make(map[uint32]bool, len(blockHeaderIDs))
	for _, blockID := range blockHeaderIDs {
		blockIds[blockID] = true
	}

	dah := u.utxoStore.GetBlockHeight() + u.settings.GetSubtreeValidationBlockHeightRetention()

	// During catch-up above the checkpoint, with the validator in this process,
	// each load batch is checked on all cores and written with
	// SpendAndCreateMulti (processTransactionsBatched). That path writes before
	// block.Valid runs, so it first proves the body is the one the header
	// commits to. The batch path never hands transactions to block assembly, so a
	// short catchup from RUNNING that keeps the hand-off on takes the level path.
	checker, batched := u.batchChecker(*currentState, block.Height)
	if addTXToBlockAssembly {
		checker, batched = nil, false
	}

	if batched && !bodyBound {
		if err = u.checkBlockBodyBound(ctx, request, block, peerID, dah); err != nil {
			return nil, errors.WrapGRPC(err)
		}
	}

	// Calculate batch size dynamically based on configured transaction batch size
	totalSubtrees := len(missingSubtrees)
	totalProcessedTxs := 0
	var subtreesBatchSize int

	txBatchSize := u.settings.SubtreeValidation.TxBatchSize

	if txBatchSize == 0 {
		// No batching - process all subtrees at once
		subtreesBatchSize = totalSubtrees
	} else if block.TransactionCount > 0 && len(block.Subtrees) > 0 {
		// Calculate exact txs per subtree using block metadata
		txsPerSubtree := int(block.TransactionCount / uint64(len(block.Subtrees)))
		if txsPerSubtree == 0 {
			subtreesBatchSize = 1
		} else {
			subtreesBatchSize = txBatchSize / txsPerSubtree
			if subtreesBatchSize == 0 {
				subtreesBatchSize = 1 // Minimum 1 subtree per batch
			}
		}
	} else {
		// Fallback if metadata not available (shouldn't happen)
		subtreesBatchSize = 1
		u.logger.Warnf("[CheckBlockSubtrees] Block metadata incomplete (txs=%d, subtrees=%d), using 1 subtree per batch",
			block.TransactionCount, len(block.Subtrees))
	}

	// Process subtrees in batches to limit memory usage. The read-only LOAD of
	// each batch (loadSubtreeBatch) is pipelined one batch ahead of the
	// ordered, UTXO-mutating PROCESS (processTransactionsInLevels) so the
	// otherwise-idle inter-batch gap overlaps with validation — see
	// runLoadProcessPipeline for the ordering and arena-release contract.
	numBatches := (totalSubtrees + subtreesBatchSize - 1) / subtreesBatchSize

	// releaseArenas returns a batch's per-subtree arenas to the pool. Called for
	// every batch whose txs are no longer referenced (after processing, or for a
	// loaded-ahead batch abandoned on abort).
	releaseArenas := func(arenas []*bt.Arena) {
		for i := range arenas {
			if arenas[i] != nil {
				putSubtreeArena(arenas[i])
			}
		}
	}

	// carried[i] is whether the batch that loaded missingSubtrees[i] held every tx of it and
	// deferred none, so the pass over the batch checked every stored tx of that subtree
	// (loadSubtreeBatch). The load and then the processing of a batch write its own range; it
	// is read once the pipeline has finished.
	carried := make([]bool, totalSubtrees)

	err = runLoadProcessPipeline(ctx, numBatches,
		func(loadCtx context.Context, batchIdx int) ([]*bt.Tx, []*bt.Arena, error) {
			batchStart := batchIdx * subtreesBatchSize
			batchEnd := batchStart + subtreesBatchSize
			if batchEnd > totalSubtrees {
				batchEnd = totalSubtrees
			}

			batchSubtrees := missingSubtrees[batchStart:batchEnd]
			u.logger.Debugf("[CheckBlockSubtrees] Loading subtree batch %d/%d with %d subtrees for block %s", batchIdx+1, numBatches, len(batchSubtrees), block.Hash().String())

			// loadCtx (the pipeline's per-load context) governs the load and is
			// cancelled on abort; ctx is the durable top-level request context
			// passed as fetchCtx so an in-flight peer subtree_data download is not
			// cancelled by a later batch's failure. See loadSubtreeBatch.
			txs, arenas, batchCarried, loadErr := u.loadSubtreeBatch(loadCtx, ctx, request, batchSubtrees, peerID, dah)
			if loadErr != nil {
				// Restore the batch context the pre-pipeline loop carried — with
				// loads running ahead, knowing which batch failed matters more.
				return nil, nil, errors.NewProcessingError("[CheckBlockSubtrees] failed to load subtree batch %d/%d", batchIdx+1, numBatches, loadErr)
			}

			copy(carried[batchStart:batchEnd], batchCarried)

			return txs, arenas, nil
		},
		func(batchIdx int, allTransactions []*bt.Tx, _ []*bt.Arena) error {
			batchTxCount := len(allTransactions)
			u.logger.Debugf("[CheckBlockSubtrees] Batch %d/%d loaded %d transactions for block %s, now processing", batchIdx+1, numBatches, batchTxCount, block.Hash().String())

			if batchTxCount > 0 {
				// the coinbase slot, the first tx of the block's first subtree, is the first tx
				// of the first batch when that subtree is missing (missingSubtrees is in block
				// order)
				coinbaseSlot := batchIdx == 0 && len(block.Subtrees) > 0 && missingSubtrees[0].Equal(*block.Subtrees[0])

				var (
					procErr  error
					deferred int
				)

				if batched {
					procErr = u.processTransactionsBatched(ctx, checker, allTransactions, *block.Hash(), block.Height, candidateBlockTime, candidateParentMedianTime, candidateFork, blockIds, coinbaseSlot, &deferred)
				} else {
					procErr = u.processTransactionsInLevels(ctx, allTransactions, *block.Hash(), chainhash.Hash{}, block.Height, candidateBlockTime, candidateParentMedianTime, candidateFork, blockIds, addTXToBlockAssembly, coinbaseSlot, &deferred)
				}

				if procErr != nil {
					return errors.NewProcessingError("[CheckBlockSubtreesRequest] Failed to process transactions in batch %d", batchIdx+1, procErr)
				}

				// a tx deferred for a missing parent was not checked; another writer may
				// store it before the pass over its subtree, which must then check it
				if deferred > 0 {
					batchStart := batchIdx * subtreesBatchSize
					clear(carried[batchStart:min(batchStart+subtreesBatchSize, totalSubtrees)])
				}

				totalProcessedTxs += batchTxCount
			}

			return nil
		},
		releaseArenas,
	)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	u.logger.Infof("[CheckBlockSubtrees] Completed processing %d transactions across %d subtree batches", totalProcessedTxs, numBatches)

	storedTxsChecked := make(map[chainhash.Hash]bool, len(missingSubtrees))
	for i, subtreeHash := range missingSubtrees {
		if carried[i] {
			storedTxsChecked[subtreeHash] = true
		}
	}

	// validateSubtree is the per-subtree action used by both the parallel and
	// sequential passes below. Extracted as a closure so the phase-2/phase-3
	// ordering logic (validateMissingSubtreesWithOrderedRetry) can be unit
	// tested against a stub validator without requiring full subtree data
	// infrastructure.
	//
	// WithUnconfirmedParentsAtCandidateHeight: a block tx spending a same-block
	// parent finds that parent in the UTXO store with empty BlockHeights
	// (SetMinedMulti only runs after block acceptance), so the validator would
	// stamp the unconfirmedParentHeight sentinel and BDK would reject a
	// legitimate block with bad-txns-unconfirmed-input-in-block. The option
	// resolves the sentinel to the candidate height — exact for in-block
	// parents, including cross-subtree and cross-batch ones (no shared state
	// needed).
	//
	// CONSENSUS SAFETY: fail-open at tx level — a parent that is unconfirmed
	// and NOT in the block (mempool floater) is no longer rejected here. The
	// three contract conditions (see Options.UnconfirmedParentsAtCandidateHeight):
	//   (a) locally-held, PoW-checked block — ValidateBlock verifies nBits and
	//       target difficulty BEFORE calling CheckBlockSubtrees (exception:
	//       blocks at or below the highest checkpoint skip the difficulty
	//       check there; block.Valid still enforces PoW before acceptance);
	//   (b) floater membership backstop — NOT a synchronous reject here. A
	//       not-in-block unconfirmed parent surfaces from block.Valid as
	//       ErrBlockIncomplete; the backstop is block-validation's FSM-gated
	//       handling of that error (BlockValidation.isCaughtUp): in a caught-up
	//       state the floater block is invalidated/rolled back (including the
	//       optimistically-added block), in CATCHINGBLOCKS it
	//       stays incomplete and is retried (preserving #1031);
	//   (c) block-assembly contamination — bulk catch-up keeps the hand-off off.
	//       A short catch-up from RUNNING may explicitly keep it on; both this
	//       closure and processTransactionsInLevels use the same
	//       addTXToBlockAssembly captured once above. Kept catch-up uses the
	//       existing RUNNING block-validation options; an unresolved mempool
	//       floater still reaches block.Valid's membership check described above.
	// Reuse the FSM state captured once at the top of CheckBlockSubtrees so this
	// closure and processTransactionsInLevels cannot diverge across a transition:
	// both build their options with blockTxValidatorOptions.
	subtreeValidatorOptions := blockTxValidatorOptions(candidateBlockTime, candidateParentMedianTime, candidateFork, addTXToBlockAssembly)

	validateSubtree := func(validateCtx context.Context, subtreeHash chainhash.Hash) (*subtreepkg.Subtree, error) {
		v := ValidateSubtree{
			SubtreeHash:   subtreeHash,
			BaseURL:       request.BaseUrl,
			AllowFailFast: false,
			PeerID:        peerID,
			FromBlock:     true,
			// the level or batched pass above checked every stored tx of a subtree its batch
			// carried in full; it never saw the rest of a subtree optimistic fetch skipped or
			// one whose kept-aside txs alone were loaded
			StoredTxsChecked: storedTxsChecked[subtreeHash],
		}

		return u.ValidateSubtreeInternal(
			validateCtx,
			v,
			block.Height,
			blockIds,
			subtreeValidatorOptions...,
		)
	}

	if err := u.validateMissingSubtreesWithOrderedRetry(ctx, missingSubtrees, validateSubtree); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &subtreevalidation_api.CheckBlockSubtreesResponse{
		Blessed: true,
	}, nil
}

// checkCachedSubtreesAgainstCandidateChain re-derives the ancestry-sensitive
// part of a cached subtree's verdict for the block now referencing it.
//
// # WHY THIS EXISTS
//
// A stored subtree is reusable evidence for everything that does not depend on
// chain context: the transactions parse, their scripts verify, their structure
// is sound. Away from an activation height none of that changes between blocks
// (inside the window of COST below, scripts can verify differently, and are
// checked again). Double-spend validity does.
//
// A transaction can be legitimately blessed as conflicting while validating a
// side-fork block, because its counter-spender is not in that fork's ancestry.
// The same subtree can then be referenced by a later block on a chain that HAS
// confirmed the counter-spender, where the same transaction is an ancestor
// double spend. Returning Blessed on file existence alone would give identical
// block bytes opposite verdicts depending only on what the node happened to
// validate earlier.
//
// # COST
//
// The store is asked once per block for the transactions it currently flags
// Conflicting, from its conflicting index, and the block's cached subtrees are
// matched against that set. Normally the set is empty and nothing else is read.
// Outside the window cachedVerdictsNeedReading describes, no transaction of a
// cached subtree is read from the UTXO store: on a big block that was a read per
// transaction, over a billion per block, for an answer that was almost always
// "none". Inside the window, around the heights where the script rules change,
// every transaction's record is read, and a stored verdict that does not hold at
// the block's height is checked again (checkStoredTxsAtHeight's rules, in
// cachedSubtreeStoredChecks), scripts included: the same bytes can verify
// differently across an activation.
//
// The stored ConflictingNodes trailer is still not used. It records what was true
// at blessing time and is never rewritten for a loser that was never mined, so it
// answers a strictly weaker question than the fresh path's and leaves identical
// block bytes to be judged by whether a node still held the blob (issue #1742).
// The conflicting index answers the same question as the per-transaction read
// did, from the store's current state.
//
// Until the store can answer from its index (the index is still building, or
// the server cannot hold one) the check falls back to reading every transaction's
// Conflicting flag, which is correct but slow.
//
// Outside the window, the ancestry fetch and the counter-spend walk happen only
// when a conflicting transaction is actually present — effectively never. Inside
// it they also happen for any record mined somewhere, to reject a transaction
// already mined on the candidate's chain.
//
// The ancestry window (retention*2) is deliberately wider than the subtree
// retention window, so a cached subtree cannot outlive the range this check can
// see.
func (u *Server) checkCachedSubtreesAgainstCandidateChain(ctx context.Context, block *model.Block, cachedSubtrees []chainhash.Hash) error {
	ctx, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "checkCachedSubtreesAgainstCandidateChain")
	defer deferFn()

	if len(cachedSubtrees) == 0 {
		return nil
	}

	conflictingTxHashes, err := u.cachedSubtreeConflictingNodes(ctx, cachedSubtrees)
	if err != nil {
		return err
	}

	// Anchored on the candidate's parent, so a side-fork candidate is measured against ITS
	// ancestry rather than the node's current best chain. Same source as the full-validation
	// path below. Fetched once, and only when a record mined somewhere or a conflicting tx
	// needs it.
	candidateChain := sync.OnceValues(func() (map[uint32]bool, error) {
		blockHeaderIDs, err := u.blockchainClient.GetBlockHeaderIDs(ctx, block.Header.HashPrevBlock, uint64(u.settings.GetUtxoStoreBlockHeightRetention()*2))
		if err != nil {
			return nil, errors.NewProcessingError("[CheckBlockSubtrees][%s] failed to get block headers for cached-subtree check", block.Hash().String(), err)
		}

		blockIds := make(map[uint32]bool, len(blockHeaderIDs))
		for _, blockID := range blockHeaderIDs {
			blockIds[blockID] = true
		}

		return blockIds, nil
	})

	var storedChecks []cachedStoredCheck

	if u.cachedVerdictsNeedReading(block.Height) {
		onChain := func(blockIDs []uint32) (bool, error) {
			if len(blockIDs) == 0 {
				return false, nil
			}

			blockIds, err := candidateChain()
			if err != nil {
				return false, err
			}

			return inBlockIds(blockIds)(blockIDs)
		}

		if storedChecks, err = u.cachedSubtreeStoredChecks(ctx, cachedSubtrees, block.Height, onChain); err != nil {
			return err
		}
	}

	if len(conflictingTxHashes) == 0 && len(storedChecks) == 0 {
		return nil
	}

	// the block's candidate times, as CheckBlockSubtrees derives them for the validator, for
	// checkStoredAtHeight below
	var candidateBlockTime, candidateParentMedianTime uint32
	if block.Height < uint32(u.settings.ChainCfgParams.CSVHeight) {
		candidateBlockTime = block.Header.Timestamp
	} else if candidateParentMedianTime, err = u.fetchCandidateParentMedianTime(ctx, block.Header.HashPrevBlock); err != nil {
		return errors.NewProcessingError("[CheckBlockSubtrees][%s] candidate-parent MTP for cached-subtree check", block.Hash().String(), err)
	}

	// the options CheckBlockSubtrees validates a tx it has not seen with, which a stored tx
	// checked again gets too
	atHeightOptions := validator.ProcessOptions(
		validator.WithSkipPolicyChecks(true),
		validator.WithCandidateBlockTime(candidateBlockTime),
		validator.WithCandidateParentMedianTime(candidateParentMedianTime),
		validator.WithUnconfirmedParentsAtCandidateHeight(true),
	)

	// A tx whose stored verdict does not hold at this block's height is checked again in full;
	// a conflicting record, which another candidate block at another height may have created,
	// and a tx locked to a time get the height checks, as on the full-validation path
	// (checkStoredTxsAtHeight). A full check whose tx or parent is no longer in the store fails
	// without a verdict: the tx is the one whose stored verdict the block cannot take, and this
	// path has no body to validate it from. A height check whose record was pruned since the
	// probe fails open, as below.
	checked := make(map[chainhash.Hash]struct{}, len(storedChecks))

	var heightChecks []heightCheck

	for _, c := range storedChecks {
		if c.check == storedMinedOnChain {
			return errMinedOnChain(c.hash)
		}
	}

	var maturity []maturityCandidate

	for _, c := range storedChecks {
		checked[c.hash] = struct{}{}

		if c.check == storedMaturity {
			maturity = append(maturity, maturityCandidate{hash: c.hash})

			continue
		}

		heightChecks = append(heightChecks, heightCheck{hash: c.hash, full: c.check == storedFull})
	}

	var maturityErr error

	g, gCtx := errgroup.WithContext(ctx)

	if len(maturity) > 0 {
		g.Go(func() error {
			maturityErr = u.checkCoinbaseMaturity(gCtx, maturity, block.Height)
			if maturityErr != nil && errors.Is(maturityErr, errors.ErrTxNotFound) && !errors.Is(maturityErr, errors.ErrTxInvalid) {
				u.logger.Warnf("[CheckBlockSubtrees][%s] cannot check the coinbase maturity of %d cached-subtree tx(s): a record is no longer in the store, skipping",
					block.Hash().String(), len(maturity))

				maturityErr = nil
			}

			return nil
		})
	}

	for _, txHash := range conflictingTxHashes {
		if _, ok := checked[txHash]; !ok {
			heightChecks = append(heightChecks, heightCheck{hash: txHash})
		}
	}

	heightErrs, err := u.checkStoredAtHeight(ctx, heightChecks, block.Height, atHeightOptions)

	_ = g.Wait()

	if err != nil {
		return err
	}

	for i, c := range heightChecks {
		if heightErrs[i] == nil || c.full || !errors.Is(heightErrs[i], errors.ErrTxNotFound) {
			continue
		}

		u.logger.Warnf("[CheckBlockSubtrees][%s][%s] cannot check cached-subtree tx at the block's height: it or a parent is no longer in the store, skipping",
			block.Hash().String(), c.hash.String())

		heightErrs[i] = nil
	}

	if err = firstVerdict(append(heightErrs, maturityErr)); err != nil {
		return err
	}

	if len(conflictingTxHashes) == 0 {
		return nil
	}

	u.logger.Infof("[CheckBlockSubtrees][%s] %d conflicting transaction(s) in cached subtrees, checking against the candidate chain",
		block.Hash().String(), len(conflictingTxHashes))

	blockIds, err := candidateChain()
	if err != nil {
		return err
	}

	// Same predicate the full-validation path applies via
	// blessMissingTransaction, and now over the same facts: both paths ask it
	// about every transaction the store currently flags Conflicting. This used
	// to be asked only of the transactions a subtree's trailer named, which
	// missed any transaction that became conflicting after its subtree was
	// blessed and whose loser was never mined — the residual tracked as issue
	// #1742, closed by sourcing the flag from the store above.
	//
	// Asked once for all of them, not once per transaction: the transactions
	// share cones, and the per-transaction loop re-walked them N^2/2 times
	// (issue 2037). Sourcing the set from the store rather than the trailer
	// raises that N, so the batch is what keeps this path affordable.
	//
	// Wrapped as a processing error
	// rather than forced to tx-invalid: the underlying call returns
	// ErrTxInvalid only for a genuine ancestry conflict, and errors.Is finds
	// it through the chain. A walk-budget or store failure stays retryable
	// instead of permanently marking the block invalid, unless another
	// member read is proven mined on the candidate chain.
	notFound, err := u.checkCounterConflictingOnCurrentChainBatch(ctx, conflictingTxHashes, blockIds, skipMissingRecords)
	if err != nil {
		return errors.NewProcessingError("[CheckBlockSubtrees][%s] cached subtree conflicts with the candidate chain", block.Hash().String(), err)
	}

	// Each of these hashes was read from the store moments ago, so a record
	// missing now means a counter-conflicting record is gone, or the
	// transaction itself was pruned between the probe and this walk. The
	// pre-existing caller of this predicate never saw either, because it had
	// just validated the transaction and so knew the record existed; probing
	// cached subtrees removes that precondition.
	//
	// A record we cannot find is not evidence of an ancestor double
	// spend. Rejecting on it would make one node refuse a block its
	// peers accept purely because it pruned earlier — a node-local
	// consensus split caused by housekeeping. Fail open, matching the
	// same decision in filterAncestryConfirmedLosers, and leave the
	// store-level guard to catch a real conflict at promotion time.
	for _, txHash := range notFound {
		u.logger.Warnf("[CheckBlockSubtrees][%s][%s] cannot check cached-subtree conflict: a counter-conflicting record is no longer in the store, skipping",
			block.Hash().String(), txHash.String())
	}

	return nil
}

// cachedStoredCheck is what a block does with the stored verdict of one transaction of a
// cached subtree (storedCheckFor), when it does not take it.
type cachedStoredCheck struct {
	hash  chainhash.Hash
	check storedCheck
}

// cachedVerdictsNeedReading reports whether a block at blockHeight may reuse, in a cached
// subtree, a tx whose stored verdict was reached under other rules, so the cached path reads
// every tx's record (cachedSubtreeStoredChecks) rather than taking the subtree's verdicts. It
// does within a UTXO retention window of the block's rules taking effect or ending, so
// verdicts reached under the rules before are likely still in the store, or ones reached
// under the next rules, on a side branch already past the activation, may be; when the rules
// change between the block and the tip's next block; and always when the store keeps every
// record (retention 0). Steady state, far from any activation height, reads nothing.
//
// This is a window, not a proof: a tx validated under the rules before and kept unmined
// beyond it, then included in a subtree a peer announced, is still taken on its stored verdict
// here. The level path, which every tx of a subtree this node has not validated goes through,
// checks every stored tx.
func (u *Server) cachedVerdictsNeedReading(blockHeight uint32) bool {
	lo, hi, ok := txrules.EraBounds(u.settings.ChainCfgParams, blockHeight)
	if !ok {
		return true
	}

	// 0 keeps every record, so verdicts under other rules never age out
	window := u.settings.GetUtxoStoreBlockHeightRetention()

	return window == 0 || blockHeight-lo < window || hi-blockHeight < window || hi <= u.utxoStore.GetBlockHeight()
}

// cachedSubtreeStoredChecks reads the record of every tx of the block's cached subtrees and
// returns the stored verdicts a block at blockHeight, on the chain onChain tells, does not take
// as they are (storedChecks). A tx absent from the store is skipped, as
// cachedSubtreeConflictingNodes skips it.
func (u *Server) cachedSubtreeStoredChecks(ctx context.Context, cachedSubtrees []chainhash.Hash, blockHeight uint32, onChain onChainFunc) ([]cachedStoredCheck, error) {
	perSubtree := make([][]cachedStoredCheck, len(cachedSubtrees))

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, g, u.settings.SubtreeValidation.CheckBlockSubtreesConcurrency)

	for idx, subtreeHash := range cachedSubtrees {
		g.Go(func() error {
			nodeBytes, err := u.readCachedSubtreeNodes(gCtx, subtreeHash)
			if err != nil {
				return err
			}

			txHashes := make([]chainhash.Hash, 0, len(nodeBytes)/chainhash.HashSize)
			for offset := 0; offset+chainhash.HashSize <= len(nodeBytes); offset += chainhash.HashSize {
				if hash := chainhash.Hash(nodeBytes[offset : offset+chainhash.HashSize]); !hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
					txHashes = append(txHashes, hash)
				}
			}

			all := make([]int, len(txHashes))
			for i := range all {
				all[i] = i
			}

			checks, gone, err := u.storedChecks(gCtx, txHashes, all, blockHeight, onChain)
			if err != nil {
				return err
			}

			for i, check := range checks {
				if !gone[i] && check != storedTake {
					perSubtree[idx] = append(perSubtree[idx], cachedStoredCheck{hash: txHashes[i], check: check})
				}
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	var checks []cachedStoredCheck
	for _, subtreeChecks := range perSubtree {
		checks = append(checks, subtreeChecks...)
	}

	return checks, nil
}

// cachedSubtreeConflictingNodes reports which transactions of the block's cached
// subtrees the UTXO store currently flags Conflicting.
//
// It deliberately does NOT read each subtree's ConflictingNodes trailer. The
// trailer records what was true when the subtree was blessed, and it is rewritten
// only by markConflictingTxsInSubtrees, which buckets losers by txMeta.BlockIDs —
// so a transaction demoted without ever being mined never gets its subtree
// rewritten and never appears there. Asking the trailer therefore answered a
// strictly weaker question than the fresh path's, which is the divergence issue
// #1742 tracks: the same block bytes could be blessed by a node holding the blob
// and rejected by one that had pruned it. The store holds the current fact, so
// this asks the store.
//
// It asks once, for the set of transactions the store flags Conflicting, which
// the store answers from its conflicting index; it never reads the transactions
// of an already-validated subtree one by one. An empty set, the normal case, ends
// the check without opening a subtree file. Otherwise each subtree's node hashes
// are matched against the set. Only a store that cannot answer from its index
// yet (index still building, server too old) sends the check down the
// per-transaction fallback, cachedSubtreeConflictingNodesFor.
//
// Fails closed on faults: a failed index read, and a subtree file that cannot be
// read or parsed (the caller has just established that each file exists), are
// faults, never evidence that a subtree has no conflicting transactions. Treating
// either as "none" would turn a storage hiccup into a bypass of the check above.
// The one exception is a transaction absent from the store. It is not in the
// index, and the fallback skips it rather than failing (both backends report it
// through item.Err) — the same fail-open the caller applies to a pruned
// counter-conflicting record. Failing would reject any block whose subtree blob
// outlived its transaction records, against peers that cannot supply a record
// missing from this node's store.
//
// The skip is NOT proof the transaction was never conflicting. A record that aged
// out may have been. It is only as safe as the retention ordering: a conflicting
// record gets DAH = demotion height + 1 + UtxoStore retention (set only if no DAH
// is set yet), a subtree blob gets DAH = blessing height + SubtreeValidation
// retention, and demotion follows blessing. That ordering flips if
// UtxoStore.BlockHeightRetentionAdjustment is set below
// SubtreeValidation.BlockHeightRetentionAdjustment, and blockpersister sets the
// subtree DAH to 0 (keep forever). In those cases this path can bless what the
// fresh path would reject.
//
// The fallback requests only fields.Conflicting: the narrowest question that
// settles the verdict.
func (u *Server) cachedSubtreeConflictingNodes(ctx context.Context, cachedSubtrees []chainhash.Hash) ([]chainhash.Hash, error) {
	store, _ := u.decorateReadPath(true)

	var (
		conflicting []chainhash.Hash
		indexed     bool
	)

	if err := u.withStoreRetry(ctx, "conflicting index read", func() error {
		var readErr error

		conflicting, indexed, readErr = store.ConflictingTxHashes(ctx)

		return readErr
	}); err != nil {
		return nil, errors.NewProcessingError("[cachedSubtreeConflictingNodes] failed to read the store's conflicting transactions", err)
	}

	if !indexed {
		u.logger.Warnf("[cachedSubtreeConflictingNodes] the UTXO store cannot answer from its conflicting index yet, reading every transaction of %d cached subtree(s)", len(cachedSubtrees))

		return u.forEachCachedSubtree(ctx, cachedSubtrees, u.cachedSubtreeConflictingNodesFor)
	}

	if len(conflicting) == 0 {
		return nil, nil
	}

	conflictingSet := make(map[chainhash.Hash]struct{}, len(conflicting))
	for _, hash := range conflicting {
		conflictingSet[hash] = struct{}{}
	}

	return u.forEachCachedSubtree(ctx, cachedSubtrees, func(ctx context.Context, subtreeHash chainhash.Hash) ([]chainhash.Hash, error) {
		nodeBytes, err := u.readCachedSubtreeNodes(ctx, subtreeHash)
		if err != nil {
			return nil, err
		}

		var inSubtree []chainhash.Hash

		for offset := 0; offset+chainhash.HashSize <= len(nodeBytes); offset += chainhash.HashSize {
			hash := chainhash.Hash(nodeBytes[offset : offset+chainhash.HashSize])
			if _, ok := conflictingSet[hash]; ok {
				inSubtree = append(inSubtree, hash)
			}
		}

		return inSubtree, nil
	})
}

// forEachCachedSubtree runs find on every cached subtree in parallel and returns
// the hashes it found, in subtree order.
func (u *Server) forEachCachedSubtree(ctx context.Context, cachedSubtrees []chainhash.Hash,
	find func(ctx context.Context, subtreeHash chainhash.Hash) ([]chainhash.Hash, error)) ([]chainhash.Hash, error) {
	perSubtree := make([][]chainhash.Hash, len(cachedSubtrees))

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, g, u.settings.SubtreeValidation.CheckBlockSubtreesConcurrency)

	for idx := range cachedSubtrees {
		idx := idx
		subtreeHash := cachedSubtrees[idx]

		g.Go(func() error {
			found, err := find(gCtx, subtreeHash)
			if err != nil {
				return err
			}

			perSubtree[idx] = found

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	var all []chainhash.Hash
	for _, found := range perSubtree {
		all = append(all, found...)
	}

	return all, nil
}

// readCachedSubtreeNodes reads a cached subtree's node hashes, 32 bytes each.
// Stopping before the trailer keeps this immune to what the trailer says (or
// whether it is there at all) and skips building Node structs for leaves that are
// only ever used as lookup keys.
func (u *Server) readCachedSubtreeNodes(ctx context.Context, subtreeHash chainhash.Hash) ([]byte, error) {
	reader, err := u.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
	if err != nil {
		return nil, errors.NewProcessingError("[cachedSubtreeConflictingNodes][%s] failed to read cached subtree", subtreeHash.String(), err)
	}

	defer func() {
		_ = reader.Close()
	}()

	nodeBytes, err := subtreepkg.DeserializeNodesFromReader(reader)
	if err != nil {
		return nil, errors.NewProcessingError("[cachedSubtreeConflictingNodes][%s] failed to read nodes from cached subtree", subtreeHash.String(), err)
	}

	return nodeBytes, nil
}

// cachedSubtreeConflictingNodesFor reads one cached subtree's transaction hashes
// and returns those the store currently flags Conflicting, reading each
// transaction's record. It is the fallback for a store that cannot answer from
// its conflicting index.
func (u *Server) cachedSubtreeConflictingNodesFor(ctx context.Context, subtreeHash chainhash.Hash) ([]chainhash.Hash, error) {
	nodeBytes, err := u.readCachedSubtreeNodes(ctx, subtreeHash)
	if err != nil {
		return nil, err
	}

	numNodes := len(nodeBytes) / chainhash.HashSize
	if numNodes == 0 {
		return nil, nil
	}

	batchSize := u.settings.BlockValidation.ProcessTxMetaUsingStoreBatchSize
	if batchSize <= 0 {
		batchSize = numNodes
	}

	numBatches := (numNodes + batchSize - 1) / batchSize
	perBatch := make([][]chainhash.Hash, numBatches)

	// Batches go to the store in parallel, as in processTxMetaUsingStore:
	// parallelism across subtrees alone leaves a block of a few large subtrees
	// doing its round trips one at a time.
	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, g, u.settings.BlockValidation.ProcessTxMetaUsingStoreConcurrency)

	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		batchIdx := batchIdx
		start := batchIdx * batchSize
		end := subtreepkg.Min(start+batchSize, numNodes)

		g.Go(func() error {
			conflicting, err := u.conflictingInBatch(gCtx, subtreeHash, nodeBytes[start*chainhash.HashSize:end*chainhash.HashSize])
			if err != nil {
				return err
			}

			perBatch[batchIdx] = conflicting

			return nil
		})
	}

	if err = g.Wait(); err != nil {
		return nil, err
	}

	var conflicting []chainhash.Hash
	for _, batch := range perBatch {
		conflicting = append(conflicting, batch...)
	}

	return conflicting, nil
}

// conflictingInBatch decorates one run of 32-byte transaction hashes with
// fields.Conflicting and returns the flagged ones.
func (u *Server) conflictingInBatch(ctx context.Context, subtreeHash chainhash.Hash, nodeBytes []byte) ([]chainhash.Hash, error) {
	numNodes := len(nodeBytes) / chainhash.HashSize

	itemsPtr := getUnresolvedMetaDataSlice(numNodes)
	items := *itemsPtr

	defer func() {
		*itemsPtr = items
		putUnresolvedMetaDataSlice(itemsPtr)
	}()

	for idx := 0; idx < numNodes; idx++ {
		var hash chainhash.Hash
		copy(hash[:], nodeBytes[idx*chainhash.HashSize:(idx+1)*chainhash.HashSize])

		if hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			// Not a transaction, and not in the store.
			continue
		}

		items = append(items, &utxostore.UnresolvedMetaData{Hash: hash, Idx: idx})
	}

	if len(items) == 0 {
		return nil, nil
	}

	// Straight to the origin store: a one-field read must not populate the txmeta
	// cache (see decorateReadPath).
	store, _ := u.decorateReadPath(true)

	// withStoreRetry reports a cancelled context as cancellation, not as a storage
	// fault blockvalidation would redeliver the block for.
	if err := u.withStoreRetry(ctx, fmt.Sprintf("conflicting probe of %d txs", len(items)), func() error {
		for _, item := range items {
			item.Data, item.Err = nil, nil
		}

		if err := store.BatchDecorate(ctx, items, fields.Conflicting); err != nil {
			return err
		}

		// Aerospike reports a per-record timeout on the item, not from the call,
		// and as the client's own error, which IsRetryableError does not know.
		// Any per-record failure other than not-found therefore fails the attempt
		// as a storage error, so the bounded retry covers it.
		for _, item := range items {
			if item.Err != nil && !errors.Is(item.Err, errors.ErrTxNotFound) {
				return errors.NewStorageError("[cachedSubtreeConflictingNodes][%s] failed to read record %s", subtreeHash.String(), item.Hash.String(), item.Err)
			}
		}

		return nil
	}); err != nil {
		return nil, errors.NewProcessingError("[cachedSubtreeConflictingNodes][%s] failed to read conflicting flags", subtreeHash.String(), err)
	}

	prometheusSubtreeValidationCachedConflictProbes.Add(float64(len(items)))

	var out []chainhash.Hash

	for _, item := range items {
		if item.Err != nil {
			// Absent from the store (the only item error the retry above lets
			// through): skipped, see cachedSubtreeConflictingNodes. Failing here
			// would reject any block whose subtree blob outlived its transaction
			// records, and block validation maps ErrTxNotFound to a
			// transient-incomplete retry against peers that cannot supply a record
			// missing from OUR store.
			continue
		}

		if item.Data != nil && item.Data.Conflicting {
			out = append(out, item.Hash)
		}
	}

	return out, nil
}

// findLocalSubtreeFile reports whether this node already has a copy of the given
// subtree in its subtree store, and which file type holds it. It checks
// FileTypeSubtreeToCheck first (the "downloaded from peer, pending validation"
// marker used on the normal p2p path) and then falls back to FileTypeSubtree
// (the "already validated" marker used by legacy catch-up's quickValidationMode
// and by block assembly / block persister). Either file carries the same
// tx-hash list, so CheckBlockSubtrees can proceed either way.
//
// This avoids a pathological fallback to HTTP when the subtree is in fact
// present locally — particularly important for baseURL="legacy", where the
// synthetic URL "legacy/subtree/<hash>" has no scheme and cannot be fetched.
func (u *Server) findLocalSubtreeFile(ctx context.Context, subtreeHash chainhash.Hash) (fileformat.FileType, bool, error) {
	exists, err := u.subtreeStore.Exists(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
	if err != nil {
		return fileformat.FileTypeUnknown, false, err
	}
	if exists {
		return fileformat.FileTypeSubtreeToCheck, true, nil
	}
	exists, err = u.subtreeStore.Exists(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
	if err != nil {
		return fileformat.FileTypeUnknown, false, err
	}
	if exists {
		return fileformat.FileTypeSubtree, true, nil
	}
	return fileformat.FileTypeUnknown, false, nil
}

// validateMissingSubtreesWithOrderedRetry runs phase-2 parallel validation and
// phase-3 ordered sequential revalidation.
//
// Phase 2 — parallel: every subtree in missingSubtrees is validated concurrently
// (bounded by CheckBlockSubtreesConcurrency). Failures are recorded positionally
// in a []bool indexed by the subtree's position in missingSubtrees (block order)
// so the retry pass sees them in block order rather than in goroutine-completion
// order.
//
// Phase 3 — sequential: the failed subtrees are revalidated one at a time in
// missingSubtrees order. Because transactions within a block can depend on
// transactions in earlier subtrees of the same block (cross-subtree parents),
// walking the failures in block order guarantees that by the time subtree N is
// retried, every earlier subtree has already been validated successfully — so
// the cache contains every parent subtree N could depend on. One ordered pass
// is therefore sufficient; any remaining failure is a real validation error,
// not an ordering artefact, and is returned to the caller.
//
// The validateFn parameter is the per-subtree action. Injecting it keeps this
// function small enough to unit-test the phase-2/phase-3 interaction against a
// stub validator without needing real subtree data, peer HTTP, or a full store.
func (u *Server) validateMissingSubtreesWithOrderedRetry(
	ctx context.Context,
	missingSubtrees []chainhash.Hash,
	validateFn func(ctx context.Context, subtreeHash chainhash.Hash) (*subtreepkg.Subtree, error),
) error {
	// Phase 2: Parallel validation. Failures are collected positionally so the
	// sequential revalidation pass below walks them in block-subtree order.
	// Cross-subtree parent dependencies within a block only resolve
	// left-to-right; arbitrary goroutine-completion order would leave children
	// ahead of their parents.
	failedParallel := make([]bool, len(missingSubtrees))

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, g, u.settings.SubtreeValidation.CheckBlockSubtreesConcurrency)

	for i, subtreeHash := range missingSubtrees {
		i, subtreeHash := i, subtreeHash

		g.Go(func() error {
			if _, err := validateFn(gCtx, subtreeHash); err != nil {
				u.logger.Debugf("[CheckBlockSubtreesRequest] Failed to validate subtree %s: %v", subtreeHash.String(), err)
				failedParallel[i] = true

				return nil
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return errors.NewProcessingError("[CheckBlockSubtreesRequest] Failed during parallel subtree validation", err)
	}

	// Phase 3: Sequential revalidation in block-subtree order.
	//
	// Transactions within a block can depend on transactions in earlier
	// subtrees of the same block (cross-subtree parents). The parallel pass
	// above races on these dependencies and fails children whose parents
	// haven't populated the cache yet. Walking the failures in block order
	// resolves them in a single pass: subtree N's validation populates the
	// cache for subtrees > N.
	//
	// If a subtree still fails here it is a real error (not an ordering
	// artefact), because all earlier subtrees in the block have already been
	// validated successfully — either in the parallel pass, or in this loop.
	for i, subtreeHash := range missingSubtrees {
		if !failedParallel[i] {
			continue
		}

		if _, err := validateFn(ctx, subtreeHash); err != nil {
			return errors.NewProcessingError("[CheckBlockSubtreesRequest] Failed to validate subtree %s", subtreeHash.String(), err)
		}
	}

	return nil
}

// extractAndCollectTransactions extracts all transactions from a subtree's data file
// and adds them to the shared collection for block-wide processing.
// When arena is non-nil, script bytes are arena-allocated (caller owns arena lifetime).
func (u *Server) extractAndCollectTransactions(ctx context.Context, subtree *subtreepkg.Subtree, subtreeTransactions *[]*bt.Tx, arena *bt.Arena) error {
	ctx, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "extractAndCollectTransactions",
		tracing.WithParentStat(u.stats),
		tracing.WithDebugLogMessage(u.logger, "[extractAndCollectTransactions] called for subtree %s", subtree.RootHash().String()),
	)
	defer deferFn()

	// Get subtreeData reader
	subtreeDataReader, err := u.subtreeStore.GetIoReader(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeData)
	if err != nil {
		return errors.NewStorageError("[extractAndCollectTransactions] failed to get subtreeData from store", err)
	}
	defer subtreeDataReader.Close()

	// Use pooled bufio.Reader to accelerate reading and reduce allocations
	bufferedReader := bufioReaderPool.Get().(*bufio.Reader)
	bufferedReader.Reset(subtreeDataReader)
	defer func() {
		bufferedReader.Reset(nil)
		bufioReaderPool.Put(bufferedReader)
	}()

	// Read transactions directly into the shared collection
	txCount, err := u.readTransactionsFromSubtreeDataStream(subtree, bufferedReader, subtreeTransactions, arena)
	if err != nil {
		return errors.NewProcessingError("[extractAndCollectTransactions] failed to read transactions from subtreeData", err)
	}

	if txCount != subtree.Length() {
		return errors.NewProcessingError("[extractAndCollectTransactions] transaction count mismatch: expected %d, got %d", subtree.Length(), txCount)
	}

	u.logger.Debugf("[extractAndCollectTransactions] Extracted %d transactions from subtree %s", txCount, subtree.RootHash().String())

	return nil
}

// processSubtreeDataStream downloads subtreeData and simultaneously stores to disk while parsing transactions.
// PHASE 1: Concurrent streaming - eliminates storage read-back by writing to disk while parsing.
// When arena is non-nil, script bytes are arena-allocated (caller owns arena lifetime).
func (u *Server) processSubtreeDataStream(ctx context.Context, subtree *subtreepkg.Subtree,
	body io.ReadCloser, allTransactions *[]*bt.Tx, dah uint32, arena *bt.Arena) error {
	ctx, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "processSubtreeDataStream",
		tracing.WithParentStat(u.stats),
		tracing.WithDebugLogMessage(u.logger, "[processSubtreeDataStream] called for subtree %s", subtree.RootHash().String()),
	)
	defer deferFn()

	// Create a pipe for concurrent storage write
	pr, pw := io.Pipe()

	// Channel to capture storage errors
	storeDone := make(chan error, 1)

	// Goroutine to write to storage concurrently
	go func() {
		err := u.subtreeStore.SetFromReader(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeData, pr, options.WithDeleteAt(dah))
		storeDone <- err
		// If storage failed, close pipe writer to unblock any pending writes
		// This prevents deadlock when SetFromReader returns an error without fully draining the pipe reader
		if err != nil {
			pw.CloseWithError(err)
		}
	}()

	// Use TeeReader to split network stream to storage and parser simultaneously.
	// storeSide records whether a write into the store failed, which tells a parse
	// error caused by the store from one caused by the peer's bytes.
	storeSide := &pipeWriteRecorder{w: pw}
	teeReader := io.TeeReader(body, storeSide)

	// Use pooled bufio.Reader for parsing
	bufferedReader := bufioReaderPool.Get().(*bufio.Reader)
	bufferedReader.Reset(teeReader)
	defer func() {
		bufferedReader.Reset(nil)
		bufioReaderPool.Put(bufferedReader)
	}()

	// Parse transactions while writing to storage
	txCount, parseErr := u.readTransactionsFromSubtreeDataStream(subtree, bufferedReader, allTransactions, arena)

	// Close the pipe writer to signal completion to storage goroutine
	// Use CloseWithError if parsing failed to properly signal the storage goroutine
	if parseErr != nil {
		pw.CloseWithError(parseErr)
	} else {
		pw.Close()
	}

	// Wait for storage operation to complete
	storeErr := <-storeDone

	// The parser failed on the peer's bytes while every write into the store had
	// succeeded, so the store's error, if any, is only the abort above echoed
	// back. Reporting it would make the peer's fault look like a local storage
	// fault, which catch-up neither charges to the peer nor retries elsewhere, so
	// it carries a peer code: a bare ProcessingError is a local fault. A cancelled
	// context also fails the read with no store-side failure, and that is ours.
	// If the store failed on its own in the same instant, before any write saw
	// it, that failure is not reported here; nothing was stored, and the next
	// attempt meets it again.
	if parseErr != nil && !storeSide.failed {
		if ctx.Err() != nil {
			return errors.NewProcessingError("[processSubtreeDataStream] failed to parse transactions", parseErr)
		}

		return errors.NewNetworkInvalidResponseError("[processSubtreeDataStream] failed to parse transactions", parseErr)
	}

	// Check for errors from both operations
	if storeErr != nil {
		// ErrBlobAlreadyExists is benign HERE, as it is for the subtreeToCheck write above,
		// when the store refused at the end of the body: a store with an exclusive publish
		// (options.WithExclusivePublish on the file store, which this writer does not pass)
		// refuses only a complete body there, so this writer's whole body has streamed through
		// the tee and every transaction is parsed, which is what this call is for, and the
		// file on disk is another writer's complete subtreeData for the same root hash. Only
		// the count check below still decides the call. When the key was taken before this
		// write began, the store refuses before reading, the tee fails, and the parse check
		// below fails the call as a local fault. On the file store without that option a
		// writer that races past the pre-write check publishes by rename and replaces the file.
		if errors.Is(storeErr, errors.ErrBlobAlreadyExists) {
			u.logger.Warnf("[processSubtreeDataStream][%s] subtreeData was published by another writer while this one streamed; keeping theirs", subtree.RootHash().String())
		} else {
			return errors.NewProcessingError("[processSubtreeDataStream] failed to store subtree data", storeErr)
		}
	}

	// Only a store-side failure reaches here with a parse error: a write into the store
	// failed, so the parse failed with it. That is ours.
	if parseErr != nil {
		return errors.NewProcessingError("[processSubtreeDataStream] failed to parse transactions", parseErr)
	}

	// Verify transaction count
	if txCount != subtree.Length() {
		return errors.NewNetworkInvalidResponseError("[processSubtreeDataStream] transaction count mismatch: expected %d, got %d", subtree.Length(), txCount)
	}

	u.logger.Debugf("[processSubtreeDataStream] Processed %d transactions from subtree %s (single-pass streaming)",
		txCount, subtree.RootHash().String())

	return nil
}

// pipeWriteRecorder forwards writes and records whether any failed. It is written
// only from the parsing goroutine, through the TeeReader.
type pipeWriteRecorder struct {
	w      io.Writer
	failed bool
}

func (p *pipeWriteRecorder) Write(b []byte) (int, error) {
	n, err := p.w.Write(b)
	if err != nil {
		p.failed = true
	}

	return n, err
}

// readTransactionsFromSubtreeDataStream reads transactions directly from subtreeData stream.
// When arena is non-nil, per-script byte slices are drawn from the arena (caller must keep
// the arena alive for as long as the returned *bt.Tx values are in use, and call
// putSubtreeArena only after the txs are fully consumed). When arena is nil, scripts are
// heap-allocated via the standard tx.ReadFrom path.
func (u *Server) readTransactionsFromSubtreeDataStream(subtree *subtreepkg.Subtree, reader io.Reader, subtreeTransactions *[]*bt.Tx, arena *bt.Arena) (int, error) {
	txIndex := 0

	if len(subtree.Nodes) > 0 && subtree.Nodes[0].Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
		txIndex = 1
	}

	var hashScratch []byte

	for {
		tx := &bt.Tx{}

		_, err := tx.ReadFromWithArena(reader, arena)
		if err != nil {
			if errors.Is(err, io.EOF) {
				// End of stream reached
				break
			}
			return txIndex, errors.NewProcessingError("[readTransactionsFromSubtreeDataStream] error reading transaction", err)
		}

		if tx.IsCoinbase() && txIndex == 1 {
			// we did get an unexpected coinbase transaction
			// reset the index to 0 to check the coinbase
			txIndex = 0
		}

		var h chainhash.Hash
		h, hashScratch = tx.HashTxIDInto(hashScratch)
		tx.SetTxHash(&h)

		// Basic sanity check: ensure the transaction hash matches the expected hash from the subtree
		if txIndex < subtree.Length() {
			expectedHash := subtree.Nodes[txIndex].Hash
			// The coinbase placeholder (all-F's) is only treated as valid at index 0 of this subtree when the
			// corresponding transaction is coinbase. The actual coinbase tx hash may be unavailable when the
			// subtree structure is built, so this special case is allowed only for that local position.
			isCoinbasePlaceholder := txIndex == 0 && tx.IsCoinbase() && expectedHash.Equal(subtreepkg.CoinbasePlaceholderHashValue)
			if !isCoinbasePlaceholder && !expectedHash.Equal(*tx.TxIDChainHash()) {
				return txIndex, errors.NewProcessingError("[readTransactionsFromSubtreeDataStream] transaction hash mismatch at index %d: expected %s, got %s", txIndex, expectedHash.String(), tx.TxIDChainHash().String())
			}
		} else {
			return txIndex, errors.NewProcessingError("[readTransactionsFromSubtreeDataStream] more transactions than expected in subtreeData")
		}

		*subtreeTransactions = append(*subtreeTransactions, tx)
		txIndex++
	}

	return txIndex, nil
}

// processTransactionsInLevels processes all transactions from all subtrees using level-based validation.
//
// candidateBlockTime and candidateParentMedianTime are paired finality-time
// sources for the validator's consensus path. Pre-CSV consumes
// candidateBlockTime; post-CSV consumes candidateParentMedianTime. Each is
// expected to be zero in the era it is not consumed; see Options.CandidateBlockTime
// and Options.CandidateParentMedianTime in services/validator/options.go.
// This ensures transactions are processed in dependency order while maximizing parallelism.
//
// In-block parents (parents in the same candidate block, whose BlockHeights
// are still empty because SetMinedMulti only runs after block acceptance)
// resolve through the WithUnconfirmedParentsAtCandidateHeight option set
// below: the validator substitutes the unconfirmedParentHeight sentinel with
// the candidate block height before BDK/BIP68 consume the heights. See the
// consensus-safety discussion on the validateSubtree closure in
// CheckBlockSubtrees — the same three contract conditions apply here.
//
// coinbaseSlot says allTransactions starts with the block's coinbase slot; see
// checkStoredTxsAtHeight. deferred, when not nil, is set to the number of txs
// deferred for a missing parent: they return no error here, and nothing checked them.
func (u *Server) processTransactionsInLevels(ctx context.Context, allTransactions []*bt.Tx, blockHash chainhash.Hash, subtreeHash chainhash.Hash, blockHeight uint32, candidateBlockTime uint32, candidateParentMedianTime uint32, candidateFork candidateForkMTPs, blockIds map[uint32]bool, addTXToBlockAssembly bool, coinbaseSlot bool, deferred *int) error {
	ctx, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "processTransactionsInLevels",
		tracing.WithParentStat(u.stats),
		tracing.WithLogMessage(u.logger, "[processTransactionsInLevels] Processing %d transactions at block height %d", len(allTransactions), blockHeight),
	)
	defer deferFn()

	if len(allTransactions) == 0 {
		return nil
	}

	txHashes := make([]chainhash.Hash, len(allTransactions))

	for i, tx := range allTransactions {
		if tx == nil {
			return errors.NewProcessingError("[processTransactionsInLevels] transaction is nil at index %d", i)
		}

		txHashes[i] = *tx.TxIDChainHash()
	}

	// Pre-check: identify transactions that are already validated in cache or UTXO store
	txMetaSlice := make([]metaSliceItem, len(txHashes))

	missed, err := u.processBlockTxMetaUsingCache(ctx, txHashes, txMetaSlice)
	if err != nil {
		return errors.NewProcessingError("[processTransactionsInLevels] Failed to check txMeta cache", err)
	}

	if missed > 0 {
		u.logger.Debugf("[processTransactionsInLevels] Pre-check: %d/%d transactions missed in cache, checking UTXO store", missed, len(txHashes))

		batched := u.settings.SubtreeValidation.BatchMissingTransactions
		missed, err = u.processTxMetaUsingStore(ctx, txHashes, txMetaSlice, blockIds, batched, false, true)
		if err != nil {
			return errors.NewProcessingError("[processTransactionsInLevels] Failed to check txMeta store", err)
		}
	}

	// the options this path validates a tx it has not seen with, which a stored tx checked
	// again gets too (checkStoredTxsAtHeight)
	storedTxOptions := validator.ProcessOptions(
		validator.WithSkipPolicyChecks(true),
		validator.WithCandidateBlockTime(candidateBlockTime),
		validator.WithCandidateParentMedianTime(candidateParentMedianTime),
		validator.WithUnconfirmedParentsAtCandidateHeight(true),
	)

	cleared, err := u.checkStoredTxsAtHeight(ctx, txHashes, txMetaSlice, allTransactions, blockHeight, blockIds, coinbaseSlot, storedTxOptions)
	if err != nil {
		return err
	}

	missed += cleared

	alreadyValidated := len(txHashes) - missed

	if missed == 0 {
		u.logger.Debugf("[processTransactionsInLevels] All transactions already validated, skipping processing")
		return nil
	} else if alreadyValidated > 0 {
		u.logger.Debugf("[processTransactionsInLevels] Pre-check: %d/%d transactions already validated, %d need validation", alreadyValidated, len(txHashes), missed)
	}

	// Convert transactions to missingTx format for prepareTxsPerLevel
	missingTxs := make([]missingTx, len(allTransactions))

	for i, tx := range allTransactions {
		if txMetaSlice[i].isSet {
			// Transaction already validated, skip
			continue
		}

		missingTxs[i] = missingTx{
			tx:  tx,
			idx: i,
		}
	}

	u.logger.Debugf("[processTransactionsInLevels] Organizing %d transactions into dependency levels", len(allTransactions))

	// Use the existing prepareTxsPerLevel logic to organize transactions by dependency levels
	maxLevel, txsPerLevel, err := u.selectPrepareTxsPerLevel(ctx, missingTxs)
	if err != nil {
		return errors.NewProcessingError("[processTransactionsInLevels] Failed to prepare transactions per level", err)
	}

	// PHASE 2 OPTIMIZATION: Track total count before clearing slices
	totalTxCount := len(allTransactions)

	// PHASE 2 OPTIMIZATION: Clear original slices to allow GC
	// Transactions are now organized in txsPerLevel, original slices no longer needed
	// These explicit nils help GC reclaim memory earlier rather than waiting for function scope end
	allTransactions = nil //nolint:ineffassign // Intentional early GC hint
	missingTxs = nil      //nolint:ineffassign // Intentional early GC hint

	u.logger.Debugf("[processTransactionsInLevels] Processing transactions across %d levels", maxLevel+1)

	// WithUnconfirmedParentsAtCandidateHeight must agree with the
	// validateSubtree closure in CheckBlockSubtrees (which carries the full
	// consensus-safety rationale) — both routes validate txs of the same
	// PoW-checked candidate block, and divergence would make accept/reject
	// branch-dependent.
	// addTXToBlockAssembly is captured once by the caller (CheckBlockSubtrees)
	// from a single FSM read, so this pass and the validateSubtree closure cannot
	// diverge across an FSM transition. Bulk catch-up disables the hand-off; a
	// short catch-up from RUNNING can explicitly keep it on.
	validatorOptions := blockTxValidatorOptions(candidateBlockTime, candidateParentMedianTime, candidateFork, addTXToBlockAssembly)

	// Pre-process validation options
	processedValidatorOptions := validator.ProcessOptions(validatorOptions...)

	// Pre-warm the MTP store once before spawning per-transaction goroutines, so each goroutine
	// reads mtpStore[h] under a read lock without gRPC calls, unless the store does not hold
	// the candidate's base, when the first to see it reloads the store.
	if err = u.validatorClient.EnsureMTPLoaded(ctx, blockHeight); err != nil {
		return errors.NewProcessingError("[processTransactionsInLevels] failed to pre-load MTP store: %v", err)
	}

	// Track validation results. firstErr keeps the first swallowed per-tx error so
	// the summary error below can chain a cause instead of only reporting counts.
	// failures tallies every swallowed error by cause, so the summary names each
	// cause with a count and an example txid instead of one ERROR line per tx.
	var (
		errorsFound         atomic.Uint64
		missingParentErrors atomic.Uint64
		failures            txFailureTally
		firstErrMu          sync.Mutex
		firstErr            error
	)

	// One summary line per call, however the call ends. This function runs once per
	// load batch of the block, or on the batch path's fallback transactions, so the
	// denominator is this call's input, not the block. A store-side cause (circuit
	// breaker open, context canceled) is this node's problem and still needs to be
	// seen, so it stays at ERROR, once, with the counts per cause and an example
	// txid each. The caller's all-missing-parent deferral logs at Info and does not
	// use this.
	logFailureSummary := func() {
		if failures.count() == 0 {
			return
		}

		u.logger.Errorf("[processTransactionsInLevels][%s] %d of %d txs in this batch failed (%d missing-parent): %s", blockHash.String(), errorsFound.Load(), totalTxCount, missingParentErrors.Load(), failures.String())
	}

	// Transactions accepted whose two-phase-commit unlock failed. This path validates with
	// WithIgnoreLocked(true), so a locked parent never answers a child in the next level
	// TX_LOCKED and the unlock need not happen between levels. It runs once on return, covering
	// the error returns too, so a level wait does not carry up to the unlock timeout per level.
	var (
		lockedHashes []chainhash.Hash
		lockedMu     sync.Mutex
	)

	defer func() {
		lockedMu.Lock()
		defer lockedMu.Unlock()

		u.unlockAcceptedTransactions(ctx, subtreeHash, lockedHashes)
	}()

	// Process each level in series, but all transactions within a level in parallel
	for level := uint32(0); level <= maxLevel; level++ {
		levelTxs := txsPerLevel[level]
		if len(levelTxs) == 0 {
			continue
		}

		u.logger.Debugf("[processTransactionsInLevels] Processing level %d/%d with %d transactions", level+1, maxLevel+1, len(levelTxs))

		// PHASE 2 OPTIMIZATION: Extend transactions with in-block parent outputs
		// This avoids Aerospike fetches for intra-block dependencies (~500MB+ savings)
		// Build parent map ONCE per level and reuse for all children (O(n) instead of O(n²))
		if level > 0 {
			// Build parent map once for the entire level
			parentMap := buildParentMapFromLevel(txsPerLevel[level-1])

			if len(parentMap) > 0 {
				u.logger.Debugf("[processTransactionsInLevels] Built parent map with %d transactions for level %d extension", len(parentMap), level)

				totalExtended := 0
				for _, mTx := range levelTxs {
					if mTx.tx != nil {
						extendedCount := extendTxWithInBlockParents(mTx.tx, parentMap)
						totalExtended += extendedCount
					}
				}

				if totalExtended > 0 {
					u.logger.Debugf("[processTransactionsInLevels] Extended %d inputs from previous level for level %d", totalExtended, level)
				}
			}
		}

		// Bulk-read the outputs this level's transactions spend once, so the
		// validator resolves each input from the prefetch instead of reading the
		// parent again for every child (the fan-out dedup win). Built per level
		// AFTER the previous level's transactions were created, so an in-block
		// parent from an earlier level is answered exactly as the validator's own
		// read would answer it (not mined: the unconfirmed sentinel). Outpoints whose
		// parent the store does not hold are omitted, so the validator reads them
		// itself and the existing missing-parent handling is preserved.
		prefetchedOutputs, prefetchErr := u.prefetchLevelParents(ctx, levelTxs)
		if prefetchErr != nil {
			logFailureSummary()

			return prefetchErr
		}

		levelValidatorOptions := *processedValidatorOptions
		levelValidatorOptions.PrefetchedOutputs = prefetchedOutputs

		// Process all transactions at this level in parallel
		g, gCtx := errgroup.WithContext(ctx)
		util.SafeSetLimit(u.logger, g, u.settings.SubtreeValidation.SpendBatcherSize*2)

		for _, mTx := range levelTxs {
			tx := mTx.tx
			if tx == nil {
				logFailureSummary()

				return errors.NewProcessingError("[processTransactionsInLevels] transaction is nil at level %d", level)
			}

			// Skip transactions that were already validated (found in cache or UTXO store).
			// Today both prepareTxsPerLevel variants filter out cached txs (mTx.tx == nil)
			// before returning, so this branch is defensive and never fires under the
			// current contract. If the filter ever passes cached entries through, this
			// must continue to the next tx in the level rather than abort the entire
			// level (the previous `return nil` would silently leave the rest of
			// levelTxs un-validated and report success).
			if txMetaSlice[mTx.idx].isSet {
				u.logger.Debugf("[processTransactionsInLevels] Transaction %s already validated (pre-check), skipping", tx.TxIDChainHash().String())
				continue
			}

			g.Go(func() error {
				// Use existing blessMissing logic for validation. The wrapper drops the
				// accepted-but-unlock-failed signal this path needs, so call blessMissing direct.
				txMeta, unlockFailed, err := u.blessMissing(gCtx, blockHash, subtreeHash, tx, blockHeight, blockIds, &levelValidatorOptions)

				// Queue an accepted-but-locked parent for this level's unlock retry before handling
				// err: the record is spent, created and delivered either way, and children in the next
				// level spend its outputs. This path counted these transactions in bless_unlock_failed
				// and, calling the blessMissingTransaction wrapper, had no unlockFailed to act on, so
				// they stayed locked until mined.
				if unlockFailed {
					lockedMu.Lock()
					lockedHashes = append(lockedHashes, *tx.TxIDChainHash())
					lockedMu.Unlock()
				}

				if err != nil {
					u.logger.Debugf("[processTransactionsInLevels] Failed to validate transaction %s: %v", tx.TxIDChainHash().String(), err)

					// TX_EXISTS is not an error - transaction was already validated
					if errors.Is(err, errors.ErrTxExists) {
						u.logger.Debugf("[processTransactionsInLevels] Transaction %s already exists, skipping", tx.TxIDChainHash().String())
						return nil
					}

					// Count all other errors
					errorsFound.Add(1)
					failures.add(*tx.TxIDChainHash(), err)

					if errors.Is(err, errors.ErrTxMissingParent) {
						// missingParentErrors drives the all-missing-parent deferral below;
						// resolution happens in Phase-3 ordered sequential revalidation.
						missingParentErrors.Add(1)
						u.logger.Debugf("[processTransactionsInLevels] Transaction %s missing parent (deferred to sequential revalidation)", tx.TxIDChainHash().String())
					} else if errors.Is(err, errors.ErrTxInvalid) && !errors.Is(err, errors.ErrTxPolicy) {
						// Truly invalid (non-policy) transactions fail the level — no deferral
						// possible because phase 3 revalidation can't resolve these.
						u.logger.Warnf("[processTransactionsInLevels] Invalid transaction detected: %s: %v", tx.TxIDChainHash().String(), err)
						return err
					} else if errors.Is(err, errors.ErrUtxoWalkLimitExceeded) {
						// The conflicting-walk budget is deterministic for this block: every
						// remaining conflicting tx would re-derive the same failure, so fail
						// the level immediately (issue 1391).
						u.logger.Errorf("[processTransactionsInLevels] Conflicting-walk limit exceeded for transaction %s: %v", tx.TxIDChainHash().String(), err)
						return err
					} else {
						// Already logged at Debug above; the cause is tallied and reported once
						// per call below, with counts and an example per cause (issue 2108).
						firstErrMu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						firstErrMu.Unlock()
					}

					return nil // Don't fail the entire level
				}

				if txMeta == nil {
					u.logger.Debugf("[processTransactionsInLevels] Transaction metadata is nil for %s", tx.TxIDChainHash().String())
				} else {
					u.logger.Debugf("[processTransactionsInLevels] Successfully validated transaction %s", tx.TxIDChainHash().String())
				}

				return nil
			})
		}

		// Fail early if we get an actual tx error thrown. The failures tallied before
		// it (a store fault on a sibling, say) had their own ERROR lines before the
		// tally and still need to be seen.
		if err = g.Wait(); err != nil {
			logFailureSummary()

			return errors.NewProcessingError("[processTransactionsInLevels] Failed to process level %d", level+1, err)
		}

		u.logger.Debugf("[processTransactionsInLevels] Processing level %d/%d with %d transactions DONE", level+1, maxLevel+1, len(levelTxs))

		// PHASE 2 OPTIMIZATION: Release grandparent level (level-2) after current level succeeds
		// Keep current level (being processed) and parent level (level-1) for safety
		// This ensures we always hold at most 2 levels: current + parents
		// Level-2 (grandparents) is safe to release because their outputs are in UTXO store
		if level > 1 {
			txsPerLevel[level-2] = nil
			u.logger.Debugf("[processTransactionsInLevels] Released memory for level %d (grandparent level)", level-2)
		}
	}

	if errorsFound.Load() > 0 {
		// When every error is a missing-parent error, defer the failure to the
		// caller's sequential revalidation pass instead of aborting this batch.
		// A tx's parent can live in a later batch (not yet processed); once all
		// batches are complete and the sequential pass re-validates the failed
		// subtrees in block order, the parent is in the UTXO store and the
		// child resolves. Failing fatally here would skip that recovery and
		// stall the block (observed on teratestnet at block 15,631 where
		// 1,305 of 9,216 txs had cross-subtree parents).
		if errorsFound.Load() == missingParentErrors.Load() {
			u.logger.Infof("[processTransactionsInLevels] %d missing-parent errors (deferred to sequential revalidation)", errorsFound.Load())

			if deferred != nil {
				*deferred = int(missingParentErrors.Load())
			}

			return nil
		}

		logFailureSummary()

		if firstErr != nil {
			return errors.NewProcessingError("[processTransactionsInLevels] Completed processing with %d errors (%d missing-parent): %s", errorsFound.Load(), missingParentErrors.Load(), failures.String(), firstErr)
		}

		return errors.NewProcessingError("[processTransactionsInLevels] Completed processing with %d errors (%d missing-parent): %s", errorsFound.Load(), missingParentErrors.Load(), failures.String())
	}

	u.logger.Debugf("[processTransactionsInLevels] Successfully processed all %d transactions", totalTxCount)

	txMetaSlice = nil //nolint:ineffassign // Intentional early GC hint

	return nil
}

// prefetchLevelParents reads, through ParentOutputsForValidation, every distinct
// outpoint a level's transactions spend, and returns the answers keyed by outpoint
// for validator.Options.PrefetchedOutputs.
//
// It deduplicates shared parents: a fan-out level (one funding tx, many children) asks
// for each outpoint once, not the parent once per child. The outpoints are sorted, so
// each parent's outpoints are grouped, and a call holds at most parentOutputsChunkSize
// outpoints, fewer when blockvalidation_processTxMetaUsingStore_BatchSize is positive and
// lower (zero or less uses the cap); a call boundary can still split a parent. Like the validator's own
// read, the level keeps only the answers for the outputs it spends, never a whole parent.
//
// An outpoint whose parent the store does not hold (ParentOutputTxNotFound) is
// omitted: the parent may live in a later batch (cross-subtree), and the validator
// reads it itself, which preserves the missing-parent and deferred-revalidation
// handling. Any other per-outpoint fault, or a failed call, aborts the level: the
// prefetch is an optimisation, never an authority, but a store failure must halt,
// not be downgraded to a fallback read that masks it.
func (u *Server) prefetchLevelParents(ctx context.Context, levelTxs []missingTx) (map[utxostore.Outpoint]utxostore.ParentOutput, error) {
	distinct := make(map[utxostore.Outpoint]struct{})

	for _, mTx := range levelTxs {
		if mTx.tx == nil {
			continue
		}

		for _, in := range mTx.tx.Inputs {
			parentHash := *in.PreviousTxIDChainHash()
			if parentHash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
				continue
			}

			distinct[utxostore.Outpoint{TxID: parentHash, Vout: in.PreviousTxOutIndex}] = struct{}{}
		}
	}

	if len(distinct) == 0 {
		return nil, nil
	}

	outpoints := make([]utxostore.Outpoint, 0, len(distinct))
	for outpoint := range distinct {
		outpoints = append(outpoints, outpoint)
	}

	slices.SortFunc(outpoints, func(a, b utxostore.Outpoint) int {
		if c := bytes.Compare(a.TxID[:], b.TxID[:]); c != 0 {
			return c
		}

		return cmp.Compare(a.Vout, b.Vout)
	})

	answers := make([]utxostore.ParentOutput, len(outpoints))

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, g, u.settings.BlockValidation.ProcessTxMetaUsingStoreConcurrency)

	chunkSize := parentOutputsChunkSize
	if configured := u.settings.BlockValidation.ProcessTxMetaUsingStoreBatchSize; configured > 0 && configured < chunkSize {
		chunkSize = configured
	}

	for chunkStart := 0; chunkStart < len(outpoints); chunkStart += chunkSize {
		chunkEnd := min(chunkStart+chunkSize, len(outpoints))

		g.Go(func() error {
			chunk, err := u.utxoStore.ParentOutputsForValidation(gCtx, outpoints[chunkStart:chunkEnd])
			if err != nil {
				return err
			}

			if len(chunk) != chunkEnd-chunkStart {
				return errors.NewProcessingError("store returned %d parent outputs for %d outpoints", len(chunk), chunkEnd-chunkStart)
			}

			copy(answers[chunkStart:chunkEnd], chunk)

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, errors.NewStorageError("[prefetchLevelParents] failed to bulk-read level parent outputs", err)
	}

	result := make(map[utxostore.Outpoint]utxostore.ParentOutput, len(outpoints))

	for i, answer := range answers {
		if answer.Err != nil {
			return nil, errors.NewStorageError("[prefetchLevelParents] failed to read parent %s output %d", outpoints[i].TxID, outpoints[i].Vout, answer.Err)
		}

		if answer.Status == utxostore.ParentOutputTxNotFound {
			continue
		}

		result[outpoints[i]] = answer
	}

	return result, nil
}

// buildParentMapFromLevel builds a hash map of all transactions in a level for quick parent lookups.
// This map is built ONCE per level and reused for all child transactions in the next level,
// avoiding O(n²) complexity from rebuilding the map for every child transaction.
func buildParentMapFromLevel(parentLevelTxs []missingTx) map[chainhash.Hash]*bt.Tx {
	if len(parentLevelTxs) == 0 {
		return nil
	}

	parentMap := make(map[chainhash.Hash]*bt.Tx, len(parentLevelTxs))
	for _, mTx := range parentLevelTxs {
		if mTx.tx != nil {
			parentMap[*mTx.tx.TxIDChainHash()] = mTx.tx
		}
	}
	return parentMap
}

// extendTxWithInBlockParents extends a transaction's inputs with parent output data
// from a pre-built parent map, avoiding Aerospike fetches for intra-block dependencies.
// This is a critical optimization that eliminates ~500MB+ of UTXO store fetches per block.
//
// Sets the transaction as extended only if ALL inputs are successfully extended.
func extendTxWithInBlockParents(tx *bt.Tx, parentMap map[chainhash.Hash]*bt.Tx) int {
	if tx == nil || len(parentMap) == 0 {
		return 0
	}

	// Skip if already extended
	if tx.IsExtended() {
		return 0
	}

	extendedCount := 0
	allInputsExtended := true

	for _, input := range tx.Inputs {
		parentHash := input.PreviousTxIDChainHash()
		if parentHash == nil {
			continue // Input doesn't need extension
		}

		// Try to extend this input
		parentTx, found := parentMap[*parentHash]
		if !found || int(input.PreviousTxOutIndex) >= len(parentTx.Outputs) {
			allInputsExtended = false
			continue
		}

		// Extend this input
		output := parentTx.Outputs[input.PreviousTxOutIndex]
		input.PreviousTxSatoshis = output.Satoshis
		input.PreviousTxScript = output.LockingScript
		extendedCount++
	}

	// Only mark as fully extended if we successfully extended all inputs
	if allInputsExtended && extendedCount > 0 {
		tx.SetExtended(true)
	}

	return extendedCount
}

// validateSubtreeLeafCount rejects peer-supplied leaf counts that exceed the
// configured policy cap before they reach allocation paths such as
// subtreepkg.NewIncompleteTreeByLeafCount, where the capacity argument would
// otherwise drive an unbounded make() backed by attacker-controlled bytes.
func validateSubtreeLeafCount(subtreeHash chainhash.Hash, leafCount, policyMax int) error {
	// Reject a zero-node fetch explicitly (bitcoin-sv/teranode#4692). The downstream
	// NewIncompleteTreeByLeafCount constructor already rejects a zero leaf count, but only
	// incidentally (log2(0) drives a negative tree height); stating the rule here keeps the
	// guarantee local and stable if that constructor ever changes. A subtree always carries at
	// least one node.
	if leafCount == 0 {
		return errors.NewNetworkInvalidResponseError("[CheckBlockSubtrees][%s] subtree has zero nodes", subtreeHash.String())
	}

	if leafCount > policyMax {
		return errors.NewNetworkInvalidResponseError("[CheckBlockSubtrees][%s] subtree response exceeds policy max %d nodes (got %d)",
			subtreeHash.String(), policyMax, leafCount)
	}

	return nil
}

// fetchCandidateParentMedianTime returns the candidate-parent MTP for the
// post-CSV consensus path. See the equivalent helper in services/legacy/netsync
// for the rationale of the two-step fallback: the batched API is cache-friendly
// but its in-process cache is keyed by (parentHash, count), so a reorg-race
// poisoning of that cache entry would re-trigger the same re-anchor failure on
// retry. Falling back to a hash-keyed parent-chain walk is race-safe because
// GetBlockHeader's cache is keyed by hash and block contents are immutable.
func (u *Server) fetchCandidateParentMedianTime(ctx context.Context, parentHash *chainhash.Hash) (uint32, error) {
	if parentHash == nil {
		return 0, errors.NewProcessingError("nil parent hash")
	}

	headers, _, err := u.blockchainClient.GetBlockHeaders(ctx, parentHash, blockchain.MedianTimeBlocks)
	if err != nil {
		return 0, errors.NewProcessingError("parent hash %s: failed to fetch parent-chain headers", parentHash.String(), err)
	}

	mtp, anchorErr := candidateParentMedianTimeFromHeaders(parentHash, headers)
	if anchorErr == nil {
		return mtp, nil
	}

	walked, walkErr := u.walkParentChain(ctx, parentHash, blockchain.MedianTimeBlocks)
	if walkErr != nil {
		return 0, errors.NewProcessingError("parent hash %s: batched-API re-anchor failed (%v); fallback walk failed", parentHash.String(), anchorErr, walkErr)
	}

	mtp, err = candidateParentMedianTimeFromHeaders(parentHash, walked)
	if err != nil {
		return 0, errors.NewProcessingError("parent hash %s: re-anchor failed on both batched fetch (%v) and hash-walk fallback", parentHash.String(), anchorErr, err)
	}

	return mtp, nil
}

// candidateForkMTPs is what fetchCandidateForkMTPs returns, carried to the validator as
// Options.CandidateForkStartHeight, Options.CandidateForkMTPs and Options.CandidateBaseID. The
// branch times are empty for a candidate whose parent is on the current chain; the base is then
// the parent. Outside the BIP68 range it is all empty.
type candidateForkMTPs struct {
	start   uint32
	mtps    []uint32
	baseID  uint32
	baseSet bool
}

// options returns the validator options that carry c.
func (c candidateForkMTPs) options() []validator.Option {
	opts := []validator.Option{validator.WithCandidateForkMTPs(c.start, c.mtps)}
	if c.baseSet {
		opts = append(opts, validator.WithCandidateBase(c.baseID))
	}

	return opts
}

// blockTxValidatorOptions are the options CheckBlockSubtrees validates a candidate block's
// transactions with, on the level path (processTransactionsInLevels) and in its validateSubtree
// closure, so the two cannot drift apart.
func blockTxValidatorOptions(candidateBlockTime, candidateParentMedianTime uint32, candidateFork candidateForkMTPs, addTXToBlockAssembly bool) []validator.Option {
	opts := []validator.Option{
		validator.WithSkipPolicyChecks(true),
		validator.WithInBlock(true),
		validator.WithCreateConflicting(true),
		validator.WithIgnoreLocked(true),
		validator.WithCandidateBlockTime(candidateBlockTime),
		validator.WithCandidateParentMedianTime(candidateParentMedianTime),
		validator.WithUnconfirmedParentsAtCandidateHeight(true),
	}

	opts = append(opts, candidateFork.options()...)

	if !addTXToBlockAssembly {
		opts = append(opts, validator.WithAddTXToBlockAssembly(false))
	}

	return opts
}

// candidateForkWalkDepth is how many headers fetchCandidateForkMTPs asks for in one page when
// the candidate's parent is off the current chain, unless blockchain_maxBlockHeadersPerRequest
// is lower.
const candidateForkWalkDepth = 64

// fetchCandidateForkMTPs returns the BIP68 coin times of the candidate's own branch, for a
// candidate at blockHeight whose parent is parentHash: one entry for each block from the first
// one above the point where the branch leaves the current chain up to the parent, starting at
// the returned height. Entry i is the median of the 11 timestamps before the branch block at
// start+i, the value bitcoin-sv reads as GetAncestor(nCoinHeight-1)->GetMedianTimePast() for a
// coin created in that block. The validator's MTP store holds the current chain's value at
// that height instead, so the validator reads these heights from here (Options.CandidateForkMTPs).
//
// It also names the base block, the fork point, or the parent when the parent is on the current
// chain, whose chain the validator's MTP store must hold for the remaining coins. It returns no
// branch times when the parent is on the current chain, and nothing at all outside the heights
// where BIP68 is enforced (CSVHeight up to GenesisActivationHeight), where no coin times are read.
func (u *Server) fetchCandidateForkMTPs(ctx context.Context, parentHash *chainhash.Hash, blockHeight uint32) (candidateForkMTPs, error) {
	params := u.settings.ChainCfgParams
	if blockHeight < params.CSVHeight || blockHeight >= params.GenesisActivationHeight {
		return candidateForkMTPs{}, nil
	}

	if parentHash == nil {
		return candidateForkMTPs{}, errors.NewProcessingError("nil parent hash")
	}

	_, parentMeta, err := u.blockchainClient.GetBlockHeader(ctx, parentHash)
	if err != nil {
		return candidateForkMTPs{}, errors.NewProcessingError("parent hash %s: failed to fetch parent header", parentHash.String(), err)
	}

	if parentMeta == nil || parentMeta.Height+1 != blockHeight {
		return candidateForkMTPs{}, errors.NewProcessingError("parent hash %s: parent header is not at height %d", parentHash.String(), blockHeight-1)
	}

	onChain, err := u.blockchainClient.CheckBlockIsInCurrentChain(ctx, []uint32{parentMeta.ID})
	if err != nil {
		return candidateForkMTPs{}, errors.NewProcessingError("parent hash %s: failed to check whether the parent is on the current chain", parentHash.String(), err)
	}

	if onChain {
		return candidateForkMTPs{baseID: parentMeta.ID, baseSet: true}, nil
	}

	// Find the fork point: the newest ancestor on the current chain. Index i of the run is the
	// block at height blockHeight-1-i, and index 0, the parent, is already known to be off it.
	// The run is read in pages no larger than the blockchain service accepts, each starting
	// where the last one ended.
	pageSize := uint64(candidateForkWalkDepth)
	if limit := u.settings.BlockChain.MaxBlockHeadersPerRequest; limit > 0 && uint64(limit) < pageSize {
		pageSize = uint64(limit)
	}

	var (
		headers []*model.BlockHeader
		metas   []*model.BlockHeaderMeta
	)

	forkIdx := -1
	cursor, cursorHeight := parentHash, blockHeight-1

	for {
		pageHeaders, pageMetas, err := u.candidateBranchRun(ctx, cursor, cursorHeight, pageSize)
		if err != nil {
			return candidateForkMTPs{}, err
		}

		headers = append(headers, pageHeaders...)
		metas = append(metas, pageMetas...)

		if forkIdx < 0 {
			// index 0, the parent, is already known to be off the current chain
			if forkIdx, err = u.firstOnCurrentChain(ctx, metas, max(len(metas)-len(pageMetas), 1)); err != nil {
				return candidateForkMTPs{}, errors.NewProcessingError("parent hash %s: failed to find where the candidate branch leaves the current chain", parentHash.String(), err)
			}
		}

		last := headers[len(headers)-1]
		atGenesis := metas[len(metas)-1].Height == 0

		// Each branch block's coin time needs the 11 headers below it, so the run must reach
		// 10 below the fork point, or end at genesis.
		if forkIdx >= 0 && (atGenesis || uint64(len(headers)) >= uint64(forkIdx)+blockchain.MedianTimeBlocks) {
			break
		}

		if atGenesis {
			return candidateForkMTPs{}, errors.NewProcessingError("parent hash %s: no ancestor of the candidate is on the current chain", parentHash.String())
		}

		if uint64(len(pageHeaders)) < pageSize {
			return candidateForkMTPs{}, errors.NewProcessingError("parent hash %s: the candidate branch run ends early at height %d", parentHash.String(), metas[len(metas)-1].Height)
		}

		cursor, cursorHeight = last.HashPrevBlock, metas[len(metas)-1].Height-1
	}

	// The branch blocks sit at indexes forkIdx-1 (the first above the fork point) down to 0
	// (the parent). The coin time of the block at height h is the median below it, anchored
	// at the block at h-1, which is index blockHeight-h.
	start := blockHeight - uint32(forkIdx)
	mtps := make([]uint32, forkIdx)

	for k := range mtps {
		anchor := forkIdx - k
		end := min(anchor+int(blockchain.MedianTimeBlocks), len(headers))

		if mtps[k], err = candidateParentMedianTimeFromHeaders(headers[anchor].Hash(), headers[anchor:end]); err != nil {
			return candidateForkMTPs{}, errors.NewProcessingError("parent hash %s: coin time at height %d", parentHash.String(), start+uint32(k), err)
		}
	}

	return candidateForkMTPs{start: start, mtps: mtps, baseID: metas[forkIdx].ID, baseSet: true}, nil
}

// firstOnCurrentChain returns the first index from 'from' on whose block is on the current chain,
// or -1 if none is. Every ancestor of a block on the current chain is on it too, so the blocks of
// a run that are on it form a suffix. One any-of check tells whether the suffix starts in
// metas[from:], and a binary search with any-of checks over prefixes finds where.
func (u *Server) firstOnCurrentChain(ctx context.Context, metas []*model.BlockHeaderMeta, from int) (int, error) {
	if from >= len(metas) {
		return -1, nil
	}

	anyOnChain := func(lo, hi int) (bool, error) {
		ids := make([]uint32, 0, hi-lo+1)
		for _, m := range metas[lo : hi+1] {
			ids = append(ids, m.ID)
		}

		return u.blockchainClient.CheckBlockIsInCurrentChain(ctx, ids)
	}

	found, err := anyOnChain(from, len(metas)-1)
	if err != nil || !found {
		return -1, err
	}

	lo, hi := from, len(metas)-1
	for lo < hi {
		mid := lo + (hi-lo)/2

		if found, err = anyOnChain(lo, mid); err != nil {
			return -1, err
		}

		if found {
			hi = mid
		} else {
			lo = mid + 1
		}
	}

	return lo, nil
}

// candidateBranchRun fetches up to depth headers starting at startHash, newest first, and checks
// that they form one linked run from that block at startHeight downwards, with metas whose
// heights match their place in the run.
func (u *Server) candidateBranchRun(ctx context.Context, startHash *chainhash.Hash, startHeight uint32, depth uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	// By parent links, never by the main-chain flag or through a cache: below the fork point the
	// run is on the main chain, where a reorg racing GetBlockHeaders' flag probe could return,
	// and cache, another chain's headers.
	headers, metas, err := u.blockchainClient.GetBlockHeadersByParentLinks(ctx, startHash, depth)
	if err != nil {
		return nil, nil, errors.NewProcessingError("parent hash %s: failed to fetch the candidate branch headers", startHash.String(), err)
	}

	if len(headers) == 0 || len(headers) != len(metas) {
		return nil, nil, errors.NewProcessingError("parent hash %s: got %d headers and %d metas for the candidate branch", startHash.String(), len(headers), len(metas))
	}

	for i := range headers {
		if headers[i] == nil || metas[i] == nil || uint64(metas[i].Height)+uint64(i) != uint64(startHeight) {
			return nil, nil, errors.NewProcessingError("parent hash %s: candidate branch header %d is missing or at the wrong height", startHash.String(), i)
		}

		if i == 0 {
			if !headers[0].Hash().IsEqual(startHash) {
				return nil, nil, errors.NewProcessingError("parent hash %s: candidate branch run does not start at the requested block", startHash.String())
			}

			continue
		}

		if prev := headers[i-1].HashPrevBlock; prev == nil || !prev.IsEqual(headers[i].Hash()) {
			return nil, nil, errors.NewProcessingError("parent hash %s: candidate branch link broken at depth %d", startHash.String(), i)
		}
	}

	return headers, metas, nil
}

// walkParentChain fetches exactly depth block headers starting at startHash and
// walking backwards via HashPrevBlock. See the equivalent helper in
// services/legacy/netsync for the rationale — duplicated by design (small,
// internal, avoids a new shared util package).
//
// nil pointers and nil header responses are hard errors. Walking off the
// BEGINNING of the chain is not one of them: the loop breaks at genesis,
// because CSVHeight is 0 on teratestnet, tstn and stn, so a candidate can
// legitimately sit below the first `depth` blocks and a genesis-terminated
// run is the correct short window there. Tolerating other short returns would
// silently produce an incomplete MTP on a transient cache miss; raising
// loudly forces the caller to surface it.
func (u *Server) walkParentChain(ctx context.Context, startHash *chainhash.Hash, depth uint64) ([]*model.BlockHeader, error) {
	headers := make([]*model.BlockHeader, 0, depth)
	cur := startHash

	for i := uint64(0); i < depth; i++ {
		if cur == nil {
			return nil, errors.NewProcessingError("walkParentChain: nil prev-block link at depth %d (walked off the chain)", i)
		}

		header, _, err := u.blockchainClient.GetBlockHeader(ctx, cur)
		if err != nil {
			return nil, errors.NewProcessingError("walkParentChain: failed at depth %d (hash %s)", i, cur.String(), err)
		}

		if header == nil {
			return nil, errors.NewProcessingError("walkParentChain: nil header at depth %d (hash %s) — possible transient cache miss", i, cur.String())
		}

		headers = append(headers, header)

		// Stop at genesis. Its HashPrevBlock is the all-zero hash, not nil, so the nil guard
		// above never fires — without this the walk asks GetBlockHeader for the zero hash and
		// fails with "failed at depth N". A run that ends at genesis is a complete window; the
		// caller's genesis carve-out decides whether it is long enough.
		if header.HashPrevBlock == nil || header.HashPrevBlock.IsEqual(&chainhash.Hash{}) {
			break
		}

		cur = header.HashPrevBlock
	}

	return headers, nil
}

// candidateParentMedianTimeFromHeaders verifies that the supplied headers form
// a contiguous chain ending at parentHash, then returns the median of their
// timestamps. See the equivalent helper in services/legacy/netsync for the
// full rationale — the function is duplicated by design (small, internal,
// avoids a new shared util package) and both copies must hold the same
// contract.
//
// The verification closes a concurrency gap in
// blockchainClient.GetBlockHeaders: its main-chain fast path probes the start
// hash's on_main_chain status in one SQL statement and then runs the SELECT
// that returns the headers in a second statement. A reorg fired between the
// two statements (READ COMMITTED isolation) would return main-chain headers
// at the same height range that no longer correspond to parentHash — silently
// swapping the timestamp set we compute MTP over. Re-anchoring the result
// locally is O(11) and bulletproof: we check that the newest returned header
// equals parentHash and that each consecutive pair is linked via
// HashPrevBlock → Hash().
//
// Empty input and any verification failure surface as a hard error: silently
// returning 0 would let the caller pass Options.CandidateParentMedianTime=0
// to the validator, which now rejects post-CSV consensus requests with a
// missing parent MTP (no tip-MTP soft-fall) — but the error here gives a
// more precise diagnostic at the source rather than waiting for the
// validator's downstream rejection.
func candidateParentMedianTimeFromHeaders(parentHash *chainhash.Hash, headers []*model.BlockHeader) (uint32, error) {
	if len(headers) == 0 {
		return 0, errors.NewProcessingError("cannot compute median timestamp from zero headers")
	}

	if parentHash == nil {
		return 0, errors.NewProcessingError("nil parent hash")
	}

	// Each element is guarded against nil — production paths (SQL store,
	// gRPC client) do not emit nil entries, but the helper is meant to
	// hard-fail on bad header data rather than panic.
	if headers[0] == nil {
		return 0, errors.NewProcessingError("nil header at depth 0")
	}

	headHash := headers[0].Hash()
	if headHash == nil || !headHash.IsEqual(parentHash) {
		return 0, errors.NewProcessingError("returned chain head does not match requested parent hash (possible reorg between header probe and fetch)")
	}

	// A run LONGER than the window is as wrong as one shorter than it, and just as invisible to
	// the anchor and linkage checks: an over-long run is still anchored at the parent and still
	// correctly linked, but its median covers blocks the consensus rule excludes. Unreachable
	// while its callers pass at most MedianTimeBlocks headers: fetchCandidateParentMedianTime
	// requests exactly that many, and fetchCandidateForkMTPs slices windows no longer; enforced
	// so that all three copies of this helper — here, netsync, and block assembly's
	// verifyParentChainRun — agree, and a later change to the request size fails loudly rather
	// than silently widening the window in some of them.
	if uint64(len(headers)) > blockchain.MedianTimeBlocks {
		return 0, errors.NewProcessingError("run below parent %s holds %d headers, more than the %d the median window covers", parentHash.String(), len(headers), blockchain.MedianTimeBlocks)
	}

	for i := 1; i < len(headers); i++ {
		if headers[i] == nil {
			return 0, errors.NewProcessingError("nil header at depth %d", i)
		}

		prev := headers[i-1].HashPrevBlock
		cur := headers[i].Hash()
		if prev == nil || cur == nil || !prev.IsEqual(cur) {
			return 0, errors.NewProcessingError("parent-chain link broken at depth %d (possible reorg between header probe and fetch)", i)
		}
	}

	// The anchor and link checks above cannot see a run truncated at its OLDEST
	// end: such a run is still anchored at parentHash and still correctly
	// linked, but the median comes out of a narrower window and stops being the
	// consensus one. svnode cannot express that state — GetMedianTimePast walks
	// pprev pointers, so its window is shorter than MedianTimeBlocks only when
	// the chain itself ends at genesis. Re-establish that here, matching
	// model.Block CheckHeaderContextual: a short run is legitimate only when its
	// oldest header is genesis. On the batched path the error sends the caller to
	// walkParentChain, which walks by hash — immune to the batched query's race — and
	// stops at genesis, so it returns either the full window or a genuinely
	// genesis-terminated one that this same carve-out then accepts.
	if uint64(len(headers)) < blockchain.MedianTimeBlocks {
		oldest := headers[len(headers)-1]
		if oldest.HashPrevBlock == nil || !oldest.HashPrevBlock.IsEqual(&chainhash.Hash{}) {
			return 0, errors.NewProcessingError("parent-chain run holds only %d of %d headers and does not reach genesis, so its median is not the consensus median-time-past", len(headers), blockchain.MedianTimeBlocks)
		}
	}

	timestamps := make([]uint32, len(headers))
	for i, h := range headers {
		timestamps[i] = h.Timestamp
	}

	sort.Slice(timestamps, func(i, j int) bool { return timestamps[i] < timestamps[j] })

	return timestamps[len(timestamps)/2], nil
}
