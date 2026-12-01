package pruner

import (
	"context"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	"github.com/bsv-blockchain/teranode/util"
)

// deletionResult distinguishes between a file that was actually removed from disk
// vs one that was already absent. Both are non-errors, but tracking the difference
// lets us detect misconfiguration (e.g. wrong volume mount) where every file appears
// "already missing".
type deletionResult int

const (
	deletionDeleted  deletionResult = iota // file existed and was removed
	deletionNotFound                       // file was already absent (idempotent success)
)

func (s *Server) blobDeletionWorker() {
	for {
		select {
		case <-s.ctx.Done():
			return

		case sig := <-s.blobNotify:
			s.logger.Debugf("Processing blob deletions for height %d", sig.blockHeight)
			s.processBlobDeletionsAtHeight(sig.blockHeight, sig.blockHash)
		}
	}
}

func (s *Server) processBlobDeletionsAtHeight(blockHeight uint32, blockHash chainhash.Hash) {
	if s.settings.Pruner.SkipBlobDeletion {
		return
	}

	ctx := s.ctx
	blockHashStr := blockHash.String()

	// Wait for block to be mined (only in OnBlockMined trigger mode AND when block assembly is running)
	// OnBlockPersisted mode receives notifications after block is already mined
	if s.settings.Pruner.BlockTrigger == settings.PrunerBlockTriggerOnBlockMined && s.blockAssemblyClient != nil {
		s.logger.Debugf("[pruner][%s:%d] blob deletion: waiting for mined_set=true", blockHashStr, blockHeight)
		if !s.waitForBlockMinedStatus(ctx, &blockHash) {
			s.logger.Warnf("[pruner][%s:%d] blob deletion: skipped - timeout waiting for mined_set", blockHashStr, blockHeight)
			return
		}
	}

	// Safety check: block assembly must be running
	if !s.checkBlockAssemblySafeForPruner(ctx, "blob deletion", blockHeight) {
		return
	}

	// Apply safety window: only delete blobs that are safetyWindow blocks behind the triggering height
	safetyWindow := s.settings.Pruner.BlobDeletionSafetyWindow
	if safetyWindow > 0 {
		if blockHeight <= safetyWindow {
			s.logger.Debugf("[pruner][%s:%d] blob deletion: skipped - block height not yet past safety window %d", blockHashStr, blockHeight, safetyWindow)
			return
		}
	}

	safeHeight := blockHeight
	if safetyWindow > 0 {
		safeHeight = blockHeight - safetyWindow
	}

	// The subtree files of blocks still waiting to be marked mined, and the height each is kept until.
	_, holdRaised := s.unminedHold.pending()
	holds, err := s.unminedSubtreeHolds(ctx, blockHeight)
	if err != nil {
		s.logger.Warnf("[pruner][%s:%d] blob deletion: skipped - failed to list the blocks waiting to be marked mined, whose subtree files it must keep: %v", blockHashStr, blockHeight, err)
		blobDeletionErrorsTotal.WithLabelValues("unmined_holds").Inc()

		return
	}

	batchSize := s.settings.Pruner.BlobDeletionBatchSize
	lockTimeout := 300 // 5 minutes - should be plenty for processing
	maxRetries := s.settings.Pruner.BlobDeletionMaxRetries

	// Track totals across all batches
	var totalDeleted, totalNotFound, totalFail, totalHeld int64
	var batchNum int
	overallStartTime := time.Now()

	// Store types whose blob store refused a deletion as a configuration error during this pass
	// (an HTTP blob store answering 401, for one). Their deletions stay queued untouched: retrying
	// cannot fix a missing or mismatched token, and counting them as failures would drop every one
	// of them after maxRetries while the blobs stay on disk. They are also left out of every later
	// acquisition in this pass, so they cannot fill the batches that deletions for other stores need.
	misconfigured := make(map[storetypes.BlobStoreType]struct{})

	// Loop through batches until no more deletions available
	for {
		batchNum++

		// Snapshot of the store types held so far, as sent with this acquisition
		excluded := heldStoreTypes(misconfigured)

		// Acquire batch with locking from blockchain service (uses SELECT...FOR UPDATE SKIP LOCKED)
		batchToken, deletions, err := s.blockchainClient.AcquireBlobDeletionBatch(ctx, safeHeight, int(batchSize), lockTimeout, excluded)
		if err != nil {
			s.logger.Errorf("[pruner][%s:%d] blob deletion: failed to acquire batch %d: %v", blockHashStr, blockHeight, batchNum, err)
			blobDeletionErrorsTotal.WithLabelValues("acquisition").Inc()
			break
		}

		if batchToken == "" || len(deletions) == 0 {
			if batchNum == 1 {
				s.logger.Debugf("[pruner][%s:%d] blob deletion: no blob deletions available", blockHashStr, blockHeight)
			}
			break
		}

		// A block can become eligible for the hold after the first list, while these rows are
		// being acquired. Recheck before deleting any acquired subtree file.
		if holdRaised {
			blocks, listErr := s.blockchainClient.GetBlocksMinedNotSet(ctx)
			if listErr != nil {
				s.logger.Warnf("[pruner][%s:%d] blob deletion: stopped - failed to recheck the blocks waiting to be marked mined: %v", blockHashStr, blockHeight, listErr)
				blobDeletionErrorsTotal.WithLabelValues("unmined_holds").Inc()
				break
			}

			until := blockHeight + max(s.settings.GetSubtreeValidationBlockHeightRetention(), 1)
			var behind bool
			for _, block := range blocks {
				if block == nil {
					continue
				}
				behind = behind || block.Height <= blockHeight
				for _, subtreeHash := range block.Subtrees {
					if subtreeHash != nil {
						holds[*subtreeHash] = until
					}
				}
			}
			if _, pending := s.unminedHold.pending(); behind && !pending {
				s.unminedHold.raise()
			}
		}

		// Rows of a type that was already excluded: a blockchain service that predates
		// excludeStoreTypes returns them anyway
		var alreadyHeld int
		for _, d := range deletions {
			if _, held := misconfigured[storetypes.BlobStoreType(d.StoreType)]; held {
				alreadyHeld++
			}
		}

		batchStartTime := time.Now()
		s.logger.Infof("[pruner][%s:%d] blob deletion: acquired batch %d with %s deletions", blockHashStr, blockHeight, batchNum, util.FormatComma(int64(len(deletions))))

		// Track completed and failed deletions for this batch
		completedIDs := make([]int64, 0, len(deletions))
		failedIDs := make([]int64, 0, len(deletions))

		var deletedCount, notFoundCount, failCount, heldCount int64

		// A held deletion that could not be moved stays due, and the next acquisition would hand it
		// back, so the pass ends after this batch.
		holdFailed := false

		// Process all deletions in the batch
		for i, deletion := range deletions {
			storeType := storetypes.BlobStoreType(deletion.StoreType)

			if _, refused := misconfigured[storeType]; refused {
				heldCount++
				continue
			}

			if until, held := heldUntil(holds, deletion); held {
				heldCount++

				// After one failure the rest are left due without a call, so a blockchain service
				// that is not answering costs this batch one keep deadline, not one per row.
				if !holdFailed && !s.keepHeldDeletion(ctx, deletion, until, blockHashStr, blockHeight) {
					holdFailed = true
				}

				continue
			}

			s.logger.Debugf("[pruner][%s:%d] blob deletion: processing deletion %s/%s (id=%d, key=%x)",
				blockHashStr, blockHeight, util.FormatComma(int64(i+1)), util.FormatComma(int64(len(deletions))), deletion.Id, deletion.BlobKey)

			result, err := s.processOneDeletion(ctx, deletion, blockHashStr, blockHeight)
			if err != nil {
				if errors.Is(err, errors.ErrConfiguration) {
					misconfigured[storeType] = struct{}{}
					heldCount++
					blobDeletionErrorsTotal.WithLabelValues("configuration").Inc()
					s.logger.Errorf("[pruner][%s:%d] blob deletion: %s store refused deleting blob %x as a configuration error, keeping its deletions queued until that is fixed: %v",
						blockHashStr, blockHeight, storeType.String(), deletion.BlobKey, err)

					continue
				}

				s.logger.Warnf("[pruner][%s:%d] blob deletion: failed to delete blob %x from %s (attempt %d/%d): %v",
					blockHashStr, blockHeight, deletion.BlobKey, storeType.String(),
					int(deletion.RetryCount)+1, maxRetries, err)

				failedIDs = append(failedIDs, deletion.Id)

				// Check if this will be removed due to max retries
				if int(deletion.RetryCount)+1 >= maxRetries {
					s.logger.Errorf("[pruner][%s:%d] blob deletion: blob %x will be removed after %d failed attempts",
						blockHashStr, blockHeight, deletion.BlobKey, maxRetries)
					blobDeletionErrorsTotal.WithLabelValues(storeType.String()).Inc()
					failCount++
				}
			} else {
				completedIDs = append(completedIDs, deletion.Id)
				storeID := storetypes.BlobStoreType(deletion.StoreType).String()
				switch result {
				case deletionDeleted:
					deletedCount++
					blobDeletionProcessedTotal.Inc()
				case deletionNotFound:
					notFoundCount++
					blobDeletionNotFoundTotal.WithLabelValues(storeID).Inc()
				}
			}
		}

		// Warn when an entire batch has no files on disk — strong signal of a
		// volume mount misconfiguration (e.g. pruner cannot see the real blob store).
		if notFoundCount > 0 && notFoundCount == int64(len(deletions)) {
			// Log the store type(s) actually present in this batch, not a hardcoded type.
			storeTypes := make(map[storetypes.BlobStoreType]struct{})
			for _, d := range deletions {
				storeTypes[storetypes.BlobStoreType(d.StoreType)] = struct{}{}
			}
			storeInfo := make([]string, 0, len(storeTypes))
			for st := range storeTypes {
				urlStr := st.String()
				if u, err := s.settings.GetBlobStoreURL(int32(st)); err == nil && u != nil {
					urlStr = st.String() + "=" + urlutil.Redact(u)
				}
				storeInfo = append(storeInfo, urlStr)
			}
			s.logger.Warnf("[pruner][%s:%d] blob deletion: all %d blobs in batch were already missing from disk — verify the pruner pod has the correct volume mount for blob store(s): %v",
				blockHashStr, blockHeight, len(deletions), storeInfo)
		}

		// Complete the batch in a single gRPC call
		s.logger.Infof("[pruner][%s:%d] blob deletion: completing batch %d - %s deleted, %s not found, %s failed",
			blockHashStr, blockHeight, batchNum, util.FormatComma(deletedCount), util.FormatComma(notFoundCount), util.FormatComma(int64(len(failedIDs))))

		err = s.blockchainClient.CompleteBlobDeletionBatch(ctx, batchToken, completedIDs, failedIDs, maxRetries)
		if err != nil {
			s.logger.Errorf("[pruner][%s:%d] blob deletion: failed to complete batch %d: %v", blockHashStr, blockHeight, batchNum, err)
			blobDeletionErrorsTotal.WithLabelValues("completion").Inc()
			// Batch will be released when token expires - deletions will be retried
			break
		}

		duration := time.Since(batchStartTime).Round(time.Second)
		s.logger.Infof("[pruner][%s:%d] blob deletion: batch %d complete - %s deleted, %s not found, %s failed, %s held (took %s)",
			blockHashStr, blockHeight, batchNum, util.FormatComma(deletedCount), util.FormatComma(notFoundCount), util.FormatComma(failCount), util.FormatComma(heldCount), duration)

		// Update totals
		totalDeleted += deletedCount
		totalNotFound += notFoundCount
		totalFail += failCount
		totalHeld += heldCount

		if holdFailed {
			s.logger.Warnf("[pruner][%s:%d] blob deletion: a subtree file of a block waiting to be marked mined could not be kept, stopping this pass", blockHashStr, blockHeight)
			break
		}

		// A blockchain service that predates excludeStoreTypes hands held deletions straight back. Once a
		// batch is nothing but those, stop: the next trigger tries again.
		if alreadyHeld == len(deletions) {
			s.logger.Warnf("[pruner][%s:%d] blob deletion: blockchain service returned only deletions for held store types %v, stopping this pass", blockHashStr, blockHeight, excluded)
			break
		}
	}

	// Log overall summary if we processed multiple batches
	if batchNum > 2 {
		totalDuration := time.Since(overallStartTime).Round(time.Second)
		s.logger.Infof("[pruner][%s:%d] blob deletion: processed %d batches - %s total deleted, %s total not found, %s total failed, %s total held (took %s)",
			blockHashStr, blockHeight, batchNum-1, util.FormatComma(totalDeleted), util.FormatComma(totalNotFound), util.FormatComma(totalFail), util.FormatComma(totalHeld), totalDuration)
	}

	// Notify observer if registered (for testing)
	if s.blobDeletionObserver != nil {
		s.blobDeletionObserver.OnBlobDeletionComplete(blockHeight, totalDeleted+totalNotFound, totalFail)
	}
}

// heldStoreTypes returns the store types in misconfigured as a sorted slice, so the exclusion sent
// to the blockchain service and the logs that name it are deterministic.
func heldStoreTypes(misconfigured map[storetypes.BlobStoreType]struct{}) []storetypes.BlobStoreType {
	held := make([]storetypes.BlobStoreType, 0, len(misconfigured))
	for storeType := range misconfigured {
		held = append(held, storeType)
	}

	slices.Sort(held)

	return held
}

func (s *Server) processOneDeletion(ctx context.Context, deletion *blockchain_api.ScheduledDeletion, blockHashStr string, blockHeight uint32) (deletionResult, error) {
	storeType := storetypes.BlobStoreType(deletion.StoreType)

	// Get or create blob store for this store type
	blobStore, err := s.getBlobStore(storeType)
	if err != nil {
		return deletionNotFound, errors.NewNotFoundError("failed to get blob store for %s", storeType.String(), err)
	}

	// Convert file type string to FileType
	fileType := fileformat.FileType(deletion.FileType)

	// Check existence before deletion so we can distinguish "actually deleted" from
	// "already absent". The file store's Del() returns nil in both cases, but we need
	// to tell them apart to detect volume mount misconfigurations where the pruner
	// cannot see the real blob files.
	existed, existsErr := blobStore.Exists(ctx, deletion.BlobKey, fileType)
	if existsErr != nil {
		s.logger.Debugf("[pruner][%s:%d] blob deletion: exists check failed for key=%x: %v", blockHashStr, blockHeight, deletion.BlobKey, existsErr)
		// Assume existed so we don't inflate not-found counts due to transient errors.
		// Fall through to Del which will report the real error if the store is down.
		existed = true
	}

	// Delete blob (idempotent — succeeds even if file is already gone)
	startTime := time.Now()
	err = blobStore.Del(ctx, deletion.BlobKey, fileType)
	duration := time.Since(startTime)

	blobDeletionDurationSeconds.WithLabelValues(storeType.String()).Observe(duration.Seconds())

	if err != nil {
		return deletionNotFound, err
	}

	if !existed {
		s.logger.Debugf("[pruner][%s:%d] blob deletion: blob key=%x was already absent from %s", blockHashStr, blockHeight, deletion.BlobKey, storeType.String())
		return deletionNotFound, nil
	}

	s.logger.Debugf("[pruner][%s:%d] blob deletion: deleted blob key=%x from %s (took %s)",
		blockHashStr, blockHeight, deletion.BlobKey, storeType.String(), duration.Round(time.Second))

	return deletionDeleted, nil
}

// getBlobStore gets or creates a blob store for the given store type enum.
// Stores are lazily created on first use and cached in s.blobStores.
func (s *Server) getBlobStore(storeType storetypes.BlobStoreType) (blob.Store, error) {
	// Check cache first
	if store, ok := s.blobStores[storeType]; ok {
		return store, nil
	}

	// Not in cache - create from settings (lazy initialization)
	if s.settings == nil {
		return nil, errors.NewNotFoundError("settings unavailable, cannot create blob store for type %s", storeType.String())
	}

	storeURL, err := s.settings.GetBlobStoreURL(int32(storeType))
	if err != nil {
		return nil, err
	}

	if storeURL == nil {
		return nil, errors.NewConfigurationError("blob store type %s has nil URL in settings", storeType.String())
	}

	// Default hash prefix per store type: resolved through the shared table in
	// stores/blob/storetypes, same as the daemon store construction.
	hashPrefix := defaultHashPrefix(storeType)
	if storeURL.Query().Get("hashPrefix") != "" {
		hashPrefix, err = strconv.Atoi(storeURL.Query().Get("hashPrefix"))
		if err != nil {
			return nil, errors.NewConfigurationError("blob store type %s has invalid hashPrefix: %v", storeType.String(), err)
		}
	}

	// Create new store instance with hash prefix to match daemon store layout
	store, err := blob.NewStore(s.logger, storeURL, bloboptions.WithHashPrefix(hashPrefix),
		bloboptions.WithHTTPAuthToken(s.settings.BlobHTTPAuthToken))
	if err != nil {
		return nil, errors.NewStorageError("failed to create blob store for %s", storeType.String(), err)
	}

	s.logger.Infof("[pruner] blob deletion: initialized %s store at %s (hashPrefix=%d)", storeType.String(), urlutil.Redact(storeURL), hashPrefix)

	// Cache it (note: map writes in Go are not thread-safe, but this is acceptable
	// since it's idempotent and only happens once per store type)
	s.blobStores[storeType] = store

	return store, nil
}

// defaultHashPrefix returns the default hash prefix for a given store type,
// matching the defaults in daemon/daemon_stores.go.
func defaultHashPrefix(storeType storetypes.BlobStoreType) int {
	// Single shared table (stores/blob/storetypes), now also used by the daemon
	// side that writes these files - the copy behind this call used to be a
	// hand-maintained duplicate of scattered literals, and a divergence makes
	// the pruner delete nothing while blaming the volume mount.
	return storetypes.DefaultHashPrefix(storeType)
}

func (s *Server) updateBlobDeletionMetrics() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			// Query blockchain service for pending deletions count
			// We fetch a small batch just to get the count (blockchain service could expose a count method in the future)
			deletions, err := s.blockchainClient.GetPendingBlobDeletions(s.ctx, 999999, 1000)
			if err == nil {
				blobDeletionPendingGauge.Set(float64(len(deletions)))
			}
		}
	}
}

// unminedHold records whether blob deletion must keep the subtree files of blocks still waiting to
// be marked mined. raise may run on any goroutine; pending and lower run on the blob deletion
// worker's. A raise that lands while a pass is deciding to lower is not lost: lower only clears
// the raises the pass saw.
type unminedHold struct {
	raised  atomic.Uint64
	lowered atomic.Uint64
}

func (h *unminedHold) raise() {
	h.raised.Add(1)
}

func (h *unminedHold) pending() (uint64, bool) {
	raised := h.raised.Load()

	return raised, raised != h.lowered.Load()
}

func (h *unminedHold) lower(raised uint64) {
	h.lowered.Store(raised)
}

// unminedSubtreeHolds returns, while the hold is raised, the subtree hashes of every block still
// waiting to be marked mined, each with the height its files are kept until: the retention counted
// from this pass's height. A file is only ever moved later: every row this pass acquires is due at or
// below its height, and the store keeps a later height another writer set since. The hold is lowered
// when no such block is at or below this pass's height, as in-flight blocks above it are not yet due.
//
// What bounds the disk is the number of blocks GetBlocksMinedNotSet returns: only their own subtree
// files are kept, and a block's files go at most one retention after it is marked, unless another
// writer scheduled them later. Catch-up stores
// further blocks without waiting for mined_set, so nothing here caps that number.
func (s *Server) unminedSubtreeHolds(ctx context.Context, blockHeight uint32) (map[chainhash.Hash]uint32, error) {
	raised, pending := s.unminedHold.pending()
	if !pending {
		return nil, nil
	}

	blocks, err := s.blockchainClient.GetBlocksMinedNotSet(ctx)
	if err != nil {
		return nil, err
	}

	retention := max(s.settings.GetSubtreeValidationBlockHeightRetention(), 1)
	holds := make(map[chainhash.Hash]uint32)
	behind := 0

	for _, block := range blocks {
		if block == nil {
			continue
		}

		if block.Height <= blockHeight {
			behind++
		}

		for _, subtreeHash := range block.Subtrees {
			if subtreeHash != nil {
				holds[*subtreeHash] = blockHeight + retention
			}
		}
	}

	if behind == 0 {
		s.unminedHold.lower(raised)
	} else {
		s.logger.Infof("[pruner][height:%d] blob deletion: keeping the subtree files of %d blocks waiting to be marked mined, %d of them at or below this height", blockHeight, len(blocks), behind)
	}

	return holds, nil
}

// heldUntil reports whether deletion is a subtree store file of a held block, and its new height.
func heldUntil(holds map[chainhash.Hash]uint32, deletion *blockchain_api.ScheduledDeletion) (uint32, bool) {
	if len(holds) == 0 || storetypes.BlobStoreType(deletion.StoreType) != storetypes.SUBTREESTORE || len(deletion.BlobKey) != chainhash.HashSize {
		return 0, false
	}

	until, held := holds[chainhash.Hash(deletion.BlobKey)]

	return until, held
}

// keepHeldDeletionTimeout bounds the blockchain store call that keeps one held deletion.
const keepHeldDeletionTimeout = 30 * time.Second

// keepHeldDeletion moves a held deletion, by its id, to until instead of deleting its file. A row that
// is gone was cancelled after this pass acquired it, usually by the block persister, and the move
// leaves it gone. It reports false when the row could not be moved, and then the file is not
// deleted either.
func (s *Server) keepHeldDeletion(ctx context.Context, deletion *blockchain_api.ScheduledDeletion, until uint32, blockHashStr string, blockHeight uint32) bool {
	// Bounded, so a row another writer holds cannot stall the only loop that deletes files.
	ctx, cancel := context.WithTimeout(ctx, keepHeldDeletionTimeout)
	defer cancel()

	moved, err := s.blockchainClient.RescheduleBlobDeletion(ctx, deletion.Id, until)
	if err != nil {
		s.logger.Warnf("[pruner][%s:%d] blob deletion: failed to keep subtree file %x (%s) of a block waiting to be marked mined until height %d: %v", blockHashStr, blockHeight, deletion.BlobKey, deletion.FileType, until, err)
		blobDeletionErrorsTotal.WithLabelValues("unmined_holds").Inc()

		return false
	}

	if !moved {
		s.logger.Debugf("[pruner][%s:%d] blob deletion: deletion %d of subtree file %x (%s) was cancelled while held", blockHashStr, blockHeight, deletion.Id, deletion.BlobKey, deletion.FileType)

		return true
	}

	s.logger.Debugf("[pruner][%s:%d] blob deletion: kept subtree file %x (%s) of a block waiting to be marked mined until height %d", blockHashStr, blockHeight, deletion.BlobKey, deletion.FileType, until)

	return true
}
