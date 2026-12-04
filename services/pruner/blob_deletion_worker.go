package pruner

import (
	"context"
	"slices"
	"strconv"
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

	// Deletions this pass tried that are still queued: files not on disk yet, within maxRetries blocks of
	// their delete height, and failures waiting for their next attempt. The query hands out the oldest due rows first, so they come straight back in
	// the next acquisition. Each is tried once per pass, and each acquisition asks for that many more
	// rows, so the pass still reaches the deletions behind them.
	triedThisPass := make(map[int64]struct{})

	// Loop through batches until no more deletions available
	for {
		// Each acquisition hands back the rows this pass already tried before any new ones. Once more
		// than a batch of them are held, the rest wait for the next pass, so no acquisition asks for
		// more than two batches. A held missing file's row leaves the queue once a pass finds it
		// maxRetries blocks or more past its delete height; a failed row after maxRetries failures.
		if len(triedThisPass) > int(batchSize) {
			s.logger.Infof("[pruner][%s:%d] blob deletion: %d deletions this pass could not complete are still queued, leaving the rest for the next pass", blockHashStr, blockHeight, len(triedThisPass))
			break
		}

		batchNum++

		// Snapshot of the store types held so far, as sent with this acquisition
		excluded := heldStoreTypes(misconfigured)

		// Acquire batch with locking from blockchain service (uses SELECT...FOR UPDATE SKIP LOCKED)
		batchToken, deletions, err := s.blockchainClient.AcquireBlobDeletionBatch(ctx, safeHeight, int(batchSize)+len(triedThisPass), lockTimeout, excluded)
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

		var untried int
		for _, d := range deletions {
			if _, tried := triedThisPass[d.Id]; !tried {
				untried++
			}
		}

		if untried == 0 {
			break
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
		terminalIDs := make([]int64, 0)

		var deletedCount, notFoundCount, failCount, heldCount int64

		// Deletions dropped because their file is still missing, by store type: counted once the
		// completion response arrives. A lost response after commit can leave this count short.
		droppedMissing := make(map[storetypes.BlobStoreType]int)

		// Process all deletions in the batch
		for i, deletion := range deletions {
			storeType := storetypes.BlobStoreType(deletion.StoreType)

			if _, refused := misconfigured[storeType]; refused {
				heldCount++
				continue
			}

			if _, tried := triedThisPass[deletion.Id]; tried {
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
				triedThisPass[deletion.Id] = struct{}{}

				// Check if this will be removed due to max retries
				if int(deletion.RetryCount)+1 >= maxRetries {
					terminalIDs = append(terminalIDs, deletion.Id)
					s.logger.Errorf("[pruner][%s:%d] blob deletion: blob %x will be removed after %d failed attempts",
						blockHashStr, blockHeight, deletion.BlobKey, maxRetries)
					blobDeletionErrorsTotal.WithLabelValues(storeType.String()).Inc()
					failCount++
				}
			} else if result == deletionNotFound {
				// The file may not be published yet: a plain write schedules its deletion before it
				// writes the body, and a body due at once can be found missing in between. The
				// deletion stays queued, so a later pass deletes the file once it has appeared, until
				// a pass finds it still missing maxRetries blocks or more past its delete height.
				// Then the file is taken as never coming, and the deletion is dropped.
				notFoundCount++

				if missingForTooLong(safeHeight, deletion.DeleteAtHeight, maxRetries) {
					completedIDs = append(completedIDs, deletion.Id)
					droppedMissing[storeType]++
					s.logger.Debugf("[pruner][%s:%d] blob deletion: %s blob %x of type %s, due at height %d, is still not on disk, dropping its deletion",
						blockHashStr, blockHeight, storeType.String(), deletion.BlobKey, deletion.FileType, deletion.DeleteAtHeight)
				} else {
					triedThisPass[deletion.Id] = struct{}{}
					s.logger.Debugf("[pruner][%s:%d] blob deletion: %s blob %x of type %s, due at height %d, is not on disk yet, leaving its deletion for the next pass",
						blockHashStr, blockHeight, storeType.String(), deletion.BlobKey, deletion.FileType, deletion.DeleteAtHeight)
				}
			} else {
				completedIDs = append(completedIDs, deletion.Id)
				deletedCount++
				blobDeletionProcessedTotal.Inc()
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
		for _, id := range terminalIDs {
			delete(triedThisPass, id)
		}

		for storeType, dropped := range droppedMissing {
			blobDeletionNotFoundTotal.WithLabelValues(storeType.String()).Add(float64(dropped))
		}

		duration := time.Since(batchStartTime).Round(time.Second)
		s.logger.Infof("[pruner][%s:%d] blob deletion: batch %d complete - %s deleted, %s not found, %s failed, %s held (took %s)",
			blockHashStr, blockHeight, batchNum, util.FormatComma(deletedCount), util.FormatComma(notFoundCount), util.FormatComma(failCount), util.FormatComma(heldCount), duration)

		// Update totals
		totalDeleted += deletedCount
		totalNotFound += notFoundCount
		totalFail += failCount
		totalHeld += heldCount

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
		s.blobDeletionObserver.OnBlobDeletionComplete(blockHeight, totalDeleted, totalFail)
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

// missingForTooLong reports whether a deletion whose file is missing is maxRetries blocks or more
// past its delete height at safeHeight. It counts blocks, not passes: passes usually run once a
// block, but need not. With maxRetries 0 it is dropped the first time its file is found missing.
func missingForTooLong(safeHeight, deleteAtHeight uint32, maxRetries int) bool {
	if maxRetries <= 0 {
		return true
	}

	return safeHeight >= deleteAtHeight && uint64(safeHeight-deleteAtHeight) >= uint64(maxRetries)
}
