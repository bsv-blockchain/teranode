package model

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
)

// minedLanePositionsKey is the context key of ContextWithMinedLanePositions.
type minedLanePositionsKey struct{}

// ContextWithMinedLanePositions returns ctx carrying positions, which UpdateTxMinedStatus hands to
// every SetMinedMulti call of a run that marks a block mined (MinedBlockInfo.LanePositions), so
// the store reports each record's own lane position into it. Block validation sets it only at
// utxostore_laneMigration shadow; an unmarking run never passes it on.
func ContextWithMinedLanePositions(ctx context.Context, positions *utxo.MinedLanePositions) context.Context {
	return context.WithValue(ctx, minedLanePositionsKey{}, positions)
}

// txsWithoutRecordKey is the context key of ContextWithTxsWithoutRecord.
type txsWithoutRecordKey struct{}

// ContextWithTxsWithoutRecord returns ctx carrying, by subtree index, the node indexes of a block's
// transactions stored without a record, which a run that marks the block mined passes over: quick
// validation skipped their creates as data-only, and lists them in each subtree's lane bitmaps
// file. Block validation sets it at utxostore_laneMigration shadow and the steps after it.
func ContextWithTxsWithoutRecord(ctx context.Context, nodes map[int]*roaring64.Bitmap) context.Context {
	return context.WithValue(ctx, txsWithoutRecordKey{}, nodes)
}

func txsWithoutRecordFrom(ctx context.Context) map[int]*roaring64.Bitmap {
	nodes, _ := ctx.Value(txsWithoutRecordKey{}).(map[int]*roaring64.Bitmap)

	return nodes
}

// minedLanePositionsFrom returns the collection ctx carries, or nil.
func minedLanePositionsFrom(ctx context.Context) *utxo.MinedLanePositions {
	positions, _ := ctx.Value(minedLanePositionsKey{}).(*utxo.MinedLanePositions)

	return positions
}

type txMinedStatus interface {
	SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error)
}

// blockchainClientI defines minimal blockchain client interface for double-spend checking
type blockchainClientI interface {
	// CheckBlockIsAncestorOfBlock checks if any of the given block IDs are ancestors of the block with the given hash.
	// This is used for slow-path double-spend detection on fork blocks where we need to check against
	// the fork's ancestor chain rather than the main chain.
	CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error)
}

type txMinedMessage struct {
	ctx              context.Context
	logger           ulogger.Logger
	txMetaStore      txMinedStatus
	block            *Block
	blockID          uint32
	chainBlockIDs    []uint32
	onLongestChain   bool
	blockchainClient blockchainClientI
	unsetMined       bool
	done             chan error
}

var (
	txMinedChan      = make(chan *txMinedMessage, 1024)
	txMinedOnce      sync.Once
	workerSettings   *settings.Settings
	workerSettingsMu sync.RWMutex

	// inFlightBlocks tracks blocks currently being processed to prevent duplicate processing
	inFlightBlocks   = make(map[uint32]bool)
	inFlightBlocksMu sync.Mutex

	// prometheus metrics
	prometheusUpdateTxMinedCh         prometheus.Counter
	prometheusUpdateTxMinedQueue      prometheus.Gauge
	prometheusUpdateTxMinedDuration   prometheus.Histogram
	prometheusUpdateTxMinedDuplicates prometheus.Counter
)

func setWorkerSettings(tSettings *settings.Settings) {
	workerSettingsMu.Lock()
	defer workerSettingsMu.Unlock()

	workerSettings = tSettings
}

func getWorkerSettings() *settings.Settings {
	workerSettingsMu.Lock()
	defer workerSettingsMu.Unlock()

	return workerSettings
}

func initWorker(tSettings *settings.Settings) {
	setWorkerSettings(tSettings)

	prometheusUpdateTxMinedCh = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "teranode",
		Subsystem: "model",
		Name:      "update_tx_mined_ch",
		Help:      "Number of tx mined messages sent to the worker",
	})
	prometheusUpdateTxMinedQueue = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "teranode",
		Subsystem: "model",
		Name:      "update_tx_mined_queue",
		Help:      "Number of tx mined messages in the queue",
	})
	prometheusUpdateTxMinedDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "teranode",
		Subsystem: "model",
		Name:      "update_tx_mined_duration",
		Help:      "Duration of updating tx mined status",
		Buckets:   util.MetricsBucketsSeconds,
	})
	prometheusUpdateTxMinedDuplicates = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "teranode",
		Subsystem: "model",
		Name:      "update_tx_mined_duplicates",
		Help:      "Number of duplicate tx mined update attempts blocked",
	})

	go func() {
		for msg := range txMinedChan {
			func() {
				// Recover from any panic to prevent the worker from dying
				defer func() {
					if r := recover(); r != nil {
						msg.logger.Errorf("[UpdateTxMinedStatus] worker panic recovered: %v", r)
						msg.done <- errors.NewProcessingError("[UpdateTxMinedStatus] worker panic: %v", r)
					}
				}()

				chainBlockIDsMap := make(map[uint32]bool, len(msg.chainBlockIDs))
				for _, bID := range msg.chainBlockIDs {
					chainBlockIDsMap[bID] = true
				}

				if err := updateTxMinedStatus(
					msg.ctx,
					msg.logger,
					getWorkerSettings(),
					msg.txMetaStore,
					msg.block,
					msg.blockID,
					chainBlockIDsMap,
					msg.onLongestChain,
					msg.blockchainClient,
					msg.unsetMined,
				); err != nil {
					msg.done <- err
				} else {
					msg.done <- nil
				}
			}()

			prometheusUpdateTxMinedQueue.Set(float64(len(txMinedChan)))
		}
	}()
}

// MinedWriteIncompleteKey is set to true in the data of the error UpdateTxMinedStatus returns when
// some records were not marked and nothing else was found: the batches that succeeded were checked
// against a non-empty list of the chain's block ids and hold no transaction already on our chain, and
// the check against older blocks ran, and no failed batch reported an unfinished lock clear of extra
// records (utxo.SetMinedCleanupIncompleteKey), which a marked master record would hide. The
// transactions of the batches that failed are not checked.
const MinedWriteIncompleteKey = "mined_write_incomplete"

// hasDataFlag is true when an *errors.Error in err's chain has key set to true in its data.
func hasDataFlag(err error, key string) bool {
	var e *errors.Error
	if !errors.As(err, &e) {
		return false
	}

	for depth := 0; e != nil && depth < 64; depth++ {
		if v, ok := e.GetData(key).(bool); ok && v {
			return true
		}

		var next *errors.Error
		if wrapped := e.WrappedErr(); wrapped == nil || !errors.As(wrapped, &next) {
			return false
		}

		e = next
	}

	return false
}

func UpdateTxMinedStatus(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, txMetaStore txMinedStatus,
	block *Block, blockID uint32, chainBlockIDs []uint32, onLongestChain bool, blockchainClient blockchainClientI, unsetMined ...bool) error {
	// start the worker, if not already started
	txMinedOnce.Do(func() { initWorker(tSettings) })

	// Check if this block is already being processed and mark it as in-flight atomically
	inFlightBlocksMu.Lock()
	if inFlightBlocks[blockID] {
		inFlightBlocksMu.Unlock()
		logger.Infof("[UpdateTxMinedStatus][%s] blockID %d is already being processed, ignoring duplicate call", block.Hash().String(), blockID)
		prometheusUpdateTxMinedDuplicates.Inc()
		return errors.NewBlockParentNotMinedError("[UpdateTxMinedStatus][%s] blockID %d is already being processed", block.Hash().String(), blockID)
	}
	// Mark block as in-flight immediately to prevent duplicate processing
	inFlightBlocks[blockID] = true
	inFlightBlocksMu.Unlock()

	// Ensure block is removed from in-flight tracking when done
	defer func() {
		inFlightBlocksMu.Lock()
		delete(inFlightBlocks, blockID)
		inFlightBlocksMu.Unlock()
	}()

	startTime := time.Now()
	defer func() {
		prometheusUpdateTxMinedDuration.Observe(float64(time.Since(startTime).Microseconds()) / 1_000_000)
	}()

	done := make(chan error)

	unsetTxMined := false
	if len(unsetMined) > 0 {
		unsetTxMined = unsetMined[0]
	}

	txMinedChan <- &txMinedMessage{
		ctx:              ctx,
		logger:           logger,
		txMetaStore:      txMetaStore,
		block:            block,
		blockID:          blockID,
		chainBlockIDs:    chainBlockIDs,
		onLongestChain:   onLongestChain,
		blockchainClient: blockchainClient,
		unsetMined:       unsetTxMined, // whether to unset the mined status
		done:             done,
	}

	prometheusUpdateTxMinedCh.Inc()

	return <-done
}

func updateTxMinedStatus(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, txMetaStore txMinedStatus,
	block *Block, blockID uint32, chainBlockIDsMap map[uint32]bool, onLongestChain bool, blockchainClient blockchainClientI, unsetMined bool) (err error) {
	ctx, _, endSpan := tracing.Tracer("model").Start(ctx, "updateTxMinedStatus",
		tracing.WithHistogram(prometheusUpdateTxMinedDuration),
		tracing.WithTag("txid", block.Hash().String()),
		tracing.WithDebugLogMessage(logger, "[UpdateTxMinedStatus] [%s] blockID %d for %d subtrees", block.Hash().String(), blockID, len(block.Subtrees)),
	)
	defer endSpan(err)

	maxMinedBatchSize := tSettings.UtxoStore.MaxMinedBatchSize

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(logger, g, tSettings.UtxoStore.MaxMinedRoutines)

	var (
		blockInvalidError   error
		blockInvalidErrorMu = sync.Mutex{}
		setMinedErrorCount  = atomic.Uint64{}   // SetMinedMulti returned an error (I/O / store failure)
		coverageGapCount    = atomic.Uint64{}   // SetMinedMulti returned success but a submitted tx was not durably tagged
		cleanupIncomplete   = atomic.Bool{}     // a SetMinedMulti error says an extra record may still be locked or creating
		oldBlockIDs         = make([]uint32, 0) // Collect old block IDs for slow-path
		oldBlockIDsMu       sync.Mutex
	)

	var withoutRecord map[int]*roaring64.Bitmap
	if !unsetMined {
		withoutRecord = txsWithoutRecordFrom(ctx)
	}

	for subtreeIdx, subtree := range block.SubtreeSlices {
		subtreeIdx := subtreeIdx
		subtree := subtree

		if subtree == nil {
			if unsetMined {
				// A subtree of an invalid block that is absent from the store cannot be
				// recovered by retrying: either it was never fetched, so no tx was tagged
				// from it, or it has been pruned. The caller turns a transient read
				// failure into an error before calling us, so only those cases reach here.
				logger.Warnf("[UpdateTxMinedStatus][%s] unsetting mined status, missing subtree %d of %d - ignoring", block.String(), subtreeIdx, len(block.Subtrees))
				continue
			}

			return errors.NewProcessingError("[UpdateTxMinedStatus][%s] missing subtree %d of %d", block.String(), subtreeIdx, len(block.Subtrees))
		}

		minedBlockInfo := utxo.MinedBlockInfo{
			BlockID:        blockID,
			BlockHeight:    block.Height,
			SubtreeIdx:     subtreeIdx,
			OnLongestChain: onLongestChain,
			UnsetMined:     unsetMined,
		}

		if !unsetMined {
			minedBlockInfo.LanePositions = minedLanePositionsFrom(ctx)
		}

		g.Go(func() error {
			gCtx, _, endSpan := tracing.Tracer("model").Start(gCtx, "updateTxMinedStatus",
				tracing.WithDebugLogMessage(logger, "[UpdateTxMinedStatus][%s][%s] starting processing", block.String(), block.Subtrees[subtreeIdx].String()),
			)
			defer endSpan()

			hashes := make([]*chainhash.Hash, 0, maxMinedBatchSize)

			// Local slice to collect old block IDs - merged at end to reduce lock contention
			localOldBlockIDs := make([]uint32, 0)

			// checkBatchResults runs the double-spend logic and coverage check in a
			// single pass over blockIDsMap. The inner loop over bIDs was already here
			// for double-spend detection; we piggyback the coverage decision on it so
			// no new nested iteration is introduced.
			checkBatchResults := func(submittedHashes []*chainhash.Hash, blockIDsMap map[chainhash.Hash][]uint32) {
				if unsetMined {
					return
				}
				covered := make(map[chainhash.Hash]bool, len(blockIDsMap))
				needChainCheck := len(chainBlockIDsMap) > 0
				for hash, bIDs := range blockIDsMap {
					for _, bID := range bIDs {
						if bID == blockID {
							covered[hash] = true
							continue
						}
						if !needChainCheck {
							continue
						}
						// Phase 1: Fast path - check in-memory recent block IDs
						if _, exists := chainBlockIDsMap[bID]; exists {
							blockInvalidErrorMu.Lock()
							// The block id is the store's key, not a public identifier, so it
							// is logged rather than put in the verdict. Once per block, and the
							// first hit sets both: a block can carry this for every transaction
							// it holds, and the verdict must name the transaction whose id was
							// logged.
							if blockInvalidError == nil {
								logger.Warnf("[UpdateTxMinedStatus][%s] transaction %s is already on our chain in block ID %d (fast path)", block.Hash().String(), hash.String(), bID)
								blockInvalidError = errors.NewBlockInvalidError("[UpdateTxMinedStatus][%s] block contains a transaction already on our chain: %s (fast path)", block.Hash().String(), hash.String())
							}
							blockInvalidErrorMu.Unlock()
							continue
						}
						// Phase 2: Slow path - collect locally (merged at end)
						localOldBlockIDs = append(localOldBlockIDs, bID)
					}
				}
				// Flat O(N) coverage check: any submitted hash that didn't see the
				// current blockID is a postcondition violation.
				for _, h := range submittedHashes {
					if !covered[*h] {
						logger.Warnf("[UpdateTxMinedStatus][%s] coverage gap for tx %s blockID %d after SetMinedMulti",
							block.Hash().String(), h.String(), blockID)
						coverageGapCount.Add(1)
					}
				}
			}

			skip := withoutRecord[subtreeIdx]

			for idx := 0; idx < len(subtree.Nodes); idx++ {
				if subtree.Nodes[idx].Hash.IsEqual(subtreepkg.CoinbasePlaceholderHash) {
					if subtreeIdx != 0 || idx != 0 {
						logger.Warnf("[UpdateTxMinedStatus][%s] bad coinbase placeholder position within block - subtree #%d, node #%d - ignoring", block.Hash().String(), subtreeIdx, idx)
					}

					continue
				}

				// A transaction stored without a record has nothing to mark.
				if skip == nil || !skip.Contains(uint64(idx)) { //nolint:gosec // idx is never negative
					hashes = append(hashes, &subtree.Nodes[idx].Hash)
				}

				if idx > 0 && idx%maxMinedBatchSize == 0 && len(hashes) > 0 {
					batchNr := idx / maxMinedBatchSize
					batchTotal := len(subtree.Nodes) / maxMinedBatchSize

					logger.Debugf("[UpdateTxMinedStatus][%s][%s] for %d hashes, batch %d of %d", block.String(), block.Subtrees[subtreeIdx].String(), len(hashes), batchNr, batchTotal)

					// Check if context is canceled before attempting
					select {
					case <-gCtx.Done():
						return errors.NewProcessingError("[UpdateTxMinedStatus][%s] context canceled during retry", block.Hash().String(), gCtx.Err())
					default:
					}

					blockIDsMap, err := txMetaStore.SetMinedMulti(gCtx, hashes, minedBlockInfo)
					if err != nil {
						// Log error, increment counter, and continue processing all transactions
						logger.Warnf("[UpdateTxMinedStatus][%s] error setting mined tx for batch %d/%d: %v", block.Hash().String(), batchNr, batchTotal, err)
						setMinedErrorCount.Add(1)

						if hasDataFlag(err, utxo.SetMinedCleanupIncompleteKey) {
							cleanupIncomplete.Store(true)
						}
					} else {
						checkBatchResults(hashes, blockIDsMap)
					}

					hashes = hashes[:0] // reuse the slice, just reset length
				}
			}

			if len(hashes) > 0 {
				// Check if context is canceled before attempting
				select {
				case <-gCtx.Done():
					return errors.NewProcessingError("[UpdateTxMinedStatus][%s] context canceled during remainder SetMinedMulti", block.Hash().String(), gCtx.Err())
				default:
				}

				logger.Debugf("[UpdateTxMinedStatus][%s][%s] for %d remainder hashes", block.String(), block.Subtrees[subtreeIdx].String(), len(hashes))

				blockIDsMap, err := txMetaStore.SetMinedMulti(gCtx, hashes, minedBlockInfo)
				if err != nil {
					// Log error, increment counter, and continue processing all transactions
					logger.Warnf("[UpdateTxMinedStatus][%s] error setting mined tx for remainder batch: %v", block.Hash().String(), err)
					setMinedErrorCount.Add(1)

					if hasDataFlag(err, utxo.SetMinedCleanupIncompleteKey) {
						cleanupIncomplete.Store(true)
					}
				} else {
					checkBatchResults(hashes, blockIDsMap)
				}
			}

			// Merge local old block IDs into shared slice with single lock operation
			if len(localOldBlockIDs) > 0 {
				oldBlockIDsMu.Lock()
				oldBlockIDs = append(oldBlockIDs, localOldBlockIDs...)
				oldBlockIDsMu.Unlock()
			}

			return nil
		})
	}

	if err = g.Wait(); err != nil {
		return errors.NewProcessingError("[UpdateTxMinedStatus][%s] error updating tx mined status", block.Hash().String(), err)
	}

	// Phase 2 (Slow Path): Check collected old block IDs via blockchain service
	// Check if any old block IDs are ancestors of the current block being processed.
	// This handles both main chain blocks and fork blocks correctly by checking
	// against the block's own ancestor chain rather than the main chain.
	if len(oldBlockIDs) > 0 && blockchainClient == nil && !unsetMined {
		logger.Warnf("[UpdateTxMinedStatus][%s] %d old block IDs need slow-path checking but blockchainClient is nil - double-spend detection may be incomplete", block.Hash().String(), len(oldBlockIDs))
	}
	if len(oldBlockIDs) > 0 && blockchainClient != nil && !unsetMined {
		logger.Debugf("[UpdateTxMinedStatus][%s] checking %d old block IDs via blockchain service (slow path)", block.Hash().String(), len(oldBlockIDs))

		// Deduplicate block IDs
		uniqueOldBlockIDs := make(map[uint32]bool, len(oldBlockIDs))
		for _, bID := range oldBlockIDs {
			uniqueOldBlockIDs[bID] = true
		}

		// Convert to slice
		oldBlockIDsSlice := make([]uint32, 0, len(uniqueOldBlockIDs))
		for bID := range uniqueOldBlockIDs {
			oldBlockIDsSlice = append(oldBlockIDsSlice, bID)
		}

		// Query blockchain: returns true if ANY block ID is an ancestor of the current block
		// This correctly handles fork blocks by checking against the fork's ancestor chain
		isAncestor, err := blockchainClient.CheckBlockIsAncestorOfBlock(ctx, oldBlockIDsSlice, block.Hash())
		if err != nil {
			return errors.NewProcessingError("[UpdateTxMinedStatus][%s] failed to check old block IDs against blockchain: %v (queried %d unique IDs)", block.Hash().String(), err, len(oldBlockIDsSlice))
		}

		if isAncestor {
			logger.Warnf("[UpdateTxMinedStatus][%s] block contains a transaction already on our chain, found among %d unique old block IDs (slow path)", block.Hash().String(), len(oldBlockIDsSlice))

			return errors.NewBlockInvalidError("[UpdateTxMinedStatus][%s] block contains a transaction already on our chain (slow path)", block.Hash().String())
		}

		logger.Debugf("[UpdateTxMinedStatus][%s] slow path check passed - %d old block IDs not ancestors of this block", block.Hash().String(), len(oldBlockIDsSlice))
	}

	// Check if there were any SetMinedMulti errors or coverage gaps. We track these
	// separately so operators can distinguish a store I/O failure from a postcondition
	// violation (the store returned nil error but didn't durably tag every submitted tx).
	//
	// Both paths return the error. On the unset path (reverting an invalid block) a
	// swallowed failure let the caller set mined_set, so the block was never revisited
	// and its transactions kept the stale tag. Unset is idempotent and a missing tx is a
	// no-op in the store, so an error here is a real store fault and a retry can clear it.
	// Until one does, the block stays at mined_set=false and block assembly's
	// WaitForPendingBlocks holds its Start, Reset and reorg, exactly as it already does for
	// a valid block whose update fails. That is deliberate: reverting the tag is what marks
	// a tx unmined again, so block assembly carrying on would reload without those txs.
	// covGaps is always zero on the unset path: checkBatchResults skips it.
	ioErrs := setMinedErrorCount.Load()
	covGaps := coverageGapCount.Load()

	var writeErr *errors.Error

	switch {
	case ioErrs > 0 && covGaps > 0:
		writeErr = errors.NewProcessingError("[UpdateTxMinedStatus][%s] failed to set mined status for %d batches and %d coverage gap(s) detected", block.Hash().String(), ioErrs, covGaps)
	case ioErrs > 0:
		writeErr = errors.NewProcessingError("[UpdateTxMinedStatus][%s] failed to set mined status for %d batches", block.Hash().String(), ioErrs)
	case covGaps > 0:
		writeErr = errors.NewProcessingError("[UpdateTxMinedStatus][%s] failed to set mined status: %d coverage gap(s) from SetMinedMulti", block.Hash().String(), covGaps)
	}

	if writeErr != nil {
		if blockInvalidError == nil && !unsetMined && !cleanupIncomplete.Load() && len(chainBlockIDsMap) > 0 && (len(oldBlockIDs) == 0 || blockchainClient != nil) {
			writeErr.SetData(MinedWriteIncompleteKey, true)
		}

		return writeErr
	}

	// if the block was found to be invalid, return that error
	if blockInvalidError != nil {
		return blockInvalidError
	}

	return nil
}
