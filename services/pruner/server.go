// Package pruner provides the Pruner Service which handles periodic pruning of unmined transaction
// parents and delete-at-height (DAH) records in the UTXO store.
//
// Trigger mechanism (event-driven):
// The pruning trigger mode is controlled by pruner_block_trigger setting:
//   - "OnBlockPersisted" (default): Pruning triggers on BlockPersisted notifications from block persister.
//     If block persister is not running, automatically falls back to Block notifications.
//   - "OnBlockMined": Pruning triggers on Block notifications after block has mined_set=true,
//     regardless of block persister status.
//
// Pruner operations only execute when safe to do so (i.e., when block assembly is in "running"
// state and not performing reorgs or resets).
package pruner

import (
	"context"
	"encoding/binary"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/pruner/pruner_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/health"
	"github.com/ordishs/gocore"
	"google.golang.org/grpc"
)

// pruneSignal carries the block height and hash to prune up to.
type pruneSignal struct {
	blockHeight uint32
	blockHash   chainhash.Hash
}

// BlobDeletionObserver is an optional callback interface for testing.
// It allows tests to be notified when blob deletion processing completes.
type BlobDeletionObserver interface {
	OnBlobDeletionComplete(height uint32, successCount, failCount int64)
}

// Server implements the Pruner service which handles periodic pruner operations
// for the UTXO store. It uses event-driven triggers: BlockPersisted notifications (primary)
// and Block notifications with mined_set wait (fallback when persister not running or forced via setting).
type Server struct {
	pruner_api.UnsafePrunerAPIServer

	// Dependencies (injected via constructor)
	ctx                 context.Context
	logger              ulogger.Logger
	settings            *settings.Settings
	utxoStore           utxo.Store
	blockchainClient    blockchain.ClientI
	blockAssemblyClient blockassembly.ClientI

	// Internal state
	prunerService       pruner.Service
	lastProcessedHeight atomic.Uint32
	lastPersistedHeight atomic.Uint32
	pruneNotify         chan pruneSignal
	stats               *gocore.Stat

	// Catchup-guard visibility: name of the last non-RUNNING FSM state the
	// skipDuringCatchup guard saw and when it was last warned about. Read and
	// written only by the processing loop.
	lastGuardStateName string
	lastGuardWarnedAt  time.Time

	// Blob deletion
	blobStores           map[storetypes.BlobStoreType]blob.Store
	blobNotify           chan pruneSignal
	blobDeletionObserver BlobDeletionObserver
	// blobDeletionObserverMu guards blobDeletionObserver, which a test sets while the worker runs.
	blobDeletionObserverMu sync.Mutex

	// The stamp worker. stamper is nil for a store that does not stamp, and then no worker
	// runs. stampNotify holds one signal, the latest. stampRetry is the retry timer's
	// interval, a constant in production and short in tests.
	stamper     pruner.Stamper
	stampNotify chan pruneSignal
	stampRetry  time.Duration

	// The creating sweep's retry list: records it rolled forward whose hand-off to block
	// assembly did not complete. handOffDelay and handOffLimit are zero in production, which
	// means the defaults in creating_sweep.go.
	handOffMu    sync.Mutex
	handOffs     []handOff
	handOffDelay time.Duration
	handOffLimit int

	// What the creating sweep has seen of the parents that block a record, for
	// pruner_creatingTxSweepBlockedAgeBlocks: the height of the pass that first saw a parent locked,
	// and of the last pass that saw it so. Read and written only by the sweep, which runs on the
	// processing loop. It is lost on restart, which starts every parent again as not yet seen.
	// blockedParentLimit is zero in production, which means the default in creating_sweep.go.
	blockedParents         map[chainhash.Hash]blockedSince
	blockedParentLimit     int
	blockedParentsFullSeen uint32

	// creatingWin is the creating sweep's window, list and band at utxostore_laneMigration=lanes
	// (creating_window.go). Read and written only by the sweep.
	creatingWin creatingWindow

	// lowestNotified is the lowest block height the pruner was told of since the start, skipped or
	// replaced or not, written as signals are queued; the creating sweep's first window reaches back
	// from it.
	lowestNotified atomic.Uint32

	// The lane floor worker. laneFloorNotify holds one signal, the latest. laneFloorsAnchor is the
	// anchor height it last wrote floors at, read and written only by the worker.
	laneFloorNotify   chan pruneSignal
	laneFloorsWritten bool
	laneFloorsAnchor  uint32
	// laneFloorsAsked says a run asked about every lane with no floor and no run has failed since;
	// laneFloorsAskedAt is the late-rows count the last run read. Worker-owned.
	laneFloorsAsked   bool
	laneFloorsAskedAt uint64
	// laneErasDone is, by era height, where the era floors were last found stored (lane_floors.go).
	// Worker-owned.
	laneErasDone map[uint32]laneEraDone
}

// New creates a new Pruner server instance with the provided dependencies.
// This function initializes the server but does not start any background processes.
// Call Init() and then Start() to begin operation.
func New(
	ctx context.Context,
	logger ulogger.Logger,
	tSettings *settings.Settings,
	utxoStore utxo.Store,
	blockchainClient blockchain.ClientI,
	blockAssemblyClient blockassembly.ClientI,
) *Server {
	return &Server{
		ctx:                 ctx,
		logger:              logger,
		settings:            tSettings,
		utxoStore:           utxoStore,
		blockchainClient:    blockchainClient,
		blockAssemblyClient: blockAssemblyClient,
		blobStores:          make(map[storetypes.BlobStoreType]blob.Store),
		pruneNotify:         make(chan pruneSignal, 1),
		blobNotify:          make(chan pruneSignal, 1),
		stampNotify:         make(chan pruneSignal, 1),
		laneFloorNotify:     make(chan pruneSignal, 1),
		stampRetry:          stampRetryInterval,
		stats:               gocore.NewStat("pruner"),
	}
}

// Init initializes the pruner service. This is called before Start() and is responsible
// for setting up the pruner service provider from the UTXO store and subscribing to
// block persisted notifications for coordination with the block persister service.
func (s *Server) Init(ctx context.Context) error {
	s.ctx = ctx

	// Initialize metrics
	initPrometheusMetrics()

	// Initialize pruner service from UTXO store
	// utxo.As looks through wrappers such as the logging store, which would
	// otherwise hide the wrapped store's pruner.
	prunerProvider, ok := utxo.As[pruner.PrunerServiceProvider](s.utxoStore)
	if !ok {
		return errors.NewServiceError("UTXO store does not provide pruner service")
	}

	var err error
	s.prunerService, err = prunerProvider.GetPrunerService()
	if err != nil {
		return errors.NewServiceError("failed to get pruner service", err)
	}
	if s.prunerService == nil {
		return errors.NewServiceError("pruner service not available from UTXO store")
	}

	// At lanes utxoset drops its tx_below partitions by the stored lane floors. It is given them
	// here, before Start runs the prune worker.
	if consumer, ok := utxo.As[pruner.LaneFloorConsumer](s.utxoStore); ok && s.blockchainClient != nil {
		consumer.SetLaneFloorSource(newBoundedFloorClient(s.blockchainClient))
	}

	// The stamp worker, for a store whose UTXOs get their block from a deep pass.
	s.stamper = s.findStamper()
	if s.stamper != nil && s.settings.Pruner.SkipDuringCatchup {
		s.logger.Errorf("[pruner] pruner_skipDuringCatchup is true on a store that stamps: the stamp, and with it every tx_mined partition drop, will stall for the whole catch-up")
	}

	// Validate block trigger mode
	blockTrigger := s.settings.Pruner.BlockTrigger
	if blockTrigger != settings.PrunerBlockTriggerOnBlockPersisted && blockTrigger != settings.PrunerBlockTriggerOnBlockMined {
		return errors.NewConfigurationError("pruner_block_trigger must be either '%s' or '%s' (got '%s')",
			settings.PrunerBlockTriggerOnBlockPersisted, settings.PrunerBlockTriggerOnBlockMined, blockTrigger)
	}

	// Blob deletion is now managed by blockchain service - no local DB needed

	// Announce the trigger mode the service will act on. The service subscribes
	// and reports healthy in either mode, and in OnBlockPersisted mode with no
	// Block Persister deployed it then waits forever for a notification that no
	// process will send - "pruning never happened" used to be discovered as disk
	// growth. Named here - Init runs before any FSM wait - the silent
	// configuration is visible early in every start-up. Prune passes themselves
	// are already countable via the prunerDuration histogram, so an operator can
	// alarm on a pass count that never leaves zero.
	if blockTrigger == settings.PrunerBlockTriggerOnBlockPersisted {
		s.logger.Infof("[pruner] trigger mode OnBlockPersisted: pruning waits for BlockPersisted notifications - if the Block Persister is not deployed nothing will ever prune; see pruner_block_trigger's recommendation for the persister-less mode")
	} else {
		s.logger.Infof("[pruner] trigger mode OnBlockMined: pruning triggers on mined blocks, no Block Persister required")
	}

	// Subscribe to blockchain notifications for event-driven pruning.
	// The pruner_block_trigger setting controls which notification type is used:
	// - OnBlockPersisted mode: uses BlockPersisted notifications (block persister is running)
	// - OnBlockMined mode: uses Block notifications and waits for mined_set=true (no persister)
	subscriptionCh, err := s.blockchainClient.Subscribe(ctx, blockchain.SubscriberPruner)
	if err != nil {
		return errors.NewServiceError("failed to subscribe to blockchain notifications", err)
	}

	// Start a goroutine to handle blockchain notifications
	go func() {
		for notification := range subscriptionCh {
			if notification == nil {
				continue
			}

			switch notification.Type {
			case model.NotificationType_BlockPersisted:
				// Skip BlockPersisted notifications if using OnBlockMined trigger mode
				if s.settings.Pruner.BlockTrigger == settings.PrunerBlockTriggerOnBlockMined {
					s.logger.Debugf("Ignoring BlockPersisted notification (pruner_block_trigger=%s)", s.settings.Pruner.BlockTrigger)
					continue
				}

				// Track persisted height for coordination with block persister
				if notification.Metadata != nil && notification.Metadata.Metadata != nil {
					if heightStr, ok := notification.Metadata.Metadata["height"]; ok {
						if parsedHeight, err := strconv.ParseUint(heightStr, 10, 32); err == nil {
							height := uint32(parsedHeight)
							oldHeight := s.lastPersistedHeight.Swap(height)

							// Log at INFO level when Block Persister first becomes active (transition from 0)
							if oldHeight == 0 && height > 0 {
								s.logger.Infof("[pruner] block persister is now active (persisted height: %d)", height)
							} else {
								s.logger.Debugf("[pruner] updated persisted height to %d", height)
							}

							// Send signal to wake worker with latest height
							if height > s.lastProcessedHeight.Load() {
								blockHash, err := chainhash.NewHash(notification.Hash)
								if err != nil {
									s.logger.Warnf("Failed to parse block hash from BlockPersisted notification: %v", err)
									continue
								}

								sig := pruneSignal{blockHeight: height, blockHash: *blockHash}

								s.logger.Infof("[pruner][%s:%d] notified from BlockPersisted notification", blockHash.String(), height)

								s.replacePruneSignal(sig)
							}
						}
					}
				}

			case model.NotificationType_Block:
				// Skip if using OnBlockPersisted trigger mode
				if s.settings.Pruner.BlockTrigger == settings.PrunerBlockTriggerOnBlockPersisted {
					s.logger.Debugf("Block notification received but pruner configured for BlockPersisted trigger")
					continue
				}

				// Extract block hash (required for mined_set wait in processor)
				if notification.Hash == nil {
					s.logger.Debugf("Block notification missing hash, skipping")
					continue
				}

				blockHash, err := chainhash.NewHash(notification.Hash)
				if err != nil {
					s.logger.Debugf("Failed to parse block hash from notification: %v", err)
					continue
				}

				// Get height from blockchain client using the block hash
				// This is the authoritative source and avoids race conditions with Block Assembly state updates
				header, meta, err := s.blockchainClient.GetBlockHeader(ctx, blockHash)
				if err != nil {
					s.logger.Debugf("Failed to get block header for Block notification hash %s: %v", blockHash, err)
					continue
				}
				if header == nil || meta == nil {
					s.logger.Debugf("Block notification for hash %s has no header/meta", blockHash)
					continue
				}
				height := meta.Height

				// Send signal to wake worker - processor will wait for mined_set if block assembly is running
				if height > s.lastProcessedHeight.Load() {
					sig := pruneSignal{blockHeight: height, blockHash: *blockHash}

					s.logger.Infof("[pruner][%s:%d] notified from Block notification", blockHash.String(), height)

					s.replacePruneSignal(sig)
				}
			}
		}
	}()

	// Read initial persisted height from blockchain state
	if state, err := s.blockchainClient.GetState(ctx, "BlockPersisterHeight"); err == nil && len(state) >= 4 {
		height := binary.LittleEndian.Uint32(state)
		s.lastPersistedHeight.Store(height)
		s.logger.Infof("Loaded initial block persister height: %d", height)
	}

	return nil
}

// Start begins the pruner service operation. It starts the pruner processor goroutine,
// then starts the gRPC server. Pruning is triggered by BlockPersisted and Block notifications.
// This function blocks until the server shuts down or encounters an error.
func (s *Server) Start(ctx context.Context, readyCh chan<- struct{}) error {
	var closeOnce sync.Once
	defer closeOnce.Do(func() { close(readyCh) })

	// Wait for blockchain FSM to be ready
	err := s.blockchainClient.WaitUntilFSMTransitionFromIdleState(ctx)
	if err != nil {
		if errors.IsContextError(err) {
			s.logger.Infof("[Pruner Service] Shutting down during FSM wait")
			return err
		}
		s.logger.Errorf("[Pruner Service] Failed to wait for FSM transition from IDLE state: %s", err)
		return err
	}

	// Start the pruner service (Aerospike or SQL)
	if s.prunerService != nil {
		s.prunerService.Start(ctx)
	}

	// Start pruner processor goroutine
	go s.prunerProcessor(ctx)

	// Trigger initial pruning if there's work to do
	// This ensures the pruner starts working immediately on startup
	// rather than waiting for the next block notification
	go s.triggerInitialPruning(ctx)

	// Start blob deletion worker
	go s.blobDeletionWorker()

	// Start the stamp worker, beside the pruner processor and never in front of it
	if s.stamper != nil {
		go s.stampWorker(ctx)
	}

	// And the lane floor worker, the same way
	s.startLaneFloorWorker(ctx)

	// Start blob deletion metrics updater
	go s.updateBlobDeletionMetrics()

	// Note: Polling worker not needed - pruning is triggered by:
	// 1. BlockPersisted notifications (when block persister is running)
	// 2. Block notifications with mined_set wait (when persister not running)

	// Start gRPC server (BLOCKING - must be last)
	if err := util.StartGRPCServer(ctx, s.logger, s.settings, "pruner",
		s.settings.Pruner.GRPCListenAddress,
		func(server *grpc.Server) {
			pruner_api.RegisterPrunerAPIServer(server, s)
			closeOnce.Do(func() { close(readyCh) })
		}, nil); err != nil {
		return err
	}

	return nil
}

// triggerInitialPruning sends an initial pruning signal on startup if there's work to do.
func (s *Server) triggerInitialPruning(ctx context.Context) {
	var currentHeight uint32
	var blockHash chainhash.Hash

	blockTrigger := s.settings.Pruner.BlockTrigger

	switch blockTrigger {
	case settings.PrunerBlockTriggerOnBlockPersisted:
		currentHeight = s.lastPersistedHeight.Load()
		// Look up the actual block hash for the persisted height using headers only.
		// GetBlockHeadersByHeight walks the main chain (highest chainwork), so this
		// remains fork-safe while avoiding full block reconstruction/transfer when
		// only the hash is needed for the initial pruning signal.
		// Retries with backoff to handle transient blockchain-client unavailability
		// during startup, since in OnBlockPersisted mode there may be no subsequent
		// notification to trigger pruning if this fails.
		if currentHeight > 0 {
			const (
				maxHeaderLookupAttempts = 3
				headerLookupBackoff     = 500 * time.Millisecond
			)

			for attempt := 1; attempt <= maxHeaderLookupAttempts; attempt++ {
				headers, _, err := s.blockchainClient.GetBlockHeadersByHeight(ctx, currentHeight, currentHeight)
				if err == nil && len(headers) > 0 && headers[0] != nil {
					blockHash = *headers[0].Hash()
					break
				}

				if err != nil {
					s.logger.Warnf("[pruner] failed to get block header at persisted height %d for initial pruning (attempt %d/%d): %v", currentHeight, attempt, maxHeaderLookupAttempts, err)
				} else if len(headers) == 0 {
					s.logger.Warnf("[pruner] failed to get block header at persisted height %d for initial pruning (attempt %d/%d): header not found", currentHeight, attempt, maxHeaderLookupAttempts)
				} else {
					s.logger.Warnf("[pruner] failed to get block header at persisted height %d for initial pruning (attempt %d/%d): header was nil", currentHeight, attempt, maxHeaderLookupAttempts)
				}

				if attempt == maxHeaderLookupAttempts {
					return
				}

				timer := time.NewTimer(headerLookupBackoff)
				select {
				case <-timer.C:
				case <-ctx.Done():
					if !timer.Stop() {
						<-timer.C
					}
					return
				}
			}
		}
	case settings.PrunerBlockTriggerOnBlockMined:
		tipHeader, tipMeta, err := s.blockchainClient.GetBestBlockHeader(ctx)
		if err != nil || tipHeader == nil || tipMeta == nil {
			s.logger.Warnf("[pruner] failed to get best block header for initial pruning: %v", err)
			return
		}
		currentHeight = tipMeta.Height
		blockHash = *tipHeader.Hash()
	}

	if currentHeight == 0 {
		s.logger.Infof("[pruner] no initial pruning needed (current height: 0)")
		return
	}

	if currentHeight <= s.lastProcessedHeight.Load() {
		s.logger.Debugf("[pruner] no initial pruning needed (current height: %d, last processed: %d)", currentHeight, s.lastProcessedHeight.Load())
		return
	}

	sig := pruneSignal{blockHeight: currentHeight, blockHash: blockHash}
	s.noteNotified(currentHeight)

	select {
	case s.pruneNotify <- sig:
		s.logger.Infof("[pruner][%s:%d] triggered initial pruning on startup (mode: %s)", blockHash.String(), currentHeight, blockTrigger)
	case <-time.After(5 * time.Second):
		s.logger.Warnf("[pruner] failed to queue initial pruning request (timeout)")
	case <-ctx.Done():
	}
}

// replacePruneSignal queues sig in place of any signal still waiting, so the processor takes the
// latest height. It first notes the height, so a signal it replaces still counts for the creating
// sweep's first window (creating_window.go).
func (s *Server) replacePruneSignal(sig pruneSignal) {
	s.noteNotified(sig.blockHeight)

	select {
	case <-s.pruneNotify:
	default:
	}
	s.pruneNotify <- sig
}

// noteNotified keeps the lowest block height the pruner was told of since the start, whether or not
// a pass ran for it.
func (s *Server) noteNotified(height uint32) {
	for {
		low := s.lowestNotified.Load()
		if (low != 0 && low <= height) || s.lowestNotified.CompareAndSwap(low, height) {
			return
		}
	}
}

// Stop gracefully shuts down the pruner service. Context cancellation will stop
// the polling worker and pruner processor goroutines.
func (s *Server) Stop(ctx context.Context) error {
	// Stop the pruner service if it has a Stop method
	if s.prunerService != nil {
		// Check if the pruner service implements Stop
		// Aerospike has Stop, SQL doesn't
		type stopper interface {
			Stop(ctx context.Context) error
		}
		if stoppable, ok := s.prunerService.(stopper); ok {
			if err := stoppable.Stop(ctx); err != nil {
				s.logger.Errorf("Error stopping pruner service: %v", err)
			}
		}
	}

	// Context cancellation will stop goroutines
	s.logger.Infof("Pruner service stopped")
	return nil
}

// Health implements the health check for the pruner service. When checkLiveness is true,
// it only checks if the service process is running. When false, it checks all dependencies
// including gRPC server, block assembly client, blockchain client, and UTXO store.
func (s *Server) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	if checkLiveness {
		// LIVENESS: Is the service process running?
		return http.StatusOK, "OK", nil
	}

	// READINESS: Can the service handle requests?
	checks := make([]health.Check, 0, 5)

	// Check gRPC server is listening
	if s.settings.Pruner.GRPCListenAddress != "" {
		checks = append(checks, health.Check{
			Name: "gRPC Server",
			Check: health.CheckGRPCServerWithSettings(s.settings.Pruner.GRPCListenAddress, s.settings, func(ctx context.Context, conn *grpc.ClientConn) error {
				// Simple connection check - if we can create a client, server is up
				return nil
			}),
		})
	}

	// Check block assembly client
	if s.blockAssemblyClient != nil {
		checks = append(checks, health.Check{
			Name:  "BlockAssemblyClient",
			Check: s.blockAssemblyClient.Health,
		})
	}

	// Check blockchain client
	if s.blockchainClient != nil {
		checks = append(checks, health.Check{
			Name:  "BlockchainClient",
			Check: s.blockchainClient.Health,
		})
		checks = append(checks, health.Check{
			Name:  "FSM",
			Check: blockchain.CheckFSM(s.blockchainClient),
		})
	}

	// Check UTXO store
	if s.utxoStore != nil {
		checks = append(checks, health.Check{
			Name:  "UTXOStore",
			Check: s.utxoStore.Health,
		})
	}

	return health.CheckAll(ctx, checkLiveness, checks)
}

// HealthGRPC implements the gRPC health check endpoint.
func (s *Server) HealthGRPC(ctx context.Context, _ *pruner_api.EmptyMessage) (*pruner_api.HealthResponse, error) {
	// Add context value to prevent circular dependency when checking gRPC server
	ctx = context.WithValue(ctx, "skip-grpc-self-check", true)

	status, details, err := s.Health(ctx, false)

	return &pruner_api.HealthResponse{
		Ok:      status == http.StatusOK,
		Details: details,
	}, errors.WrapGRPC(err)
}

// SetBlobDeletionObserver sets an optional observer for blob deletion completion events.
// This is primarily used for testing to synchronize test execution with deletion processing.
func (s *Server) SetBlobDeletionObserver(observer BlobDeletionObserver) {
	s.blobDeletionObserverMu.Lock()
	defer s.blobDeletionObserverMu.Unlock()

	s.blobDeletionObserver = observer
}
