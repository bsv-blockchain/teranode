package daemon

import (
	"context"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation"
	"github.com/bsv-blockchain/teranode/services/p2p"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/metered"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/kafka"
	"github.com/bsv-blockchain/teranode/util/lane"
)

const msgCreateBlockHeightTrackerCh = "could not create block height tracker channel"

type Stores struct {
	mainBlockPersisterStore     blob.Store
	mainBlockStore              blob.Store
	mainBlockValidationClient   blockvalidation.Interface
	mainBlockAssemblyClient     blockassembly.ClientI
	mainP2PClient               p2p.ClientI
	mainSubtreeStore            blob.Store
	mainBlockchainStore         blockchainstore.Store
	mainSubtreeValidationClient subtreevalidation.Interface
	mainTempStore               blob.Store
	mainTxStore                 blob.Store
	mainUtxoStore               utxostore.Store
	mainValidatorClient         validator.Interface
	mainBlobDeletionScheduler   options.BlobDeletionScheduler
	mainPeerRegistryClient      blockchain.PeerRegistryClientI
	// peerRegistryClientOnce guards the singleton init in
	// GetPeerRegistryClient against concurrent first-callers. The other
	// singleton getters in this file have the same race shape; addressing
	// them is out of scope for this PR.
	peerRegistryClientOnce sync.Once
	peerRegistryClientErr  error

	// wrappers wrap each store as it is built; set with WithStoreWrappers.
	wrappers StoreWrappers
	// rawUtxoStore and rawBlockchainStore are the stores before wrapping, so
	// the test daemon's Crash can reach their database handles.
	rawUtxoStore             utxostore.Store
	creatingConflictProducer kafka.KafkaAsyncProducerI
	rawBlockchainStore       blockchainstore.Store

	// blockchainInProcess is set when this process runs the blockchain service, so its lane lease
	// goes to the blockchain store directly (laneLeaseSource).
	blockchainInProcess bool

	// skipLaneLease is set for a process that runs no service creating records (createsRecords):
	// its UTXO store gets no lane position source, so it takes no lease and its creates fail.
	skipLaneLease bool

	// skipLaneStrict is set for a process that reads no lane input (laneStrictWanted): it does not
	// ask whether lane input is strict, so it never does.
	skipLaneStrict bool

	// constructedClients retains every gRPC client the daemon constructs
	// (both daemonStores singletons and the fresh-per-construction clients
	// otherwise discarded into locals) so daemon.closeClients can close each
	// exactly once on shutdown. The daemon is the sole owner; receiving
	// services borrow these clients and must not close them.
	constructedClients   []clientCloser
	constructedClientsMu sync.Mutex
}

// retainClient records a daemon-constructed client for shutdown close. It
// type-asserts to clientCloser, so callers can pass any client interface value;
// clients without a Close() error method (e.g. in-process locals) are ignored.
// Each constructed instance must be retained exactly once.
func (d *Stores) retainClient(client any) {
	cc, ok := client.(clientCloser)
	if !ok {
		return
	}

	d.constructedClientsMu.Lock()
	d.constructedClients = append(d.constructedClients, cc)
	d.constructedClientsMu.Unlock()
}

// GetUtxoStore returns the main UTXO store instance. If the store hasn't been initialized yet,
// it creates a new one using the provided settings. This function ensures only one instance
// of the UTXO store exists by maintaining a singleton pattern.
func (d *Stores) GetUtxoStore(ctx context.Context, logger ulogger.Logger,
	appSettings *settings.Settings) (utxostore.Store, error) {
	if d.mainUtxoStore != nil {
		return d.mainUtxoStore, nil
	}

	// A step this build does not implement, or an unknown one, fails before the store opens: at a
	// stamping step utxoset adds its lane column at open, which a refused step must not do.
	if err := settings.CheckLaneMigration(appSettings.UtxoStore.LaneMigration); err != nil {
		return nil, err
	}

	if err := appSettings.CheckLaneCap(); err != nil {
		return nil, err
	}

	store, err := newMainUtxoStore(ctx, logger, appSettings)
	if err != nil {
		return nil, err
	}

	// A process that reads lane input decides whether it is strict, including one that creates no
	// records and so takes no lane lease, such as legacy with a remote validator. At off, a process
	// that creates records checks the conversion is not complete.
	if (appSettings.UtxoStore.LaneMigration.Stamps() && !d.skipLaneStrict) ||
		(appSettings.UtxoStore.LaneMigration == settings.LaneMigrationOff && !d.skipLaneLease) {
		if err := d.decideLaneStrict(ctx, logger, appSettings, store); err != nil {
			if closeErr := store.Close(ctx); closeErr != nil {
				logger.Warnf("[lane] could not close the UTXO store after failing to decide strict lane input: %v", closeErr)
			}

			return nil, err
		}
	}

	// Lane positions go to the real store, before any test wrapper, so the allocator is found on it.
	if appSettings.UtxoStore.LaneMigration.Stamps() && !d.skipLaneLease {
		if err := d.giveLanePositions(ctx, logger, appSettings, store); err != nil {
			// The singleton stays unset, so a retry starts clean, and the store just opened is not leaked.
			if closeErr := store.Close(ctx); closeErr != nil {
				logger.Warnf("[lane] could not close the UTXO store after failing to give it lane positions: %v", closeErr)
			}

			return nil, err
		}
	}

	// Create-first recovery can run in any service using this shared store, including
	// pruner and mined-status workers that have no txmeta producer of their own.
	if aerospikeStore, ok := utxostore.As[*aerospike.Store](store); ok {
		producer, producerErr := getKafkaTxmetaEvictionAsyncProducer(ctx, logger, appSettings)
		if producerErr != nil {
			_ = store.Close(ctx)
			return nil, producerErr
		}
		if producer != nil {
			producer.Start(ctx, make(chan *kafka.Message, 10_000))
			aerospikeStore.SetCreatingConflictEvictor(subtreeprocessor.NewTxMetaEvictor(logger, producer).Evict)
			d.creatingConflictProducer = producer
		}
	}

	d.rawUtxoStore = store

	if d.wrappers.UtxoStore != nil {
		store = d.wrappers.UtxoStore(store)
	}

	d.mainUtxoStore = store

	return d.mainUtxoStore, nil
}

// laneFirstGrantWait bounds how long a process at utxostore_laneMigration shadow waits at start for
// its lane lease and first grant. A var so a test can shorten it.
var laneFirstGrantWait = time.Minute

// laneStrictReadWait bounds how long a process at utxostore_laneMigration shadow waits at start to
// learn whether the historical lane conversion has finished. A var so a test can shorten it.
var laneStrictReadWait = time.Minute

// newMainUtxoStore opens the process's UTXO store. A var so a test can open one without a
// blockchain service, which the factory's block height listener needs.
var newMainUtxoStore = func(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (utxostore.Store, error) {
	return utxofactory.NewStore(ctx, logger, appSettings, "main")
}

// laneLeaseSource returns what the allocator takes its lease from.
//
// In a process that runs the blockchain service, that is the blockchain store itself, through a
// local client with nothing to close. The daemon releases the lease when it closes its clients,
// after every service has stopped, so no create runs any more, and before it closes the stores. By
// then this process's blockchain service has stopped and its gRPC server with it, so a release sent
// over gRPC failed and the lease lapsed, and the next start took another lane at its first position.
// The store is still open, so this release goes out, and the next start continues the lane.
//
// Otherwise it is a blockchain client of its own, which the allocator closes after it releases its
// lease. The daemon closes the clients it retains in the order it built them, so a retained client
// would close before the release could go out, and the daemon's context ends before that, so the
// client is built on one shutdown does not cancel (see blockchain.NewLaneClient). A var so a test can
// answer without a blockchain service.
var laneLeaseSource = func(ctx context.Context, d *Stores, logger ulogger.Logger, appSettings *settings.Settings) (lane.LeaseSource, error) {
	if d.blockchainInProcess {
		store, err := d.GetBlockchainStore(ctx, logger, appSettings)
		if err != nil {
			return nil, err
		}

		return blockchain.NewLocalClient(logger, appSettings, store, nil, nil)
	}

	return blockchain.NewLaneClient(ctx, logger, appSettings)
}

// laneConversionFinished asks the blockchain store whether its newest historical lane conversion
// segment is complete: directly in a process that runs the blockchain service, otherwise over gRPC.
// A var so a test can answer without a blockchain service.
var laneConversionFinished = func(ctx context.Context, d *Stores, logger ulogger.Logger, appSettings *settings.Settings) (bool, error) {
	var finished bool

	err := withLaneConversionClient(ctx, d, logger, appSettings, func(readCtx context.Context, client blockchain.ClientI) error {
		var err error

		finished, err = client.LaneConversionFinished(readCtx)

		return err
	})

	return finished, err
}

// recordFreshLaneConversion asks the blockchain service to record the historical lane conversion
// complete for a node starting from nothing (blockchain.ClientI.RecordFreshLaneConversion), the same
// way laneConversionFinished reads the record. A var so a test can answer without a blockchain service.
var recordFreshLaneConversion = func(ctx context.Context, d *Stores, logger ulogger.Logger, appSettings *settings.Settings) error {
	return withLaneConversionClient(ctx, d, logger, appSettings, func(callCtx context.Context, client blockchain.ClientI) error {
		return client.RecordFreshLaneConversion(callCtx)
	})
}

// withLaneConversionClient calls ask with a blockchain client, bounded by laneStrictReadWait: a local
// client over the store in a process that runs the blockchain service, otherwise a one-shot client
// over gRPC, closed once ask returns.
func withLaneConversionClient(ctx context.Context, d *Stores, logger ulogger.Logger, appSettings *settings.Settings, ask func(context.Context, blockchain.ClientI) error) error {
	// The client answers this one question and is not used again, so connecting is bounded too.
	readCtx, cancel := context.WithTimeout(ctx, laneStrictReadWait)
	defer cancel()

	var (
		client blockchain.ClientI
		err    error
	)

	if d.blockchainInProcess {
		store, storeErr := d.GetBlockchainStore(ctx, logger, appSettings)
		if storeErr != nil {
			return storeErr
		}

		client, err = blockchain.NewLocalClient(logger, appSettings, store, nil, nil)
	} else {
		// A client of its own, closed once it has answered rather than retained until shutdown.
		// Its connect gives up after one attempt and blockchain_maxRetries retries, which can be
		// before the wait.
		client, err = newLaneStrictClient(readCtx, logger, appSettings)
		if err == nil {
			defer closeLaneStrictClient(logger, client)
		}
	}

	if err != nil {
		return err
	}

	return ask(readCtx, client)
}

// newLaneStrictClient connects the one-shot blockchain client laneConversionFinished asks. A var so
// a test can see the client closed.
var newLaneStrictClient = func(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (blockchain.ClientI, error) {
	return blockchain.NewClient(ctx, logger, appSettings, "lane-strict")
}

// closeLaneStrictClient closes the one-shot client, which also ends its subscription.
func closeLaneStrictClient(logger ulogger.Logger, client blockchain.ClientI) {
	closer, ok := client.(interface{ Close() error })
	if !ok {
		return
	}

	if err := closer.Close(); err != nil {
		logger.Warnf("[lane] could not close the blockchain client that read whether the historical lane conversion has finished: %v", err)
	}
}

// decideLaneStrict records on appSettings, before any service reads it, whether this process's lane
// input is strict (settings.UtxoStoreSettings.LaneStrict). At shadow that follows the conversion
// record; rows and lanes are strict whatever it says, and refuse to start until the newest
// conversion segment is complete, since their readers judge mined state from lane positions that
// only a completed conversion vouches for. A process that cannot read the record does not start,
// because guessing lenient would let input without positions through after conversion.
//
// A node starting from nothing at rows or lanes needs no conversion: every record it will hold is
// written with a position. So at rows and lanes, with no complete segment recorded, a process whose
// UTXO store (store) holds no record asks the blockchain service to record the conversion complete
// at genesis, which that service does only while it holds no block above genesis (startFromNothing).
//
// At off a process refuses to start while the newest segment is complete: it would create records
// without lane positions, and a later start at shadow would trust the completion over them. It waits
// for the record rather than start without it (readLaneConversionAtOff).
func (d *Stores) decideLaneStrict(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings, store utxostore.Store) error {
	step := appSettings.UtxoStore.LaneMigration

	switch step {
	case settings.LaneMigrationOff:
		finished, err := d.readLaneConversionAtOff(ctx, logger, appSettings)
		if err != nil {
			return err
		}

		if finished {
			return blockchain.OffAfterLaneConversionError("this process")
		}

		return nil

	case settings.LaneMigrationShadow, settings.LaneMigrationRows, settings.LaneMigrationLanes:
		finished, err := laneConversionFinished(ctx, d, logger, appSettings)
		if err != nil {
			return errors.NewServiceUnavailableError("[lane] cannot read whether the historical lane conversion has finished", err)
		}

		if step != settings.LaneMigrationShadow && !finished {
			reason, startErr := startFromNothing(ctx, d, logger, appSettings, store)
			if reason != "" || startErr != nil {
				// Another process starting from nothing may have recorded it since the first read, and
				// written records or blocks the probe then saw. A cancelled start does not ask again.
				again, againErr := false, ctx.Err()
				if againErr == nil {
					again, againErr = laneConversionFinished(ctx, d, logger, appSettings)
				}

				switch {
				case againErr == nil && again:
				case startErr != nil && !errors.Is(againErr, context.Canceled):
					return errors.NewServiceUnavailableError("[lane] cannot read whether the node is starting from nothing", startErr)
				case againErr != nil:
					return errors.NewServiceUnavailableError("[lane] cannot read whether the historical lane conversion has finished", againErr)
				default:
					return errors.NewConfigurationError("[lane] utxostore_laneMigration=%s needs the historical lane conversion complete, and its newest segment is not, or none is recorded, and the node is not starting from nothing (%s); stop every process and run teranode-cli convert-lane-history", step, reason)
				}
			}

			finished = true
		}

		appSettings.UtxoStore.SetLaneConversionFinished(finished)
	}

	logger.Infof("[lane] lane migration at %s: strict lane input %t", appSettings.UtxoStore.LaneMigration, appSettings.UtxoStore.LaneStrict())

	return nil
}

// startFromNothing records the historical lane conversion complete at genesis when the node is
// starting from nothing: the UTXO store proves it holds no record (utxostore.RecordlessProber), then
// the blockchain service records an empty segment at genesis, complete, only while it holds no block
// above genesis and no other segment. It returns "" and no error once that is recorded. It returns
// why not when the node is not starting from nothing, and an error when a store could not answer.
// The probe comes first: a process that dies after it, or after the record, finds the same on its
// next start, and the record is the same whichever process makes it.
func startFromNothing(ctx context.Context, d *Stores, logger ulogger.Logger, appSettings *settings.Settings, store utxostore.Store) (string, error) {
	prober, ok := utxostore.As[utxostore.RecordlessProber](store)
	if !ok {
		return "this UTXO store cannot show that it holds no record", nil
	}

	probeCtx, cancel := context.WithTimeout(ctx, laneStrictReadWait)
	defer cancel()

	empty, err := prober.HoldsNoRecords(probeCtx)
	if err != nil {
		return "", errors.NewStorageError("could not read whether the UTXO store holds a record", err)
	}

	if !empty {
		return "the UTXO store holds records", nil
	}

	if err = recordFreshLaneConversion(ctx, d, logger, appSettings); err != nil {
		var unsupported *blockchain.LaneConversionUnsupportedError
		if errors.Is(err, errors.ErrProcessing) || errors.As(err, &unsupported) {
			return "the UTXO store holds no record, and the blockchain store refused to record a start from nothing: " + err.Error(), nil
		}

		return "", err
	}

	logger.Infof("[lane] the UTXO store holds no record and the blockchain store only its genesis block, so the node starts from nothing: recorded the historical lane conversion complete at genesis")

	return "", nil
}

// laneConversionReadRetry is how long a process at off waits before reading the conversion record
// again. A var so a test can shorten it.
var laneConversionReadRetry = 2 * time.Second

// readLaneConversionAtOff reads whether the historical lane conversion has finished for a process at
// off, again every laneConversionReadRetry after any error until a read succeeds or ctx ends: the
// process needs that service to start anyway, and a store error may pass. A service too old to have
// the call answers that the conversion has not finished, since it predates it.
func (d *Stores) readLaneConversionAtOff(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (bool, error) {
	for attempt := 1; ; attempt++ {
		finished, err := laneConversionFinished(ctx, d, logger, appSettings)
		if err == nil {
			return finished, nil
		}

		var unsupported *blockchain.LaneConversionUnsupportedError
		if errors.As(err, &unsupported) {
			logger.Warnf("[lane] the blockchain service predates the historical lane conversion, so it has not run; starting at off: %v", err)
			return false, nil
		}

		logger.Warnf("[lane] could not read whether the historical lane conversion has finished (attempt %d); trying again in %s: %v", attempt, laneConversionReadRetry, err)

		select {
		case <-ctx.Done():
			return false, errors.NewServiceUnavailableError("[lane] stopped waiting to read whether the historical lane conversion has finished", err)
		case <-time.After(laneConversionReadRetry):
		}
	}
}

// giveLanePositions hands the process's one UTXO store its lane position source. Every service in
// the process creates records through that store, so that is one allocator and one lane lease per
// process, with no change at any call site. It waits for the lease and the first grant before the
// store goes to any service, so no create waits for them, and fails the start if they do not come
// within laneFirstGrantWait. A process that runs no service creating records (skipLaneLease) never
// gets here, so it holds no lane. A store that cannot write lane positions, such as null or pebble,
// makes startup fail at shadow.
func (d *Stores) giveLanePositions(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings,
	store utxostore.Store) error {
	taker, ok := utxostore.As[utxostore.LanePositionTaker](store)
	if !ok {
		return errors.NewConfigurationError("utxostore_laneMigration=%s requires a UTXO store that can write lane positions", appSettings.UtxoStore.LaneMigration)
	}

	if err := appSettings.BlockChain.CheckLaneLease(); err != nil {
		return err
	}

	source, err := laneLeaseSource(ctx, d, logger, appSettings)
	if err != nil {
		return err
	}

	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown-host"
	}

	holder := appSettings.ClientName + "@" + hostname

	logger.Infof("[lane] lane migration at %s: holder %s takes a lane lease", appSettings.UtxoStore.LaneMigration, holder)

	allocator := lane.NewAllocator(source, holder, lane.Timings{
		Renew: appSettings.BlockChain.LaneLeaseRenewInterval,
		Stop:  appSettings.BlockChain.LaneLeaseStopAfter,
	}, logger)

	if err = allocator.AwaitGrant(ctx, laneFirstGrantWait); err != nil {
		// Closing releases a lease the open took, and closes source.
		if closeErr := allocator.Close(); closeErr != nil {
			logger.Warnf("[lane] could not close the lane allocator after it got no first grant: %v", closeErr)
		}

		return err
	}

	// Retained so the daemon closes it, which releases the lease and then closes its client, if it
	// has one (laneLeaseSource).
	d.retainClient(allocator)
	taker.SetLanePositionSource(allocator)

	return nil
}

// GetSubtreeValidationClient returns the main subtree validation client instance. If the client
// hasn't been initialized yet, it creates a new one using the provided settings. This function
// ensures only one instance of the subtree validation client exists.
func (d *Stores) GetSubtreeValidationClient(ctx context.Context, logger ulogger.Logger,
	appSettings *settings.Settings) (subtreevalidation.Interface, error) {
	if d.mainSubtreeValidationClient != nil {
		return d.mainSubtreeValidationClient, nil
	}

	var err error

	d.mainSubtreeValidationClient, err = subtreevalidation.NewClient(ctx, logger, appSettings, "main_stores")
	if err == nil {
		d.retainClient(d.mainSubtreeValidationClient)
	}

	return d.mainSubtreeValidationClient, err
}

// GetBlockValidationClient returns the main block validation client instance. If the client
// hasn't been initialized yet, it creates a new one using the provided settings. This function
// ensures only one instance of the block validation client exists.
func (d *Stores) GetBlockValidationClient(ctx context.Context, logger ulogger.Logger,
	appSettings *settings.Settings) (blockvalidation.Interface, error) {
	if d.mainBlockValidationClient != nil {
		return d.mainBlockValidationClient, nil
	}

	var err error

	d.mainBlockValidationClient, err = blockvalidation.NewClient(ctx, logger, appSettings, "main_stores")
	if err == nil {
		d.retainClient(d.mainBlockValidationClient)
	}

	return d.mainBlockValidationClient, err
}

// GetP2PClient creates and returns a new P2P client instance. Unlike other store getters, this function
// always creates a new client instance to maintain source information. The source parameter
// identifies the origin or purpose of the client.
//
// Parameters:
//   - ctx: The context for managing the client's lifecycle.
//   - logger: The logger instance for logging client activities.
//   - appSettings: The application settings containing configuration details.
//
// Returns:
//   - p2p.ClientI: The newly created P2P client instance.
//   - error: An error object if the client creation fails; otherwise, nil.
func (d *Stores) GetP2PClient(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (p2p.ClientI, error) {
	if d.mainP2PClient != nil {
		return d.mainP2PClient, nil
	}

	p2pClient, err := p2p.NewClient(ctx, logger, appSettings)
	if err != nil {
		return nil, err
	}

	d.mainP2PClient = p2pClient
	d.retainClient(p2pClient)

	return p2pClient, nil
}

// GetBlockchainClient creates and returns a new blockchain client instance. Unlike other store
// getters, this function always creates a new client instance to maintain source information.
// The source parameter identifies the origin or purpose of the client.
func (d *Stores) GetBlockchainClient(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings,
	source string) (blockchain.ClientI, error) {
	// don't use a global client, otherwise we don't know the source
	client, err := blockchain.NewClient(ctx, logger, appSettings, source)
	if err != nil {
		return nil, err
	}

	// Fresh instance per call (not a singleton); retain each so closeClients
	// closes every constructed blockchain client exactly once.
	d.retainClient(client)

	return client, nil
}

// GetPeerRegistryClient returns a singleton client to the centralized peer
// registry hosted by the blockchain service. The same connection is reused
// across all callers within a daemon process; use GetBlockchainClient when
// you need a per-source labelled connection instead.
func (d *Stores) GetPeerRegistryClient(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings,
	_ string) (blockchain.PeerRegistryClientI, error) {
	d.peerRegistryClientOnce.Do(func() {
		client, err := blockchain.NewPeerRegistryClient(ctx, appSettings.BlockChain.GRPCAddress, appSettings)
		if err != nil {
			d.peerRegistryClientErr = err
			return
		}
		// Plumb the logger so non-fatal proto-decode warnings surface via the
		// structured logger instead of stderr. SetLogger is a no-op on the
		// in-memory localPeerRegistryClient; here the concrete type is
		// *PeerRegistryClient which honours it.
		if setter, ok := client.(interface{ SetLogger(ulogger.Logger) }); ok {
			setter.SetLogger(logger)
		}
		d.mainPeerRegistryClient = client
	})
	if d.peerRegistryClientErr != nil {
		return nil, d.peerRegistryClientErr
	}
	return d.mainPeerRegistryClient, nil
}

// GetBlockAssemblyClient creates and returns a new block assembly client instance.
func (d *Stores) GetBlockAssemblyClient(ctx context.Context, logger ulogger.Logger,
	appSettings *settings.Settings) (blockassembly.ClientI, error) {
	if d.mainBlockAssemblyClient != nil {
		return d.mainBlockAssemblyClient, nil
	}

	var err error

	client, err := blockassembly.NewClient(ctx, logger, appSettings)
	if err != nil {
		return nil, err
	}

	d.mainBlockAssemblyClient = client
	d.retainClient(client)

	return client, nil
}

// GetValidatorClient returns the main validator client instance. If the client hasn't been
// initialized yet, it creates either a local validator or a remote client based on configuration.
// For local validators, it sets up necessary dependencies including UTXO store and Kafka producers.
// Compile-time guard: the local-validator path retains a *validator.Validator and
// relies on the daemon's clientCloser contract (Close() error) to drain+stop it on
// shutdown. If Validator.Close's signature ever drifts, retainClient would silently
// skip it (it type-asserts at runtime); this assertion turns that drift into a build
// failure instead.
var _ clientCloser = (*validator.Validator)(nil)

// localValidatorKafkaProducers builds the three async Kafka producers owned by a
// local validator (txmeta, rejectedTx, policyRejected). It is a package var so
// tests can substitute recording producers to exercise the construction-error
// cleanup path in GetValidatorClient.
//
// On a creation failure it returns the producers created so far (a true-nil
// interface for the rest) plus the error, so the caller's deferred cleanup can
// Stop the orphans. policyRejected may legitimately be nil when no topic is
// configured; it is normalised to a true-nil interface so caller nil-checks work.
var localValidatorKafkaProducers = func(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (
	kafka.KafkaAsyncProducerI, kafka.KafkaAsyncProducerI, kafka.KafkaAsyncProducerI, error,
) {
	txmeta, err := getKafkaTxmetaAsyncProducer(ctx, logger, appSettings)
	if err != nil {
		return nil, nil, nil, errors.NewServiceError("could not create txmeta kafka producer for local validator", err)
	}

	rejectedTx, err := getKafkaRejectedTxAsyncProducer(ctx, logger, appSettings)
	if err != nil {
		// txmeta is already created — hand it back so the caller's cleanup Stops it.
		return txmeta, nil, nil, errors.NewServiceError("could not create rejectedTx kafka producer for local validator", err)
	}

	policyRejected, err := getKafkaTxPolicyRejectedAsyncProducer(ctx, logger, appSettings)
	if err != nil {
		return txmeta, rejectedTx, nil, errors.NewServiceError("could not create policy-rejected tx kafka producer for local validator", err)
	}

	if policyRejected == nil {
		// No policy-rejected topic configured: return a true-nil interface so the
		// caller's nil-checks (cleanup loop, validator.New) behave correctly.
		return txmeta, rejectedTx, nil, nil
	}

	return txmeta, rejectedTx, policyRejected, nil
}

func (d *Stores) GetValidatorClient(ctx context.Context, logger ulogger.Logger,
	appSettings *settings.Settings) (validator.Interface, error) {
	if d.mainValidatorClient != nil {
		return d.mainValidatorClient, nil
	}

	var err error

	localValidator := appSettings.Validator.UseLocalValidator

	if localValidator {
		logger.Infof("[Validator] Using local validator")

		var utxoStore utxostore.Store

		utxoStore, err = d.GetUtxoStore(ctx, logger, appSettings)
		if err != nil {
			return nil, errors.NewServiceError("could not create local validator client", err)
		}

		// The async Kafka producers are created before the *Validator that will
		// own them exists. Declare the holders and register the cleanup BEFORE
		// creating any of them, so a failure partway through producer creation —
		// or in any dependent-client / validator.New step below — Stops whichever
		// producers were already created instead of leaking them. (Registering the
		// defer only after all three are created would miss a failure at the 2nd
		// or 3rd producer.) The cleanup is a no-op once ownership transfers to the
		// retained *Validator, whose Close drives the real drain+stop on shutdown;
		// producer Stop is idempotent.
		var (
			txMetaKafkaProducerClient           kafka.KafkaAsyncProducerI
			rejectedTxKafkaProducerClient       kafka.KafkaAsyncProducerI
			policyRejectedTxKafkaProducerClient kafka.KafkaAsyncProducerI
		)

		ownershipTransferred := false

		defer func() {
			if ownershipTransferred {
				return
			}

			for _, p := range []kafka.KafkaAsyncProducerI{
				txMetaKafkaProducerClient,
				rejectedTxKafkaProducerClient,
				policyRejectedTxKafkaProducerClient,
			} {
				if p != nil {
					_ = p.Stop()
				}
			}
		}()

		txMetaKafkaProducerClient, rejectedTxKafkaProducerClient, policyRejectedTxKafkaProducerClient, err =
			localValidatorKafkaProducers(ctx, logger, appSettings)
		if err != nil {
			return nil, err
		}

		var blockAssemblyClient blockassembly.ClientI

		blockAssemblyClient, err = d.GetBlockAssemblyClient(ctx, logger, appSettings)
		if err != nil {
			return nil, errors.NewServiceError("could not create block assembly client for local validator", err)
		}

		var validatorClient validator.Interface

		var blockchainClient blockchain.ClientI

		blockchainClient, err = d.GetBlockchainClient(ctx, logger, appSettings, "validator")
		if err != nil {
			return nil, errors.NewServiceError("could not create block validation client for local validator", err)
		}

		validatorClient, err = validator.New(ctx,
			logger,
			appSettings,
			utxoStore,
			txMetaKafkaProducerClient,
			rejectedTxKafkaProducerClient,
			policyRejectedTxKafkaProducerClient,
			blockAssemblyClient,
			blockchainClient,
		)
		if err != nil {
			return nil, errors.NewServiceError("could not create local validator", err)
		}

		// Memoize and retain the local validator, matching the gRPC branch below:
		// the daemon owns this *Validator instance and closes it (Validator.Close,
		// via the clientCloser contract) during closeClients. Without retaining it,
		// closeClients could not reach it and its producers/batcher would only
		// self-close on ctx-cancel — outside the bounded shutdown window.
		d.mainValidatorClient = validatorClient
		d.retainClient(d.mainValidatorClient)
		ownershipTransferred = true

		return d.mainValidatorClient, nil
	} else {
		d.mainValidatorClient, err = validator.NewClient(ctx, logger, appSettings)
		if err != nil {
			return nil, errors.NewServiceError("could not create validator client", err)
		}

		d.retainClient(d.mainValidatorClient)
	}

	return d.mainValidatorClient, nil
}

// GetBlobDeletionScheduler returns a blob deletion scheduler (blockchain client).
// The blockchain client implements BlobDeletionScheduler interface directly.
func (d *Stores) GetBlobDeletionScheduler(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (options.BlobDeletionScheduler, error) {
	if d.mainBlobDeletionScheduler != nil {
		return d.mainBlobDeletionScheduler, nil
	}

	blockchainClient, err := d.GetBlockchainClient(ctx, logger, appSettings, "blob-deletion")
	if err != nil {
		return nil, errors.NewServiceError("failed to create blockchain client for blob deletion scheduling", err)
	}

	d.mainBlobDeletionScheduler = blockchainClient
	logger.Infof("Blob deletion scheduling enabled via blockchain service")
	return d.mainBlobDeletionScheduler, nil
}

// GetTxStore returns the main transaction store instance. If the store hasn't been initialized yet,
// it creates a new one using the configured URL from settings. This function ensures only one
// instance of the transaction store exists.
func (d *Stores) GetTxStore(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (blob.Store, error) {
	if d.mainTxStore != nil {
		return d.mainTxStore, nil
	}

	txStoreURL := appSettings.Block.TxStore
	if txStoreURL == nil {
		return nil, errors.NewConfigurationError("txstore config not found")
	}

	var err error

	hashPrefix := storetypes.DefaultHashPrefix(storetypes.TXSTORE)
	if txStoreURL.Query().Get("hashPrefix") != "" {
		hashPrefix, err = strconv.Atoi(txStoreURL.Query().Get("hashPrefix"))
		if err != nil {
			return nil, errors.NewConfigurationError("txstore hashPrefix config error", err)
		}
	}

	// Get blob deletion scheduler (blockchain client)
	blobDeletionScheduler, err := d.GetBlobDeletionScheduler(ctx, logger, appSettings)
	if err != nil {
		return nil, errors.NewServiceError("could not get blob deletion scheduler for tx store", err)
	}

	d.mainTxStore, err = blob.NewStore(logger, txStoreURL,
		options.WithHashPrefix(hashPrefix),
		options.WithBlobDeletionScheduler(blobDeletionScheduler),
		options.WithStoreType(storetypes.TXSTORE),
		options.WithHTTPAuthToken(appSettings.BlobHTTPAuthToken))
	if err != nil {
		return nil, errors.NewServiceError("could not create tx store", err)
	}

	d.mainTxStore = metered.New("tx", d.mainTxStore)

	if d.wrappers.TxStore != nil {
		d.mainTxStore = d.wrappers.TxStore(d.mainTxStore)
	}

	return d.mainTxStore, nil
}

// GetSubtreeStore returns the main subtree store instance. If the store hasn't been initialized yet,
// it creates a new one using the URL from settings. The store is configured with a hash prefix
// of 2 for optimized storage organization.
func (d *Stores) GetSubtreeStore(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (blob.Store, error) {
	if d.mainSubtreeStore != nil {
		return d.mainSubtreeStore, nil
	}

	var err error

	subtreeStoreURL := appSettings.SubtreeValidation.SubtreeStore

	if subtreeStoreURL == nil {
		return nil, errors.NewConfigurationError("subtreestore config not found")
	}

	hashPrefix := storetypes.DefaultHashPrefix(storetypes.SUBTREESTORE)
	if subtreeStoreURL.Query().Get("hashPrefix") != "" {
		hashPrefix, err = strconv.Atoi(subtreeStoreURL.Query().Get("hashPrefix"))
		if err != nil {
			return nil, errors.NewConfigurationError("subtreestore hashPrefix config error", err)
		}
	}

	blockchainClient, err := d.GetBlockchainClient(ctx, logger, appSettings, "subtree")
	if err != nil {
		return nil, errors.NewServiceError("could not create blockchain client for subtree store", err)
	}

	ch, err := getBlockHeightTrackerCh(ctx, logger, blockchainClient)
	if err != nil {
		return nil, errors.NewServiceError(msgCreateBlockHeightTrackerCh, err)
	}

	// Get blob deletion scheduler (blockchain client)
	blobDeletionScheduler, err := d.GetBlobDeletionScheduler(ctx, logger, appSettings)
	if err != nil {
		return nil, errors.NewServiceError("could not get blob deletion scheduler for subtree store", err)
	}

	d.mainSubtreeStore, err = blob.NewStore(logger, subtreeStoreURL,
		options.WithHashPrefix(hashPrefix),
		options.WithBlockHeightCh(ch),
		options.WithBlobDeletionScheduler(blobDeletionScheduler),
		options.WithStoreType(storetypes.SUBTREESTORE),
		options.WithHTTPAuthToken(appSettings.BlobHTTPAuthToken))
	if err != nil {
		return nil, errors.NewServiceError("could not create subtree store", err)
	}

	d.mainSubtreeStore = metered.New("subtree", d.mainSubtreeStore)

	if d.wrappers.SubtreeStore != nil {
		d.mainSubtreeStore = d.wrappers.SubtreeStore(d.mainSubtreeStore)
	}

	return d.mainSubtreeStore, nil
}

func (d *Stores) GetBlockchainStore(_ context.Context, logger ulogger.Logger, appSettings *settings.Settings) (blockchainstore.Store, error) {
	if d.mainBlockchainStore != nil {
		return d.mainBlockchainStore, nil
	}

	// Create the blockchain store url from the app settings
	blockchainStoreURL := appSettings.BlockChain.StoreURL
	if blockchainStoreURL == nil {
		return nil, errors.NewStorageError("blockchain store url not found")
	}

	// Create the blockchain store
	blockchainStore, err := blockchainstore.NewStore(logger, blockchainStoreURL, appSettings)
	if err != nil {
		return nil, err
	}

	d.rawBlockchainStore = blockchainStore

	if d.wrappers.BlockchainStore != nil {
		blockchainStore = d.wrappers.BlockchainStore(blockchainStore)
	}

	d.mainBlockchainStore = blockchainStore
	return blockchainStore, nil
}

// GetTempStore returns the main temporary store instance. If the store hasn't been initialized yet,
// it creates a new one using the configured URL from settings, defaulting to "./tmp" if not specified.
// This store is used for temporary data storage during processing.
func (d *Stores) GetTempStore(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (blob.Store, error) {
	if d.mainTempStore != nil {
		return d.mainTempStore, nil
	}

	tempStoreURL := appSettings.Legacy.TempStore
	if tempStoreURL == nil {
		return nil, errors.NewConfigurationError("temp_store config not found")
	}

	var err error

	hashPrefix := storetypes.DefaultHashPrefix(storetypes.TEMPSTORE)
	if tempStoreURL.Query().Get("hashPrefix") != "" {
		hashPrefix, err = strconv.Atoi(tempStoreURL.Query().Get("hashPrefix"))
		if err != nil {
			return nil, errors.NewConfigurationError("tempstore hashPrefix config error", err)
		}
	}

	blockchainClient, err := d.GetBlockchainClient(ctx, logger, appSettings, "temp")
	if err != nil {
		return nil, errors.NewServiceError("could not create blockchain client for temp store", err)
	}

	ch, err := getBlockHeightTrackerCh(ctx, logger, blockchainClient)
	if err != nil {
		return nil, errors.NewServiceError(msgCreateBlockHeightTrackerCh, err)
	}

	// Get blob deletion scheduler (blockchain client)
	blobDeletionScheduler, err := d.GetBlobDeletionScheduler(ctx, logger, appSettings)
	if err != nil {
		return nil, errors.NewServiceError("could not get blob deletion scheduler for temp store", err)
	}

	d.mainTempStore, err = blob.NewStore(logger, tempStoreURL,
		options.WithHashPrefix(hashPrefix),
		options.WithBlockHeightCh(ch),
		options.WithBlobDeletionScheduler(blobDeletionScheduler),
		options.WithStoreType(storetypes.TEMPSTORE),
		options.WithHTTPAuthToken(appSettings.BlobHTTPAuthToken))
	if err != nil {
		return nil, errors.NewServiceError("could not create temp_store", err)
	}

	d.mainTempStore = metered.New("temp", d.mainTempStore)

	return d.mainTempStore, nil
}

// GetBlockStore returns the main block store instance. If the store hasn't been initialized yet,
// it creates a new one using the configured URL from settings. This store is responsible for
// persisting blockchain blocks.
func (d *Stores) GetBlockStore(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (blob.Store, error) {
	if d.mainBlockStore != nil {
		return d.mainBlockStore, nil
	}

	blockStoreURL := appSettings.Block.BlockStore

	if blockStoreURL == nil {
		return nil, errors.NewConfigurationError("blockstore config not found")
	}

	var err error

	hashPrefix := storetypes.DefaultHashPrefix(storetypes.BLOCKSTORE)

	if blockStoreURL.Query().Get("hashPrefix") != "" {
		hashPrefix, err = strconv.Atoi(blockStoreURL.Query().Get("hashPrefix"))
		if err != nil {
			return nil, errors.NewConfigurationError("blockstore hashPrefix config error", err)
		}
	}

	blockchainClient, err := d.GetBlockchainClient(ctx, logger, appSettings, "block")
	if err != nil {
		return nil, errors.NewServiceError("could not create blockchain client for block store", err)
	}

	ch, err := getBlockHeightTrackerCh(ctx, logger, blockchainClient)
	if err != nil {
		return nil, errors.NewServiceError(msgCreateBlockHeightTrackerCh, err)
	}

	// Get blob deletion scheduler (blockchain client)
	blobDeletionScheduler, err := d.GetBlobDeletionScheduler(ctx, logger, appSettings)
	if err != nil {
		return nil, errors.NewServiceError("could not get blob deletion scheduler for block store", err)
	}

	d.mainBlockStore, err = blob.NewStore(logger, blockStoreURL,
		options.WithHashPrefix(hashPrefix),
		options.WithBlockHeightCh(ch),
		options.WithBlobDeletionScheduler(blobDeletionScheduler),
		options.WithStoreType(storetypes.BLOCKSTORE),
		options.WithHTTPAuthToken(appSettings.BlobHTTPAuthToken))
	if err != nil {
		return nil, errors.NewServiceError("could not create block store", err)
	}

	d.mainBlockStore = metered.New("block", d.mainBlockStore)

	if d.wrappers.BlockStore != nil {
		d.mainBlockStore = d.wrappers.BlockStore(d.mainBlockStore)
	}

	return d.mainBlockStore, nil
}

// GetBlockPersisterStore returns the main block persister store instance. If the store hasn't been
// initialized yet, it creates a new one using the configured URL from settings. This store is
// specifically used for block persistence operations.
func (d *Stores) GetBlockPersisterStore(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (blob.Store, error) {
	if d.mainBlockPersisterStore != nil {
		return d.mainBlockPersisterStore, nil
	}

	blockStoreURL := appSettings.BlockPersister.Store

	if blockStoreURL == nil {
		return nil, errors.NewConfigurationError("blockPersisterStore config not found")
	}

	var err error

	hashPrefix := storetypes.DefaultHashPrefix(storetypes.BLOCKPERSISTERSTORE)
	if blockStoreURL.Query().Get("hashPrefix") != "" {
		hashPrefix, err = strconv.Atoi(blockStoreURL.Query().Get("hashPrefix"))
		if err != nil {
			return nil, errors.NewConfigurationError("blockPersisterStore hashPrefix config error", err)
		}
	}

	blockchainClient, err := d.GetBlockchainClient(ctx, logger, appSettings, "blockpersister")
	if err != nil {
		return nil, errors.NewServiceError("could not create blockchain client for block persister store", err)
	}

	ch, err := getBlockHeightTrackerCh(ctx, logger, blockchainClient)
	if err != nil {
		return nil, errors.NewServiceError(msgCreateBlockHeightTrackerCh, err)
	}

	// Get blob deletion scheduler (blockchain client)
	blobDeletionScheduler, err := d.GetBlobDeletionScheduler(ctx, logger, appSettings)
	if err != nil {
		return nil, errors.NewServiceError("could not get blob deletion scheduler for block persister store", err)
	}

	d.mainBlockPersisterStore, err = blob.NewStore(logger, blockStoreURL,
		options.WithHashPrefix(hashPrefix),
		options.WithBlockHeightCh(ch),
		options.WithBlobDeletionScheduler(blobDeletionScheduler),
		options.WithStoreType(storetypes.BLOCKPERSISTERSTORE),
		options.WithHTTPAuthToken(appSettings.BlobHTTPAuthToken))
	if err != nil {
		return nil, errors.NewServiceError("could not create block persister store", err)
	}

	d.mainBlockPersisterStore = metered.New("block_persister", d.mainBlockPersisterStore)

	return d.mainBlockPersisterStore, nil
}

// Cleanup resets all singleton stores. This is particularly important for tests
// where stores may persist between test runs.
func (d *Stores) Cleanup() {
	// closeStores (the daemon's deferred shutdown drain) reads these store
	// pointers under globalStoreMutex.RLock and can run concurrently with test
	// teardown, which calls Cleanup. Take the write lock so the two are
	// synchronised — otherwise the -race detector flags a read/write data race
	// on the store fields during daemon shutdown.
	globalStoreMutex.Lock()
	d.mainBlockPersisterStore = nil
	d.mainBlockStore = nil
	// closeStores now closes mainBlockchainStore (DC9); nil it here too so
	// GetBlockchainStore constructs a fresh store on reuse instead of handing
	// back a closed cached handle. The other closed singletons (block /
	// block-persister stores, peer-registry client) are already nil'd below.
	d.mainBlockchainStore = nil
	d.rawBlockchainStore = nil
	d.mainBlockValidationClient = nil
	d.mainSubtreeStore = nil
	d.mainSubtreeValidationClient = nil
	d.mainTempStore = nil
	d.mainTxStore = nil
	d.mainUtxoStore = nil
	d.rawUtxoStore = nil
	d.mainValidatorClient = nil
	d.mainP2PClient = nil
	d.mainPeerRegistryClient = nil
	globalStoreMutex.Unlock()

	// Reset the Aerospike cleanup service singleton if it exists
	// This prevents state leakage between test runs
	aerospike.ResetPrunerServiceForTests()
}
