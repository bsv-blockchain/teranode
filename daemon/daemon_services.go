package daemon

import (
	"context"
	"net/http"
	"net/http/pprof"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/internal/banlist"
	"github.com/bsv-blockchain/teranode/internal/profiling"
	"github.com/bsv-blockchain/teranode/services/alert"
	"github.com/bsv-blockchain/teranode/services/asset"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockpersister"
	"github.com/bsv-blockchain/teranode/services/blockvalidation"
	"github.com/bsv-blockchain/teranode/services/legacy"
	"github.com/bsv-blockchain/teranode/services/legacy/peer"
	"github.com/bsv-blockchain/teranode/services/p2p"
	"github.com/bsv-blockchain/teranode/services/probe"
	"github.com/bsv-blockchain/teranode/services/propagation"
	"github.com/bsv-blockchain/teranode/services/pruner"
	"github.com/bsv-blockchain/teranode/services/rpc"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/services/svp2p"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/kafka"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/servicemanager"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/felixge/fgprof"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// serviceStarter defines a service that can be started based on command line arguments or config settings.
type serviceStarter struct {
	shouldStart bool
	startFunc   func() error
}

// startServices starts the services based on the command line arguments, and the config file
// nolint:gocognit // This function is complex due to the number of services and their dependencies.
func (d *Daemon) startServices(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings,
	sm *servicemanager.ServiceManager, args []string, readyCh chan<- struct{}) error {
	var (
		closeOnce sync.Once
	)

	// Create logger using the factory
	createLogger := d.loggerFactory

	// Check all the command line arguments to determine which services to start
	help := d.shouldStart(serviceHelp, args)
	startBlockchain := d.shouldStart(serviceBlockchainFormal, args)

	// Before any service opens the UTXO store, whose lane lease source depends on it.
	d.daemonStores.blockchainInProcess = startBlockchain
	startBlockAssembly := d.shouldStart(serviceBlockAssemblyFormal, args)
	startSubtreeValidation := d.shouldStart(serviceSubtreeValidationFormal, args)
	startBlockValidation := d.shouldStart(serviceBlockValidationFormal, args)
	startValidator := d.shouldStart(serviceValidatorFormal, args)
	startPropagation := d.shouldStart(servicePropagationFormal, args)
	startP2P := d.shouldStart(serviceNameP2PFormal, args)
	startAsset := d.shouldStart(serviceAssetFormal, args)
	startBlockPersister := d.shouldStart(serviceBlockPersisterFormal, args)
	startUTXOPersister := d.shouldStart(serviceUtxoPersisterFormal, args)
	startLegacy := d.shouldStart(serviceLegacyFormal, args)
	startSvp2p := d.shouldStart(serviceSvp2pFormal, args)
	startRPC := d.shouldStart(serviceRPCFormal, args)
	startAlert := d.shouldStart(serviceAlertFormal, args)
	startPruner := d.shouldStart(servicePrunerFormal, args)
	startProbe := d.shouldStart(serviceProbeFormal, args)

	// Only a process that creates records takes a lane lease when it opens the UTXO store.
	d.daemonStores.skipLaneLease = !laneLeaseWanted(args, appSettings.Validator.UseLocalValidator)

	if err := validateServiceExclusions(startLegacy, startSvp2p); err != nil {
		return err
	}

	// Only a process that reads lane input decides at start whether it is strict, so asset, alert,
	// the block persister and the pruner do not wait on the blockchain service to open the store.
	d.daemonStores.skipLaneStrict = !laneStrictWanted(args, appSettings.Validator.UseLocalValidator)

	// Create the application count based on the services that are going to be started
	d.appCount += len(d.externalServices)

	// Set all-in-one mode flag: true if running multiple services in one container
	appSettings.IsAllInOneMode = d.appCount > 1

	// If no services are started, print usage and exit
	if help || d.appCount == 0 {
		printUsage()
		return nil
	}

	// Check alert config before any starter can wait for blockchain: a separate blockchain
	// process waits on alertHealthPath, which answers 200 only after this passes.
	if startAlert {
		if err := alert.CheckConfig(ctx, createLogger(serviceAlert), appSettings); err != nil {
			return err
		}

		d.alertConfigChecked.Store(true)
	}

	// start the profiler if enabled
	startProfilerAndMetrics(logger, appSettings)

	if appSettings.UseDatadogProfiler {
		deferFn := datadogProfiler()
		defer deferFn()
	}

	// start tracing if enabled
	if appSettings.TracingEnabled {
		logger.Infof("Starting tracer")

		err := tracing.InitTracer(appSettings)
		if err != nil {
			logger.Warnf("failed to initialize tracer: %v", err)
		}
	} else {
		// Explicitly disable tracing to ensure all tracing operations become no-ops
		tracing.SetTracingEnabled(false)
	}

	// Create a slice of service starters
	starters := []serviceStarter{
		{startBlockchain, func() error { return d.startBlockchainService(ctx, appSettings, args, startAlert, createLogger) }},
		{startP2P, func() error { return d.startP2PService(ctx, appSettings, createLogger) }},
		{startAsset, func() error { return d.startAssetService(ctx, appSettings, createLogger) }},
		{startRPC, func() error { return d.startRPCService(ctx, appSettings, createLogger) }},
		{startAlert, func() error { return d.startAlertService(ctx, appSettings, createLogger) }},
		{startBlockPersister, func() error { return d.startBlockPersisterService(ctx, appSettings, createLogger) }},
		{startUTXOPersister, func() error { return d.startUTXOPersisterService(ctx, appSettings, createLogger) }},
		{startBlockAssembly, func() error { return d.startBlockAssemblyService(ctx, appSettings, createLogger) }},
		{startSubtreeValidation, func() error { return d.startSubtreeValidationService(ctx, appSettings, createLogger) }},
		{startBlockValidation, func() error { return d.startBlockValidationService(ctx, appSettings, createLogger) }},
		{startValidator, func() error { return d.startValidatorService(ctx, appSettings, createLogger) }},
		{startPropagation, func() error { return d.startPropagationService(ctx, appSettings, createLogger) }},
		{startLegacy, func() error { return d.startLegacyService(ctx, appSettings, createLogger) }},
		{startSvp2p, func() error { return d.startSvp2pService(ctx, appSettings, createLogger) }},
		{startPruner, func() error { return d.startPrunerService(ctx, appSettings, createLogger) }},
		{startProbe, func() error { return d.startProbeService(ctx, appSettings, createLogger, startBlockPersister) }},
	}

	// At utxostore_laneMigration shadow, a process running a service that checks whether a parent
	// is mined, block assembly, or the pruner, which judges each delete by the lane rule, keeps an
	// index of the lane map and answers those checks from it too (util/lanereader).
	if laneReaderWanted(args, appSettings.Validator.UseLocalValidator) {
		d.startLaneReader(ctx, appSettings, createLogger)
	}

	// Loop through and start each service if needed
	for _, s := range starters {
		if s.shouldStart {
			if err := s.startFunc(); err != nil {
				return err
			}
		}
	}

	// look through all external services and add them to the ServiceManager
	for _, exService := range d.externalServices {
		service, err := exService.InitFunc()
		if err != nil {
			return err
		}

		if err = sm.AddService(exService.Name, service); err != nil {
			return err
		}
	}

	// If the ready channel is provided, wait for the service to be ready
	if readyCh != nil {
		sm.WaitForServiceToBeReady()
		closeOnce.Do(func() { close(readyCh) })
	}

	return nil
}

// startProfilerAndMetrics initializes and starts the profiler if the address is set in the app settings.
func startProfilerAndMetrics(logger ulogger.Logger, appSettings *settings.Settings) {
	profilerAddr := appSettings.ProfilerAddr
	if profilerAddr != "" && pprofRegistered.CompareAndSwap(false, true) {

		// Enable block / mutex profiling when configured. Both are disabled by
		// default (rate/fraction == 0) and incur negligible overhead at the
		// recommended on-cluster sampling values. Required to capture
		// wait-time data that CPU profiles cannot expose.
		if rate := appSettings.BlockProfileRate; rate > 0 {
			runtime.SetBlockProfileRate(rate)
			logger.Infof("runtime.SetBlockProfileRate(%d) enabled — /debug/pprof/block now collecting", rate)
		}

		if frac := appSettings.MutexProfileFraction; frac > 0 {
			runtime.SetMutexProfileFraction(frac)
			logger.Infof("runtime.SetMutexProfileFraction(%d) enabled — /debug/pprof/mutex now collecting", frac)
		}

		// Claim the Prometheus endpoint before the goroutine so the mux builder
		// stays free of package-level state.
		prometheusEndpoint := appSettings.PrometheusEndpoint
		if prometheusEndpoint != "" && !metricsRegistered.CompareAndSwap(false, true) {
			prometheusEndpoint = ""
		}

		go func() {
			server := &http.Server{
				Addr:         profilerAddr,
				Handler:      newProfilerMux(logger, appSettings, prometheusEndpoint),
				ReadTimeout:  60 * time.Second,
				WriteTimeout: 60 * time.Second,
				IdleTimeout:  120 * time.Second,
			}

			logger.Fatalf("%v", server.ListenAndServe())
		}()
	} else {
		if appSettings.StatsPrefix != "" {
			util.RegisterGocoreStatsHandlers(nil)
		}

		// start prometheus metrics endpoint if enabled
		prometheusEndpoint := appSettings.PrometheusEndpoint
		if prometheusEndpoint != "" && metricsRegistered.CompareAndSwap(false, true) {
			logger.Infof("Starting prometheus endpoint on %s", prometheusEndpoint)
			http.Handle(prometheusEndpoint, promhttp.Handler())
		}
	}
}

// newProfilerMux builds the handler set served on the profiler listener: pprof,
// fgprof, the gocore stats pages, the Prometheus endpoint (when
// prometheusEndpoint is non-empty; the caller decides that so this function
// touches no package-level state) and, when the listener cannot be reached
// from the network, the memory analyzer.
//
// The memory analyzer (/debug/memory) prints the exact virtual-address range,
// permissions and RSS of every large mapping in the process, taken from
// /proc/self/smaps, as plain text. That is a complete, directly readable
// ASLR-defeating map, so it is only registered when profilerAddr is
// loopback-bound. A wildcard or interface-bound profiler (the default outside
// the dev context, so Prometheus can scrape /metrics) answers 404 on the
// route. The gate is on the bind address, not the request's remote address,
// because the remote read path this closes (a peer-triggered fetch made by
// this process or a sibling in the same pod) arrives from loopback.
//
// The pprof routes stay on the listener regardless of bind. Note that Go's
// pprof proto profiles embed the /proc/self/maps mapping table too, so this
// gate narrows the disclosure rather than eliminating it; moving pprof off
// network-reachable listeners is tracked separately.
//
// To use the analyzer against a deployed node, run cmd/memanalyzer inside the
// container, or bind profilerAddr to loopback and port-forward (which also
// moves /metrics and pprof to loopback for that process).
func newProfilerMux(logger ulogger.Logger, appSettings *settings.Settings, prometheusEndpoint string) *http.ServeMux {
	profilerAddr := appSettings.ProfilerAddr

	logger.Infof("Profiler listening on http://%s/debug/pprof", profilerAddr)

	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	// fgprof support
	mux.Handle("/debug/fgprof", fgprof.Handler())

	// memory analyzer support (includes mmap, non-heap memory) - loopback only,
	// see the function comment.
	if util.IsLoopbackListenAddress(profilerAddr) {
		logger.Infof("Memory analyzer available on http://%s/debug/memory", profilerAddr)
		mux.HandleFunc("/debug/memory", profiling.MemoryProfileHandler)
	} else {
		logger.Infof("Memory analyzer (/debug/memory) disabled: profilerAddr %q is not loopback-bound and the analyzer exposes process address mappings", profilerAddr)
	}

	if appSettings.StatsPrefix != "" {
		logger.Infof("StatsServer listening on http://%s/%s/stats", profilerAddr, appSettings.StatsPrefix)
		util.RegisterGocoreStatsHandlers(mux)
	}

	if prometheusEndpoint != "" {
		logger.Infof("Starting prometheus endpoint on %s", prometheusEndpoint)
		mux.Handle(prometheusEndpoint, promhttp.Handler())
	}

	return mux
}

// startBlockchainService initializes and starts the Blockchain service.
// alertInProcess reports whether this process also runs the alert service; without it the
// blockchain service starts only once the alert system answers on alert_healthAddress.
func (d *Daemon) startBlockchainService(ctx context.Context, appSettings *settings.Settings,
	args []string, alertInProcess bool, createLogger func(string) ulogger.Logger) error {
	if err := checkAlertSystem(ctx, createLogger(loggerBlockchain), appSettings, alertInProcess); err != nil {
		return err
	}

	blockchainStore, err := d.daemonStores.GetBlockchainStore(ctx, createLogger(loggerBlockchainSQL), appSettings)
	if err != nil {
		return err
	}

	// Create the Kafka async producer for final blocks
	var blocksFinalKafkaAsyncProducer *kafka.KafkaAsyncProducer

	blocksFinalKafkaAsyncProducer, err = getKafkaBlocksFinalAsyncProducer(
		ctx, createLogger(loggerKafkaProducerBlockFinal), appSettings,
	)
	if err != nil {
		return err
	}

	var localTestStartFromState string

	// Look through the command line arguments to find the local test start from state
	for _, cmd := range args {
		if strings.HasPrefix(cmd, "-localTestStartFromState=") {
			localTestStartFromState = strings.SplitN(cmd, "=", 2)[1]
			break
		}
	}

	if localTestStartFromState == "" {
		localTestStartFromState = appSettings.LocalTestStartFromState
	}

	// Create new blockchain service
	var blockchainService *blockchain.Blockchain

	blockchainService, err = blockchain.New(
		ctx, createLogger(loggerBlockchain), appSettings, blockchainStore,
		blocksFinalKafkaAsyncProducer, localTestStartFromState,
	)
	if err != nil {
		return err
	}

	// Add the blockchain service to the ServiceManager
	return d.ServiceManager.AddService(serviceBlockchainFormal, blockchainService)
}

// startP2PService initializes and starts the P2P service.
func (d *Daemon) startP2PService(ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger) error {
	// Create a blockchain client for the P2P service
	blockchainClient, err := d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, serviceNameP2P,
	)
	if err != nil {
		return err
	}
	peerRegistryClient, err := d.daemonStores.GetPeerRegistryClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, serviceNameP2P,
	)
	if err != nil {
		return err
	}
	blockAssemblyClient, err := blockassembly.NewClient(ctx, createLogger(loggerBlockAssembly), appSettings)
	if err != nil {
		return err
	}

	d.daemonStores.retainClient(blockAssemblyClient)

	// Create a Kafka consumer group for rejected transactions
	var rejectedTxKafkaConsumerClient *kafka.KafkaConsumerGroup

	rejectedTxKafkaConsumerClient, err = getKafkaRejectedTxConsumerGroup(
		createLogger(loggerKafkaProducerRejectedTx), appSettings, serviceNameP2P+"."+appSettings.ClientName,
	)
	if err != nil {
		return err
	}

	// These consumers are optional (nil when unconfigured): map typed nils to
	// true nils so the server's nil checks behave correctly.
	invalidBlocksKafkaConsumerGroup, err := getKafkaInvalidBlocksConsumerGroup(createLogger("kpib"), appSettings, serviceNameP2P+"."+appSettings.ClientName)
	if err != nil {
		return err
	}

	invalidBlocksKafkaConsumerClient := nonNilConsumerGroup(invalidBlocksKafkaConsumerGroup)

	invalidSubtreeKafkaConsumerGroup, err := getKafkaInvalidSubtreeConsumerGroup(createLogger("kpis"), appSettings, serviceNameP2P+"."+appSettings.ClientName)
	if err != nil {
		return err
	}

	invalidSubtreeKafkaConsumerClient := nonNilConsumerGroup(invalidSubtreeKafkaConsumerGroup)

	// Create Kafka producers for subtrees and blocks
	var subtreeKafkaProducerClient *kafka.KafkaAsyncProducer

	subtreeKafkaProducerClient, err = getKafkaSubtreesAsyncProducer(
		ctx, createLogger(loggerKafkaProducerSubtree), appSettings,
	)
	if err != nil {
		return err
	}

	// Create Kafka producer for blocks
	var blocksKafkaProducerClient *kafka.KafkaAsyncProducer

	blocksKafkaProducerClient, err = getKafkaBlocksAsyncProducer(
		ctx, createLogger(loggerKafkaProducerBlocks), appSettings,
	)
	if err != nil {
		return err
	}

	p2pLogger := createLogger(loggerP2P)
	p2pLogger.SetLogLevel(appSettings.LogLevel)

	// Initialize the P2P server with the necessary parts
	var p2pService *p2p.Server

	p2pService, err = p2p.NewServer(
		ctx, p2pLogger, appSettings, blockchainClient, peerRegistryClient,
		blockAssemblyClient,
		rejectedTxKafkaConsumerClient,
		invalidBlocksKafkaConsumerClient,
		invalidSubtreeKafkaConsumerClient,
		subtreeKafkaProducerClient,
		blocksKafkaProducerClient,
	)
	if err != nil {
		return err
	}

	return d.ServiceManager.AddService(serviceNameP2PFormal, p2pService)
}

// startAssetService initializes and starts the Asset service.
func (d *Daemon) startAssetService(ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger) error {
	// Get the UTXO store for the Asset service
	utxoStore, err := d.daemonStores.GetUtxoStore(ctx, createLogger(loggerUtxos), appSettings)
	if err != nil {
		return err
	}

	// Get the transaction store for the Asset service
	var txStore blob.Store

	txStore, err = d.daemonStores.GetTxStore(ctx, createLogger(loggerTransactions), appSettings)
	if err != nil {
		return err
	}

	// Get the subtree store for the Asset service
	var subtreeStore blob.Store

	subtreeStore, err = d.daemonStores.GetSubtreeStore(
		ctx, createLogger(loggerSubtrees), appSettings,
	)
	if err != nil {
		return err
	}

	// Get the block persister store for the Asset service
	var blockPersisterStore blob.Store

	blockPersisterStore, err = d.daemonStores.GetBlockPersisterStore(
		ctx, createLogger(loggerBlockPersisterStore), appSettings,
	)
	if err != nil {
		return err
	}

	// Get the blockchain client for the Asset service
	var blockchainClient blockchain.ClientI

	blockchainClient, err = d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, serviceAsset,
	)
	if err != nil {
		return err
	}

	var blockvalidationClient blockvalidation.Interface

	blockvalidationClient, err = d.daemonStores.GetBlockValidationClient(
		ctx, createLogger(loggerBlockchainClient), appSettings,
	)
	if err != nil {
		return err
	}

	// Get the P2P client for the Asset service
	var p2pClient p2p.ClientI

	p2pClient, err = d.daemonStores.GetP2PClient(
		ctx, createLogger(loggerP2P), appSettings,
	)
	if err != nil {
		return err
	}

	// Create ban list for the Asset service
	banList := createBanList(ctx, createLogger("asset_banlist"), appSettings)

	// Create block assembly client for the Asset service (for mining candidate legacy block endpoint)
	blockAssemblyClient, err := d.daemonStores.GetBlockAssemblyClient(
		ctx, createLogger(loggerBlockAssembly), appSettings,
	)
	if err != nil {
		// Non-fatal: the mining candidate legacy block endpoint will return 501 if unavailable
		blockAssemblyClient = nil
	}

	assetPeerRegistryClient, err := d.daemonStores.GetPeerRegistryClient(ctx, createLogger(serviceAsset), appSettings, "")
	if err != nil {
		// Non-fatal: /api/v1/peers returns 503 until the registry is reachable.
		createLogger(serviceAsset).Warnf("[Asset] peer registry client unavailable: %v", err)

		assetPeerRegistryClient = nil
	}

	// Initialize the Asset service with the necessary parts
	return d.ServiceManager.AddService(serviceAssetFormal, asset.NewServer(
		createLogger(serviceAsset),
		appSettings,
		utxoStore,
		txStore,
		subtreeStore,
		blockPersisterStore,
		blockchainClient,
		blockvalidationClient,
		p2pClient,
		banList,
		assetPeerRegistryClient,
		blockAssemblyClient,
	))
}

// startRPCService initializes and adds the RPC service to the ServiceManager.
func (d *Daemon) startRPCService(ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger) error {
	// Create blockchain client for the RPC service
	blockchainClient, err := d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, serviceRPC,
	)
	if err != nil {
		return err
	}

	// Create UTXO store for the RPC service
	var utxoStore utxo.Store

	utxoStore, err = d.daemonStores.GetUtxoStore(ctx, createLogger(loggerUtxos), appSettings)
	if err != nil {
		return err
	}

	blockAssemblyClient, err := d.daemonStores.GetBlockAssemblyClient(ctx, createLogger("rpc"), appSettings)
	if err != nil {
		return err
	}

	legacyPeerClient, err := peer.NewClient(ctx, createLogger("rpc"), appSettings)
	if err != nil {
		return err
	}

	d.daemonStores.retainClient(legacyPeerClient)

	p2pClient, err := d.daemonStores.GetP2PClient(ctx, createLogger("rpc"), appSettings)
	if err != nil {
		return err
	}

	// Create block validation client for RPC service
	var blockValidationClient blockvalidation.Interface

	blockValidationClient, err = d.daemonStores.GetBlockValidationClient(ctx, createLogger("rpc"), appSettings)
	if err != nil {
		return err
	}

	// Create blob store for the RPC service
	var txStore blob.Store

	txStore, err = d.daemonStores.GetTxStore(ctx, createLogger(loggerTransactions), appSettings)
	if err != nil {
		return err
	}

	// Create validator client for the RPC service
	var validatorClient validator.Interface

	validatorClient, err = d.daemonStores.GetValidatorClient(ctx, createLogger(loggerTxValidator), appSettings)
	if err != nil {
		return err
	}

	// Create the RPC server with the necessary parts
	var rpcServer *rpc.RPCServer

	rpcServer, err = rpc.NewServer(createLogger(loggerRPC), appSettings, blockchainClient, blockValidationClient, utxoStore, blockAssemblyClient, legacyPeerClient, p2pClient, txStore, validatorClient)
	if err != nil {
		return err
	}

	// Add the RPC service to the ServiceManager
	if err = d.ServiceManager.AddService(serviceRPCFormal, rpcServer); err != nil {
		return err
	}

	return nil
}

// startAlertService initializes and adds the Alert service to the ServiceManager.
func (d *Daemon) startAlertService(ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger) (err error) {
	var (
		blockchainClient    blockchain.ClientI
		utxoStore           utxo.Store
		blockAssemblyClient blockassembly.ClientI
		peerClient          peer.ClientI
		p2pClient           p2p.ClientI
	)

	// Create the blockchain client for the Alert service
	blockchainClient, err = d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, serviceAlert,
	)
	if err != nil {
		return err
	}

	// Create the UTXO store for the Alert service
	utxoStore, err = d.daemonStores.GetUtxoStore(ctx, createLogger(loggerAlert), appSettings)
	if err != nil {
		return err
	}

	// Create the block assembly client for the Alert service
	blockAssemblyClient, err = d.daemonStores.GetBlockAssemblyClient(ctx, createLogger(loggerAlert), appSettings)
	if err != nil {
		return err
	}

	// Create the peer client for the Alert service
	peerClient, err = peer.NewClient(ctx, createLogger(loggerAlert), appSettings)
	if err != nil {
		return err
	}

	d.daemonStores.retainClient(peerClient)

	// Create the P2P client for the Alert service
	p2pClient, err = d.daemonStores.GetP2PClient(ctx, createLogger(loggerAlert), appSettings)
	if err != nil {
		return err
	}

	// Create the Alert service with the necessary parts
	return d.ServiceManager.AddService(serviceAlertFormal, alert.New(
		createLogger(serviceAlert),
		appSettings,
		blockchainClient,
		utxoStore,
		blockAssemblyClient,
		peerClient,
		p2pClient,
	))
}

// startBlockPersisterService initializes and adds the BlockPersister service to the ServiceManager.
func (d *Daemon) startBlockPersisterService(ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger) error {
	// Create the block store for the BlockPersister service
	blockStore, err := d.daemonStores.GetBlockStore(ctx, createLogger(loggerBlockPersisterStore), appSettings)
	if err != nil {
		return err
	}

	// Create the subtree store for the BlockPersister service
	var subtreeStore blob.Store

	subtreeStore, err = d.daemonStores.GetSubtreeStore(ctx, createLogger(loggerSubtrees), appSettings)
	if err != nil {
		return err
	}

	// Create the UTXO store for the BlockPersister service
	var utxoStore utxo.Store

	utxoStore, err = d.daemonStores.GetUtxoStore(ctx, createLogger(loggerUtxos), appSettings)
	if err != nil {
		return err
	}

	// Create the blockchain client for the BlockPersister service
	var blockchainClient blockchain.ClientI

	blockchainClient, err = d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, serviceBlockPersister,
	)
	if err != nil {
		return err
	}

	// Add the BlockPersister service to the ServiceManager
	return d.ServiceManager.AddService(serviceBlockPersisterFormal, blockpersister.New(ctx,
		createLogger(serviceBlockPersister),
		appSettings,
		blockStore,
		subtreeStore,
		utxoStore,
		blockchainClient,
	))
}

// startUTXOPersisterService initializes and adds the UTXOPersister service to the ServiceManager.
func (d *Daemon) startUTXOPersisterService(ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger) error {
	// Create the block store for the UTXOPersister service
	blockStore, err := d.daemonStores.GetBlockStore(ctx, createLogger(loggerBlockPersisterStore), appSettings)
	if err != nil {
		return err
	}

	// Create the blockchain client for the UTXOPersister service
	var blockchainClient blockchain.ClientI

	blockchainClient, err = d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, serviceUtxoPersister,
	)
	if err != nil {
		return err
	}

	// Add the UTXOPersister service to the ServiceManager
	return d.ServiceManager.AddService(serviceUtxoPersisterFormal, utxopersister.New(ctx,
		createLogger(serviceUtxoPersister),
		appSettings,
		blockStore,
		blockchainClient,
	))
}

// startBlockAssemblyService initializes and adds the BlockAssembly service to the ServiceManager.
func (d *Daemon) startBlockAssemblyService(ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger) error {
	// Check if the BlockAssembly service should be started
	if appSettings.BlockAssembly.GRPCListenAddress == "" {
		return nil
	}

	// Create the transaction store for the BlockAssembly service
	txStore, err := d.daemonStores.GetTxStore(ctx, createLogger(loggerTransactions), appSettings)
	if err != nil {
		return err
	}

	// Create the UTXO store for the BlockAssembly service
	var utxoStore utxo.Store

	utxoStore, err = d.daemonStores.GetUtxoStore(ctx, createLogger(loggerUtxos), appSettings)
	if err != nil {
		return err
	}

	// Create the subtree store for the BlockAssembly service
	var subtreeStore blob.Store

	subtreeStore, err = d.daemonStores.GetSubtreeStore(ctx, createLogger(loggerSubtrees), appSettings)
	if err != nil {
		return err
	}

	// Create the blockchain client for the BlockAssembly service
	var blockchainClient blockchain.ClientI

	blockchainClient, err = d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, serviceBlockAssembly,
	)
	if err != nil {
		return err
	}

	// Optional producer used to evict demoted (conflicting) txs from subtree
	// validation's txmeta cache; nil when no txmeta topic is configured
	txMetaProducer, err := getKafkaTxmetaEvictionAsyncProducer(ctx, createLogger(serviceBlockAssembly), appSettings)
	if err != nil {
		return err
	}

	// The peer registry gives the heights connected peers report, so block assembly stops
	// announcing subtrees while it is far behind them.
	peerRegistryClient, err := d.daemonStores.GetPeerRegistryClient(ctx, createLogger(loggerBlockchainClient), appSettings, serviceBlockAssembly)
	if err != nil {
		// Non-fatal: without the registry subtrees are announced however far behind the node is.
		createLogger(serviceBlockAssembly).Warnf("[BlockAssembly] peer registry client unavailable, subtree announcements will not stop while the node lags its peers: %v", err)

		peerRegistryClient = nil
	}

	// Add the BlockAssembly service to the ServiceManager
	return d.ServiceManager.AddService(serviceBlockAssemblyFormal, blockassembly.New(
		createLogger(serviceBlockAssembly),
		appSettings,
		txStore,
		utxoStore,
		subtreeStore,
		blockchainClient,
		blockassembly.WithTxMetaProducer(txMetaProducer),
		blockassembly.WithPeerRegistry(peerRegistryClient),
	))
}

// needsLaneReader reports whether a process keeps a lane index: one running subtree validation,
// block validation or the validator, which check parents themselves, block assembly, whose restart
// dry run judges records against it (services/blockassembly/lane_restart.go), a service that sends its
// transactions to a validator (propagation, legacy, RPC) when that validator runs in-process
// (useLocalValidator), or the pruner, which judges its deletes by the lane rule. With a remote
// validator, such a service's parent checks are made, and counted, in the validator's process, so its
// own index would answer nothing.
func needsLaneReader(subtreeValidation, blockValidation, validator, blockAssembly, validatorClient, localValidator, pruner bool) bool {
	return subtreeValidation || blockValidation || validator || blockAssembly || (validatorClient && localValidator) || pruner
}

// laneReaderWanted is needsLaneReader for the services args and the config switch on, as Start
// reads them. svp2p always keeps the index: it judges by it whether an orphan is mined.
func laneReaderWanted(args []string, localValidator bool) bool {
	return serviceEnabled(serviceSvp2pFormal, args) || needsLaneReader(
		serviceEnabled(serviceSubtreeValidationFormal, args),
		serviceEnabled(serviceBlockValidationFormal, args),
		serviceEnabled(serviceValidatorFormal, args),
		serviceEnabled(serviceBlockAssemblyFormal, args),
		serviceEnabled(servicePropagationFormal, args) || serviceEnabled(serviceLegacyFormal, args) || serviceEnabled(serviceRPCFormal, args),
		localValidator,
		serviceEnabled(servicePrunerFormal, args),
	)
}

// createsRecords reports whether a process creates transaction records, and so takes its lane lease
// and first grant at start: one running the validator, block validation, subtree validation or block
// assembly, or a service that sends its transactions to a validator running in-process (propagation,
// legacy, RPC). Any other process, such as asset or the pruner, takes no lease.
func createsRecords(validator, blockValidation, subtreeValidation, blockAssembly, validatorClient, localValidator bool) bool {
	return validator || blockValidation || subtreeValidation || blockAssembly || (validatorClient && localValidator)
}

// laneLeaseWanted is createsRecords for the services args and the config switch on, as Start reads
// them. svp2p always takes a lease: below the checkpoint it creates a block's records itself,
// whichever validator it uses.
func laneLeaseWanted(args []string, localValidator bool) bool {
	return serviceEnabled(serviceSvp2pFormal, args) || createsRecords(
		serviceEnabled(serviceValidatorFormal, args),
		serviceEnabled(serviceBlockValidationFormal, args),
		serviceEnabled(serviceSubtreeValidationFormal, args),
		serviceEnabled(serviceBlockAssemblyFormal, args),
		serviceEnabled(servicePropagationFormal, args) || serviceEnabled(serviceLegacyFormal, args) || serviceEnabled(serviceRPCFormal, args),
		localValidator,
	)
}

// laneStrictWanted is whether the process reads lane input: it creates records, or it runs legacy,
// whose txmeta consumer reads lane input with or without a local validator.
func laneStrictWanted(args []string, localValidator bool) bool {
	return laneLeaseWanted(args, localValidator) || serviceEnabled(serviceLegacyFormal, args)
}

// laneReaderConnectRetry is how long the lane index waits before connecting to the blockchain
// service again.
const laneReaderConnectRetry = 5 * time.Second

// startLaneReader starts the process's lane index at utxostore_laneMigration shadow; at off it
// starts nothing and opens no connection. The index's blockchain client connects in the
// background: creating it waits for the blockchain service, which this same process may not have
// started yet, so the index does not hold up a service's start.
func (d *Daemon) startLaneReader(ctx context.Context, appSettings *settings.Settings, createLogger func(string) ulogger.Logger) {
	if !appSettings.UtxoStore.LaneMigration.Stamps() {
		lanereader.Start(ctx, nil, appSettings, nil)

		return
	}

	lanereader.StartConnecting(ctx, createLogger(loggerLaneReader), appSettings, func(ctx context.Context) (lanereader.Source, error) {
		return d.daemonStores.GetBlockchainClient(ctx, createLogger(loggerBlockchainClient), appSettings, serviceLaneReader)
	}, laneReaderConnectRetry)
}

// startSubtreeValidationService initializes and adds the SubtreeValidation service to the ServiceManager.
func (d *Daemon) startSubtreeValidationService(
	ctx context.Context,
	appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger,
) error {
	return d.startValidationService(ctx, appSettings, createLogger, serviceSubtreeValidation)
}

// startBlockValidationService initializes and adds the BlockValidation service to the ServiceManager.
func (d *Daemon) startBlockValidationService(
	ctx context.Context,
	appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger,
) error {
	return d.startValidationService(ctx, appSettings, createLogger, serviceBlockValidation)
}

// startValidationService consolidates shared setup logic for both SubtreeValidation and
// BlockValidation services and registers the resulting service with the ServiceManager.
// Pass serviceSubtreeValidation or serviceBlockValidation to start the desired service.
func (d *Daemon) startValidationService(
	ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger, validationType string,
) error {
	// Common dependencies shared by all validation services
	subtreeStore, err := d.daemonStores.GetSubtreeStore(ctx, createLogger(loggerSubtrees), appSettings)
	if err != nil {
		return err
	}

	// Get the tx store for the validation service
	var txStore blob.Store

	txStore, err = d.daemonStores.GetTxStore(ctx, createLogger(loggerTransactions), appSettings)
	if err != nil {
		return err
	}

	// Get the UTXO store for the validation service
	var utxoStore utxo.Store

	utxoStore, err = d.daemonStores.GetUtxoStore(ctx, createLogger(loggerUtxos), appSettings)
	if err != nil {
		return err
	}

	// Get the validator client for the validation service
	var validatorClient validator.Interface

	validatorClient, err = d.daemonStores.GetValidatorClient(ctx, createLogger(loggerTxValidator), appSettings)
	if err != nil {
		return err
	}

	// Get the blockchain client for the validation service
	var blockchainClient blockchain.ClientI

	blockchainClient, err = d.daemonStores.GetBlockchainClient(
		ctx,
		createLogger(loggerBlockchainClient),
		appSettings,
		validationType,
	)
	if err != nil {
		return err
	}

	switch validationType {
	case serviceSubtreeValidation:
		// Kafka consumers for subtree validation
		var subtreeConsumerClient *kafka.KafkaConsumerGroup

		subtreeConsumerClient, err = getKafkaSubtreesConsumerGroup(
			createLogger(loggerKafkaConsumerSubtree),
			appSettings,
			serviceSubtreeValidation+"."+appSettings.ClientName,
		)
		if err != nil {
			return err
		}

		// Get the Kafka consumer group for transaction metadata
		var txMetaConsumerClient *kafka.KafkaConsumerGroup

		txMetaConsumerClient, err = getKafkaTxmetaConsumerGroup(
			createLogger(loggerKafkaConsumerTxMeta),
			appSettings,
			serviceSubtreeValidation+"."+appSettings.ClientName,
		)
		if err != nil {
			return err
		}

		var policyRejectedTxConsumerClient *kafka.KafkaConsumerGroup

		policyRejectedTxConsumerClient, err = getKafkaTxPolicyRejectedConsumerGroup(
			createLogger("kafka-consumer-policy-rejected-tx"),
			appSettings,
			serviceSubtreeValidation+"."+appSettings.ClientName,
		)
		if err != nil {
			return err
		}

		// Create the P2P client for the SubtreeValidation service
		var p2pClient p2p.ClientI

		p2pClient, err = d.daemonStores.GetP2PClient(ctx, createLogger(loggerP2P), appSettings)
		if err != nil {
			return err
		}

		// Create the SubtreeValidation service
		var service *subtreevalidation.Server

		service, err = subtreevalidation.New(
			ctx,
			createLogger(loggerSubtreeValidation),
			appSettings,
			subtreeStore,
			txStore,
			utxoStore,
			validatorClient,
			blockchainClient,
			subtreeConsumerClient,
			txMetaConsumerClient,
			policyRejectedTxConsumerClient,
			p2pClient,
		)
		if err != nil {
			return err
		}

		// Add the SubtreeValidation service to the ServiceManager
		return d.ServiceManager.AddService(serviceSubtreeValidationFormal, service)

	case serviceBlockValidation:
		// Skip if disabled via config
		if appSettings.BlockValidation.GRPCListenAddress == "" {
			return nil
		}

		// Kafka consumer for blocks
		var kafkaConsumerClient *kafka.KafkaConsumerGroup

		kafkaConsumerClient, err = getKafkaBlocksConsumerGroup(
			createLogger(loggerKafkaConsumerBlocks),
			appSettings,
			serviceBlockValidation+"."+appSettings.ClientName,
		)
		if err != nil {
			return err
		}

		// Create the block assembly client for the BlockValidation service
		var blockAssemblyClient blockassembly.ClientI

		blockAssemblyClient, err = blockassembly.NewClient(ctx, createLogger(loggerBlockAssembly), appSettings)
		if err != nil {
			return err
		}

		d.daemonStores.retainClient(blockAssemblyClient)

		// Create the P2P client for the BlockValidation service
		var p2pClient p2p.ClientI

		p2pClient, err = d.daemonStores.GetP2PClient(ctx, createLogger(loggerP2P), appSettings)
		if err != nil {
			return err
		}

		// Create the BlockValidation service
		d.blockValidationSrv = blockvalidation.New(
			createLogger(loggerBlockValidation),
			appSettings,
			subtreeStore,
			txStore,
			utxoStore,
			validatorClient,
			blockchainClient,
			kafkaConsumerClient,
			blockAssemblyClient,
			p2pClient,
		)

		// Add the BlockValidation service to the ServiceManager
		return d.ServiceManager.AddService(serviceBlockValidationFormal, d.blockValidationSrv)

	default:
		// Return an error if the validation type is unknown
		return errors.New(9, "unknown validation type: "+validationType)
	}
}

// startValidatorService initializes and adds the Validator service to the ServiceManager.
func (d *Daemon) startValidatorService(
	ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger,
) error {
	// Check if the Validator service should be started
	if appSettings.Validator.GRPCListenAddress == "" {
		return nil
	}

	var err error

	// Get the utxo store for the Validator service
	var utxoStore utxo.Store

	utxoStore, err = d.daemonStores.GetUtxoStore(ctx, createLogger(loggerUtxos), appSettings)
	if err != nil {
		return err
	}

	// Get the blockchain client for the Validator service
	var blockchainClient blockchain.ClientI

	blockchainClient, err = d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, serviceValidator,
	)
	if err != nil {
		return err
	}

	// Get the consumer client for the Validator service
	var consumerClient kafka.KafkaConsumerGroupI

	consumerClient, err = getKafkaTxConsumerGroup(
		createLogger(loggerKafkaConsumerTransaction), appSettings, serviceValidator+"."+appSettings.ClientName,
	)
	if err != nil {
		return err
	}

	// Get the kafka producer clients for transactions and rejected transactions
	var txMetaKafkaProducerClient *kafka.KafkaAsyncProducer

	txMetaKafkaProducerClient, err = getKafkaTxmetaAsyncProducer(
		ctx, createLogger(loggerKafkaConsumerTxMeta), appSettings,
	)
	if err != nil {
		return err
	}

	// Get the kafka producer client for rejected transactions
	var rejectedTxKafkaProducerClient *kafka.KafkaAsyncProducer

	rejectedTxKafkaProducerClient, err = getKafkaRejectedTxAsyncProducer(
		ctx, createLogger(loggerKafkaConsumerRejectedTx), appSettings,
	)
	if err != nil {
		return err
	}

	policyRejectedProducer, err := getKafkaTxPolicyRejectedAsyncProducer(
		ctx, createLogger("kafka-producer-policy-rejected-tx"), appSettings,
	)
	if err != nil {
		return err
	}
	// Keep the interface nil when the optional producer is not configured.
	policyRejectedTxKafkaProducerClient := nonNilAsyncProducer(policyRejectedProducer)

	// Create the BlockAssembly client for the Validator service
	var blockAssemblyClient *blockassembly.Client

	blockAssemblyClient, err = blockassembly.NewClient(
		ctx, createLogger(loggerBlockAssembly), appSettings,
	)
	if err != nil {
		return err
	}

	d.daemonStores.retainClient(blockAssemblyClient)

	// Add the Validator service to the ServiceManager
	return d.ServiceManager.AddService(serviceValidatorFormal, validator.NewServer(
		createLogger(serviceValidator),
		appSettings,
		utxoStore,
		blockchainClient,
		consumerClient,
		txMetaKafkaProducerClient,
		rejectedTxKafkaProducerClient,
		policyRejectedTxKafkaProducerClient,
		blockAssemblyClient,
	))
}

// startPropagationService initializes and adds the Propagation service to the ServiceManager.
func (d *Daemon) startPropagationService(
	ctx context.Context,
	appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger,
) error {
	// Check if the Propagation service should be started
	if appSettings.Propagation.GRPCListenAddress == "" {
		return nil
	}

	var err error

	// Get the transaction store for the Propagation service
	var txStore blob.Store

	txStore, err = d.daemonStores.GetTxStore(ctx, createLogger(loggerTransactions), appSettings)
	if err != nil {
		return err
	}

	// Get the validator client for the Propagation service
	var validatorClient validator.Interface

	validatorClient, err = d.daemonStores.GetValidatorClient(
		ctx, createLogger(loggerTxValidator), appSettings,
	)
	if err != nil {
		return err
	}

	// Get the blockchain client for the Propagation service
	var blockchainClient blockchain.ClientI

	blockchainClient, err = d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, servicePropagation,
	)
	if err != nil {
		return err
	}

	// Create the logger for the Propagation service
	var validatorKafkaProducerClient kafka.KafkaAsyncProducerI

	validatorKafkaProducerClient, err = getKafkaTxAsyncProducer(ctx, createLogger(loggerKafkaConsumerTransaction), appSettings)
	if err != nil {
		return err
	}

	// Create ban list for the Propagation service
	propBanList := createBanList(ctx, createLogger("propagation_banlist"), appSettings)

	// Add the Propagation service to the ServiceManager
	return d.ServiceManager.AddService(servicePropagationFormal, propagation.New(
		createLogger(loggerPropagation),
		appSettings,
		txStore,
		validatorClient,
		blockchainClient,
		validatorKafkaProducerClient,
		propBanList,
	))
}

// startLegacyService initializes and adds the Legacy service to the ServiceManager.
func (d *Daemon) startLegacyService(
	ctx context.Context,
	appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger,
) error {
	// if appSettings.ChainCfgParams.Net == chaincfg.RegressionNetParams.Net {
	// 	logger.Warnf("legacy service not supported in regtest mode. Skipping legacy service...")
	// 	return nil
	// }
	var err error

	// Get the subtree store
	var subtreeStore blob.Store

	subtreeStore, err = d.daemonStores.GetSubtreeStore(ctx, createLogger(loggerSubtrees), appSettings)
	if err != nil {
		return err
	}

	// Get the temporary store
	var tempStore blob.Store

	tempStore, err = d.daemonStores.GetTempStore(ctx, createLogger(loggerTemp), appSettings)
	if err != nil {
		return err
	}

	// Get the UTXO store
	var utxoStore utxo.Store

	utxoStore, err = d.daemonStores.GetUtxoStore(ctx, createLogger(loggerUtxos), appSettings)
	if err != nil {
		return err
	}

	// Get the validator client
	var validatorClient validator.Interface

	validatorClient, err = d.daemonStores.GetValidatorClient(ctx, createLogger(loggerTxValidator), appSettings)
	if err != nil {
		return err
	}

	// Get the blockchain client
	var blockchainClient blockchain.ClientI

	blockchainClient, err = d.daemonStores.GetBlockchainClient(ctx, createLogger(loggerBlockchainClient), appSettings, serviceLegacy)
	if err != nil {
		return err
	}

	// Get the subtree validation client
	var subtreeValidationClient subtreevalidation.Interface

	subtreeValidationClient, err = d.daemonStores.GetSubtreeValidationClient(ctx, createLogger(loggerSubtreeValidation), appSettings)
	if err != nil {
		return err
	}

	// Get the block validation client
	var blockValidationClient blockvalidation.Interface

	blockValidationClient, err = d.daemonStores.GetBlockValidationClient(ctx, createLogger(loggerBlockValidation), appSettings)
	if err != nil {
		return err
	}

	// Get the block assembly client
	var blockassemblyClient *blockassembly.Client

	blockassemblyClient, err = blockassembly.NewClient(ctx, createLogger(loggerBlockAssembly), appSettings)
	if err != nil {
		return err
	}

	d.daemonStores.retainClient(blockassemblyClient)

	peerRegistryClient, err := d.daemonStores.GetPeerRegistryClient(ctx, createLogger(serviceLegacy), appSettings, "")
	if err != nil {
		// Non-fatal: the legacy service runs without dashboard peer visibility.
		createLogger(serviceLegacy).Warnf("[Legacy] peer registry client unavailable: %v", err)

		peerRegistryClient = nil
	}

	// Add the Legacy service to the ServiceManager
	return d.ServiceManager.AddService(serviceLegacyFormal, legacy.New(
		createLogger(serviceLegacy),
		appSettings,
		legacy.Dependencies{
			BlockchainClient:    blockchainClient,
			ValidationClient:    validatorClient,
			SubtreeStore:        subtreeStore,
			TempStore:           tempStore,
			UtxoStore:           utxoStore,
			SubtreeValidation:   subtreeValidationClient,
			BlockValidation:     blockValidationClient,
			BlockAssemblyClient: blockassemblyClient,
			PeerRegistry:        peerRegistryClient,
		},
	))
}

// validateServiceExclusions refuses service combinations that cannot share a
// daemon. Legacy and svp2p bridge the same P2P network with the same
// legacy_* settings and ports, so exactly one of them may run.
func validateServiceExclusions(startLegacy, startSvp2p bool) error {
	if startLegacy && startSvp2p {
		return errors.NewConfigurationError("legacy and svp2p cannot run together: they share ports and settings")
	}

	return nil
}

// startSvp2pService initializes and adds the svp2p service to the ServiceManager.
// It fetches the same ingestion dependencies startLegacyService fetches and
// injects them via svp2p.NewWithDeps, so the daemon always runs svp2p with
// block sync enabled.
func (d *Daemon) startSvp2pService(
	ctx context.Context,
	appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger,
) error {
	// Get the subtree store
	var subtreeStore blob.Store

	subtreeStore, err := d.daemonStores.GetSubtreeStore(ctx, createLogger(loggerSubtrees), appSettings)
	if err != nil {
		return err
	}

	// Get the temporary store
	var tempStore blob.Store

	tempStore, err = d.daemonStores.GetTempStore(ctx, createLogger(loggerTemp), appSettings)
	if err != nil {
		return err
	}

	// Get the UTXO store
	var utxoStore utxo.Store

	utxoStore, err = d.daemonStores.GetUtxoStore(ctx, createLogger(loggerUtxos), appSettings)
	if err != nil {
		return err
	}

	// Get the validator client
	var validatorClient validator.Interface

	validatorClient, err = d.daemonStores.GetValidatorClient(ctx, createLogger(loggerTxValidator), appSettings)
	if err != nil {
		return err
	}

	// Get the blockchain client
	blockchainClient, err := d.daemonStores.GetBlockchainClient(ctx, createLogger(loggerBlockchainClient), appSettings, serviceSvp2p)
	if err != nil {
		return err
	}

	// Get the subtree validation client
	var subtreeValidationClient subtreevalidation.Interface

	subtreeValidationClient, err = d.daemonStores.GetSubtreeValidationClient(ctx, createLogger(loggerSubtreeValidation), appSettings)
	if err != nil {
		return err
	}

	// Get the block validation client
	var blockValidationClient blockvalidation.Interface

	blockValidationClient, err = d.daemonStores.GetBlockValidationClient(ctx, createLogger(loggerBlockValidation), appSettings)
	if err != nil {
		return err
	}

	// Get the block assembly client
	var blockassemblyClient *blockassembly.Client

	blockassemblyClient, err = blockassembly.NewClient(ctx, createLogger(loggerBlockAssembly), appSettings)
	if err != nil {
		return err
	}

	d.daemonStores.retainClient(blockassemblyClient)

	peerRegistryClient, err := d.daemonStores.GetPeerRegistryClient(ctx, createLogger(serviceSvp2p), appSettings, "")
	if err != nil {
		// Non-fatal: the svp2p service runs without dashboard peer visibility.
		createLogger(serviceSvp2p).Warnf("[svp2p] peer registry client unavailable: %v", err)

		peerRegistryClient = nil
	}

	// Add the svp2p service to the ServiceManager
	return d.ServiceManager.AddService(serviceSvp2pFormal, svp2p.NewWithDeps(
		createLogger(serviceSvp2p),
		appSettings,
		blockchainClient,
		svp2p.Deps{
			ValidationClient:  validatorClient,
			SubtreeStore:      subtreeStore,
			TempStore:         tempStore,
			UtxoStore:         utxoStore,
			SubtreeValidation: subtreeValidationClient,
			BlockValidation:   blockValidationClient,
			BlockAssembly:     blockassemblyClient,
			PeerRegistry:      peerRegistryClient,
		},
	))
}

// startPrunerService initializes and adds the Pruner service to the ServiceManager.
func (d *Daemon) startPrunerService(ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger) error {
	logger := createLogger(loggerPruner)

	// Create the UTXO store for the Pruner service
	utxoStore, err := d.daemonStores.GetUtxoStore(ctx, createLogger(loggerUtxos), appSettings)
	if err != nil {
		return err
	}

	// Create the blockchain client for the Pruner service
	blockchainClient, err := d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, servicePruner,
	)
	if err != nil {
		return err
	}

	// Create the block assembly client for the Pruner service
	blockAssemblyClient, err := d.daemonStores.GetBlockAssemblyClient(ctx, createLogger(loggerBlockAssembly), appSettings)
	if err != nil {
		return err
	}

	// Add the Pruner service to the ServiceManager
	return d.ServiceManager.AddService(servicePrunerFormal, pruner.New(
		ctx,
		logger,
		appSettings,
		utxoStore,
		blockchainClient,
		blockAssemblyClient,
	))
}

func (d *Daemon) startProbeService(ctx context.Context, appSettings *settings.Settings,
	createLogger func(string) ulogger.Logger, blockPersisterRuns bool) error {
	blockchainClient, err := d.daemonStores.GetBlockchainClient(
		ctx, createLogger(loggerBlockchainClient), appSettings, serviceProbe,
	)
	if err != nil {
		return err
	}

	p2pClient, err := d.daemonStores.GetP2PClient(ctx, createLogger(loggerP2P), appSettings)
	if err != nil {
		return err
	}

	probeServer := probe.New(
		createLogger(loggerProbe),
		appSettings,
		blockchainClient,
		p2pClient,
	)

	if !blockPersisterRuns {
		probeServer.WithoutBlockPersister()
	}

	return d.ServiceManager.AddService(serviceProbeFormal, probeServer)
}

// createBanList creates, initializes, and starts periodic reload for a ban list.
// Returns nil if creation or initialization fails (service continues without bans).
func createBanList(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) banlist.Interface {
	bl, err := banlist.NewFromSettings(logger, appSettings)
	if err != nil {
		logger.Warnf("failed to create ban list: %v", err)
		return nil
	}

	if err := bl.Init(ctx); err != nil {
		logger.Warnf("failed to init ban list: %v", err)
		return nil
	}

	bl.StartPeriodicReload(ctx, 30*time.Second)
	return bl
}
