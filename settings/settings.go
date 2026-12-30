package settings

import (
	"errors" //nolint:depguard // refactor needed to use the internal errors package
	"fmt"
	"net/url"
	"runtime"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/ordishs/gocore"
)

// defaultCompactBlocksRecentTxs is the fallback capacity for
// legacy_compactBlocksRecentTxs, applied both when the key is unset and when
// it is set to a non-positive value.
const defaultCompactBlocksRecentTxs = 5000000

func NewSettings(alternativeContext ...string) *Settings {
	settingsContext := gocore.Config().GetContext()
	if len(alternativeContext) > 0 {
		settingsContext = alternativeContext[0]
	}

	params, err := chaincfg.GetChainParams(getString("network", "mainnet", alternativeContext...))
	if err != nil {
		panic(err)
	}

	blockMaxSize, err := ParseMemoryUnit(getString("blockmaxsize", "0", alternativeContext...)) // default to 0 - unlimited
	if err != nil {
		panic(err)
	}

	const blocksInADayOnAverage = 144

	globalBlockHeightRetention := getUint32("global_blockHeightRetention", blocksInADayOnAverage*2, alternativeContext...)

	// The double-spend window governs two behaviours: the mining hold-back in
	// queue eligibility and the time bound of the subtree-processor drain
	// (see BlockAssembly.DoubleSpendWindow longdesc). This key predates the
	// blockassembly_* naming convention; the prefixed key is canonical now
	// and the unprefixed one keeps working as a deprecated alias, so an
	// operator searching the config for the service name finds it.
	doubleSpendWindowMillis := getInt("blockassembly_doubleSpendWindowMillis", -1, alternativeContext...)
	if doubleSpendWindowMillis < 0 {
		doubleSpendWindowMillis = getInt("double_spend_window_millis", 0, alternativeContext...)
	}
	if doubleSpendWindowMillis < 0 {
		doubleSpendWindowMillis = 0 // milliseconds are never negative; treat as 0
	}
	doubleSpendWindow := time.Duration(doubleSpendWindowMillis) * time.Millisecond

	blacklistMap := getMultiStringMap("subtreevalidation_blacklisted_baseurls", "|", []string{}, alternativeContext...)

	warnRemovedKey("blockvalidation_legacy_unified_below_checkpoint",
		"blockvalidation_quick_validate_below_checkpoint now decides whether legacy blocks below the checkpoint are quick-validated; it defaults to true, and setting it to false keeps full validation of those blocks, apart from finishing an interrupted quick validation, on every UTXO store except one that nets below the checkpoint (utxoset)", alternativeContext...)

	return &Settings{
		Commit:              gocore.GetCommit(),
		Version:             gocore.GetVersion(),
		Context:             settingsContext,
		ServiceName:         getString("SERVICE_NAME", "teranode", alternativeContext...),
		TracingEnabled:      getBool("tracing_enabled", false, alternativeContext...),
		TracingSampleRate:   getFloat64("tracing_SampleRate", 0.01, alternativeContext...),
		TracingCollectorURL: getURL("tracing_collector_url", "http://localhost:4318", alternativeContext...),
		ClientName:          getString("clientName", "defaultClientName", alternativeContext...),
		DataFolder:          getString("dataFolder", "data", alternativeContext...),
		SecurityLevelHTTP:   getInt("securityLevelHTTP", 0, alternativeContext...),
		ServerCertFile:      getString("server_certFile", "", alternativeContext...),
		ServerKeyFile:       getString("server_keyFile", "", alternativeContext...),
		HTTPTrustedProxies:  getString("http_trustedProxies", "", alternativeContext...),
		Logger:              getString("logger", "", alternativeContext...),
		LogLevel:            getString("logLevel", "INFO", alternativeContext...),
		PrettyLogs:          getBool("prettyLogs", true, alternativeContext...),
		JSONLogging:         getBool("jsonLogging", false, alternativeContext...),
		Debug: DebugSettings{
			All:       getBool("debug_all", false, alternativeContext...),
			File:      getBool("debug_file", false, alternativeContext...),
			Blobstore: getBool("debug_blobstore", false, alternativeContext...),
			UTXOStore: getBool("debug_utxostore", false, alternativeContext...),
		},
		ProfilerAddr:                 getString("profilerAddr", "", alternativeContext...),
		BlockProfileRate:             getInt("profiler_blockProfileRate", 0, alternativeContext...),
		MutexProfileFraction:         getInt("profiler_mutexProfileFraction", 0, alternativeContext...),
		StatsPrefix:                  getString("stats_prefix", "gocore", alternativeContext...),
		PrometheusEndpoint:           getString("prometheusEndpoint", "", alternativeContext...),
		HealthCheckHTTPListenAddress: getString("health_check_httpListenAddress", ":8000", alternativeContext...),
		UseDatadogProfiler:           getBool("use_datadog_profiler", false, alternativeContext...),
		LocalTestStartFromState:      getString("local_test_start_from_state", "", alternativeContext...),
		PostgresCheckAddress:         getString("postgres_check_address", "localhost:5432", alternativeContext...),
		Postgres: PostgresSettings{
			MaxOpenConns:                   getInt("postgres_maxOpenConns", 50, alternativeContext...),
			MaxIdleConns:                   getInt("postgres_maxIdleConns", 10, alternativeContext...),
			ConnMaxLifetime:                getDuration("postgres_connMaxLifetime", 5*time.Minute, alternativeContext...),
			ConnMaxIdleTime:                getDuration("postgres_connMaxIdleTime", 1*time.Minute, alternativeContext...),
			RetryMaxAttempts:               getInt("postgres_retryMaxAttempts", 3, alternativeContext...),
			RetryBaseDelay:                 getDuration("postgres_retryBaseDelay", 100*time.Millisecond, alternativeContext...),
			RetryEnabled:                   getBool("postgres_retryEnabled", false, alternativeContext...),
			CircuitBreakerEnabled:          boolPtr(getBool("postgres_circuitBreakerEnabled", false, alternativeContext...)),
			CircuitBreakerFailureThreshold: getInt("postgres_circuitBreakerFailureThreshold", 5, alternativeContext...),
			CircuitBreakerHalfOpenMax:      getInt("postgres_circuitBreakerHalfOpenMax", 3, alternativeContext...),
			CircuitBreakerCooldown:         getDuration("postgres_circuitBreakerCooldown", 30*time.Second, alternativeContext...),
			CircuitBreakerFailureWindow:    getDuration("postgres_circuitBreakerFailureWindow", 10*time.Second, alternativeContext...),
		},
		UseCgoVerifier:             getBool("use_cgo_verifier", true, alternativeContext...),
		GRPCResolver:               getString("grpc_resolver", "", alternativeContext...),
		GRPCMaxRetries:             getInt("grpc_max_retries", 40, alternativeContext...),
		GRPCRetryBackoff:           getDuration("grpc_retry_backoff", 250*time.Millisecond, alternativeContext...),
		SecurityLevelGRPC:          getInt("security_level_grpc", 0, alternativeContext...),
		UsePrometheusGRPCMetrics:   getBool("use_prometheus_grpc_metrics", true, alternativeContext...),
		GRPCEnableReflection:       getBool("grpc_enable_reflection", false, alternativeContext...),
		GRPCAdminAPIKey:            strings.TrimSpace(getString("grpc_admin_api_key", "", alternativeContext...)),
		BlobHTTPAuthToken:          strings.TrimSpace(getString("blob_httpAuthToken", "", alternativeContext...)),
		GlobalBlockHeightRetention: globalBlockHeightRetention,
		BatcherDrainMode:           getBool("batcher_drainMode", false, alternativeContext...),
		BatcherBackground:          getBool("batcher_background", true, alternativeContext...),
		// Keep this default in sync with servicemanager.DefaultStopTimeout (30s).
		// It cannot reference that constant directly: util/servicemanager
		// transitively imports settings, so importing it here would create an
		// import cycle. The struct-tag default ("30s") mirrors this for docs.
		ServiceManagerStopTimeout: getDuration("service_manager_stopTimeout", 30*time.Second, alternativeContext...),

		ChainCfgParams: params,
		Policy: &PolicySettings{
			ExcessiveBlockSize: getInt("excessiveblocksize", 4294967296, alternativeContext...), // 4GB
			// TODO: change BlockMaxSize to uint64
			//nolint:gosec // G115: integer overflow conversion uint64 -> int (gosec)
			BlockMaxSize:    int(blockMaxSize),
			MaxTxSizePolicy: getInt("maxtxsizepolicy", 10485760, alternativeContext...), // 10MB
			MinMiningTxFee:  getFloat64("minminingtxfee", 0.00000500, alternativeContext...),
			MaxRawTxFee:     getUint64("maxrawtxfee", 10_000_000, alternativeContext...), // 0.1 BSV, matches bitcoin-sv DEFAULT_TRANSACTION_MAXFEE (COIN/10)
			// MaxOrphanTxSize:                 getInt("maxorphantxsize", 1000000, alternativeContext...),
			DataCarrierSize:              int64(getInt("datacarriersize", 1000000, alternativeContext...)),
			MaxScriptSizePolicy:          getInt("maxscriptsizepolicy", 100000000, alternativeContext...),           // 100MB
			MaxOpsPerScriptPolicy:        int64(getInt("maxopsperscriptpolicy", 4294967295, alternativeContext...)), // UINT32_MAX, matches bitcoin-sv DEFAULT_OPS_PER_SCRIPT_POLICY_AFTER_GENESIS
			MaxScriptNumLengthPolicy:     getInt("maxscriptnumlengthpolicy", 10000, alternativeContext...),          // 10K
			MaxPubKeysPerMultisigPolicy:  int64(getInt("maxpubkeyspermultisigpolicy", 0, alternativeContext...)),    // 0 is unlimited
			MaxTxSigopsCountsPolicy:      int64(getInt("maxtxsigopscountspolicy", 0, alternativeContext...)),        // 0 is unlimited
			MaxStackMemoryUsagePolicy:    getInt("maxstackmemoryusagepolicy", 104857600, alternativeContext...),     // 100MB
			MaxStackMemoryUsageConsensus: getInt("maxstackmemoryusageconsensus", 0, alternativeContext...),          // 0 is unlimited
			// LimitAncestorCount:              getInt("limitancestorcount", 1000000, alternativeContext...),
			// LimitCPFPGroupMembersCount:      getInt("limitcpfpgroupmemberscount", 1000000, alternativeContext...),
			AcceptNonStdOutputs: getBool("acceptnonstdoutputs", true, alternativeContext...),
			RequireStandard:     getBool("requirestandard", false, alternativeContext...),
			DataCarrier:         getBool("datacarrier", false, alternativeContext...),
			PermitBareMultisig:  getBool("permitbaremultisig", true, alternativeContext...),
			// MaxStdTxValidationDuration:    getInt("maxstdtxvalidationduration", 3, alternativeContext...),       // 3ms
			MaxNonStdTxValidationDuration: getInt("maxnonstdtxvalidationduration", 1000, alternativeContext...), // 1000ms
			// MaxTxChainValidationBudget:    getInt("maxtxchainvalidationbudget", 50, alternativeContext...),      // 50ms
			// ValidationClockCPU:              getBool("validationclockcpu", false, alternativeContext...),
			MinConsolidationFactor:          getInt("minconsolidationfactor", 20, alternativeContext...),
			MaxConsolidationInputScriptSize: getInt("maxconsolidationinputscriptsize", 150, alternativeContext...),
			MinConfConsolidationInput:       getInt("minconfconsolidationinput", 6, alternativeContext...),
			MinConsolidationInputMaturity:   getInt("minconsolidationinputmaturity", 6, alternativeContext...),
			AcceptNonStdConsolidationInput:  getBool("acceptnonstdconsolidationinput", false, alternativeContext...),
			MaxCoinsViewCacheSize:           getUint64("maxcoinsviewcachesize", 0, alternativeContext...),
		},
		Kafka: KafkaSettings{
			Blocks:                 getString("KAFKA_BLOCKS", "blocks", alternativeContext...),
			BlocksFinal:            getString("KAFKA_BLOCKS_FINAL", "blocks-final", alternativeContext...),
			Hosts:                  getString("KAFKA_HOSTS", "localhost:9092", alternativeContext...),
			InvalidBlocks:          getString("KAFKA_INVALID_BLOCKS", "invalid-blocks", alternativeContext...),
			InvalidSubtrees:        getString("KAFKA_INVALID_SUBTREES", "invalid-subtrees", alternativeContext...),
			LegacyInv:              getString("KAFKA_LEGACY_INV", "legacy-inv", alternativeContext...),
			Partitions:             getInt("KAFKA_PARTITIONS", 1, alternativeContext...),
			Port:                   getInt("KAFKA_PORT", 9092, alternativeContext...),
			RejectedTx:             getString("KAFKA_REJECTEDTX", "rejectedtx", alternativeContext...),
			ReplicationFactor:      getInt("KAFKA_REPLICATION_FACTOR", 1, alternativeContext...),
			Subtrees:               getString("KAFKA_SUBTREES", "subtrees", alternativeContext...),
			TxMeta:                 getString("KAFKA_TXMETA", "txmeta", alternativeContext...),
			UnitTest:               getString("KAFKA_UNITTEST", "unittest", alternativeContext...),
			ValidatorTxsConfig:     getURL("kafka_validatortxsConfig", "", alternativeContext...),
			TxMetaConfig:           getURL("kafka_txmetaConfig", "", alternativeContext...),
			LegacyInvConfig:        getURL("kafka_legacyInvConfig", "", alternativeContext...),
			BlocksFinalConfig:      getURL("kafka_blocksFinalConfig", "", alternativeContext...),
			RejectedTxConfig:       getURL("kafka_rejectedTxConfig", "", alternativeContext...),
			InvalidBlocksConfig:    getURL("kafka_invalidBlocksConfig", "", alternativeContext...),
			InvalidSubtreesConfig:  getURL("kafka_invalidSubtreesConfig", "", alternativeContext...),
			TxPolicyRejected:       getString("KAFKA_TX_POLICY_REJECTED", "tx-policy-rejected", alternativeContext...),
			TxPolicyRejectedConfig: getURL("kafka_txPolicyRejectedConfig", "", alternativeContext...),
			SubtreesConfig:         getURL("kafka_subtreesConfig", "", alternativeContext...),
			BlocksConfig:           getURL("kafka_blocksConfig", "", alternativeContext...),
			// TLS settings
			EnableTLS:     getBool("KAFKA_ENABLE_TLS", false, alternativeContext...),
			TLSSkipVerify: getBool("KAFKA_TLS_SKIP_VERIFY", false, alternativeContext...),
			TLSCAFile:     getString("KAFKA_TLS_CA_FILE", "", alternativeContext...),
			TLSCertFile:   getString("KAFKA_TLS_CERT_FILE", "", alternativeContext...),
			TLSKeyFile:    getString("KAFKA_TLS_KEY_FILE", "", alternativeContext...),
			// Debug logging
			EnableDebugLogging: getBool("kafka_enable_debug_logging", false, alternativeContext...),
			Scheme:             getString("KAFKA_SCHEMA", "http", alternativeContext...),
		},
		Aerospike: AerospikeSettings{
			Debug:                           getBool("aerospike_debug", false, alternativeContext...),
			Host:                            getString("aerospike_host", "localhost", alternativeContext...),
			BatchPolicyURL:                  getURL("aerospike_batchPolicy", "defaultBatchPolicy", alternativeContext...),
			ReadPolicyURL:                   getURL("aerospike_readPolicy", "defaultReadPolicy", alternativeContext...),
			WritePolicyURL:                  getURL("aerospike_writePolicy", "defaultWritePolicy", alternativeContext...),
			QueryPolicyURL:                  getURL("aerospike_queryPolicy", "defaultQueryPolicy", alternativeContext...),
			Port:                            getInt("aerospike_port", 3000, alternativeContext...),
			UseDefaultBasePolicies:          getBool("aerospike_useDefaultBasePolicies", false, alternativeContext...),
			UseDefaultPolicies:              getBool("aerospike_useDefaultPolicies", false, alternativeContext...),
			WarmUp:                          getBool("aerospike_warmUp", true, alternativeContext...),
			StoreBatcherDuration:            getDuration("aerospike_storeBatcherDuration", 0, alternativeContext...),
			StatsRefreshDuration:            getDuration("aerospike_statsRefresh", 5*time.Second, alternativeContext...),
			EnableSpendFilterExpressions:    getBool("aerospike_enable_spend_filter_expressions", false, alternativeContext...),
			EnableSetMinedFilterExpressions: getBool("aerospike_enable_setmined_filter_expressions", false, alternativeContext...),
			EnablePreserveFilterExpressions: getBool("aerospike_enable_preserve_filter_expressions", false, alternativeContext...),
			UseSeparateUDFMinedModule:       getBool("aerospike_use_separate_udf_mined_module", false, alternativeContext...),
			SeparateSpendUDFModuleCount:     getInt("aerospike_separate_udf_spend_module_count", 0, alternativeContext...),
			UseNativeTeranodeOps:            getBool("aerospike_use_native_teranode_ops", false, alternativeContext...),
			EnableClientMetrics:             getBool("aerospike_enable_client_metrics", true, alternativeContext...),
			SemaphoreMultiplier:             getFloat64("aerospike_semaphore_multiplier", 1.0, alternativeContext...),
			OverloadRetryMaxElapsed:         getDuration("aerospike_overload_retry_max_elapsed", 2*time.Minute, alternativeContext...),
			OverloadRetryBaseBackoff:        getDuration("aerospike_overload_retry_base_backoff", 50*time.Millisecond, alternativeContext...),
			OverloadRetryMaxBackoff:         getDuration("aerospike_overload_retry_max_backoff", 5*time.Second, alternativeContext...),
		},
		Alert: AlertSettings{
			GenesisKeys:                            getMultiString("alert_genesis_keys", "|", []string{}, alternativeContext...),
			P2PPrivateKey:                          getString("alert_p2p_private_key", "", alternativeContext...),
			ProtocolID:                             getString("alert_protocol_id", "", alternativeContext...),
			StoreURL:                               getURL("alert_store", "sqlite:///alert", alternativeContext...),
			TopicName:                              getString("alert_topic_name", "", alternativeContext...),
			P2PPort:                                getPort("ALERT_P2P_PORT", 9908, alternativeContext...),
			P2PBootstrapPeer:                       getString("alert_p2p_bootstrap_peer", "", alternativeContext...),
			P2PAllowPrivateIPs:                     getBool("alert_p2p_allow_private_ips", false, alternativeContext...),
			P2PPeerDiscoveryInterval:               getDuration("alert_p2p_peer_discovery_interval", 10*time.Minute, alternativeContext...),
			P2PDHTMode:                             getString("alert_p2p_dht_mode", "client", alternativeContext...),
			ConfiscationAllowReassignWithoutScript: getBool("alert_confiscationAllowReassignWithoutScript", false, alternativeContext...),
			HealthAddress:                          getString("alert_healthAddress", "", alternativeContext...),
			StartupTimeout:                         getDuration("alert_startupTimeout", 5*time.Minute, alternativeContext...),
		},
		Asset: AssetSettings{
			APIPrefix:               getString("asset_apiPrefix", "/api/v1", alternativeContext...),
			CentrifugeListenAddress: getString("asset_centrifugeListenAddress", ":8892", alternativeContext...),
			CentrifugeAllowOrigins:  getString("asset_centrifugeAllowOrigins", "", alternativeContext...),
			CentrifugeDisable:       getBool("asset_centrifuge_disable", false, alternativeContext...),
			HTTPAddress:             getString("asset_httpAddress", "http://localhost:8090/api/v1", alternativeContext...),
			HTTPPublicAddress:       getString("asset_httpPublicAddress", "", alternativeContext...),
			HTTPListenAddress:       getString("asset_httpListenAddress", ":8090", alternativeContext...),
			HTTPPort:                getPort("ASSET_HTTP_PORT", 8090, alternativeContext...),
			SignHTTPResponses:       getBool("asset_sign_http_responses", false, alternativeContext...),
			EchoDebug:               getBool("ECHO_DEBUG", false, alternativeContext...),
			PropagationPublicURL:    getString("asset_propagation_public_url", "", alternativeContext...),
			PropagationProxyEnabled: getBool("asset_propagation_proxy_enabled", true, alternativeContext...),
			PropagationProxyAddress: getString("asset_propagation_proxy_address", "http://localhost:8833", alternativeContext...),

			// Rate limiting and access control
			HTTPRateLimit:                getInt("asset_httpRateLimit", 1024, alternativeContext...),
			HTTPHeavyRateLimit:           getInt("asset_httpHeavyRateLimit", 10, alternativeContext...),
			HTTPHeavyRateBurst:           getInt("asset_httpHeavyRateBurst", 0, alternativeContext...),
			HTTPPeerRateMultiplier:       getInt("asset_httpPeerRateMultiplier", 5, alternativeContext...),
			HTTPMinerRateLimit:           getInt("asset_httpMinerRateLimit", 0, alternativeContext...),
			HTTPBodyLimit:                getString("asset_httpBodyLimit", "100MB", alternativeContext...),
			TrustedProxyCIDRs:            getString("asset_trustedProxyCIDRs", "", alternativeContext...),
			PeerAuthAllowlist:            getString("asset_peerAuthAllowlist", "", alternativeContext...),
			PeerMinerReputationThreshold: getFloat64("asset_peerMinerReputationThreshold", 50.0, alternativeContext...),

			// Concurrency limits for repository methods (0 = unlimited, -1 = NumCPU(), anything else is the specific limit)
			ConcurrencyGetTransaction:           getInt("asset_concurrency_get_transaction", 0, alternativeContext...),
			ConcurrencyGetTransactionMeta:       getInt("asset_concurrency_get_transaction_meta", 0, alternativeContext...),
			ConcurrencyGetSubtreeData:           getInt("asset_concurrency_get_subtree_data", 2, alternativeContext...),
			ConcurrencyGetSubtreeDataReader:     getInt("asset_concurrency_get_subtree_data_reader", 4, alternativeContext...),
			ConcurrencySubtreeDataCreate:        getInt("asset_concurrency_subtree_data_create", 4, alternativeContext...),
			ConcurrencyGetSubtreeTransactions:   getInt("asset_concurrency_get_subtree_transactions", 2, alternativeContext...),
			ConcurrencyGetSubtreeExists:         getInt("asset_concurrency_get_subtree_exists", 0, alternativeContext...),
			ConcurrencyGetSubtreeHead:           getInt("asset_concurrency_get_subtree_head", 0, alternativeContext...),
			ConcurrencyGetUtxo:                  getInt("asset_concurrency_get_utxo", 0, alternativeContext...),
			ConcurrencyGetLegacyBlockReader:     getInt("asset_concurrency_get_legacy_block_reader", 0, alternativeContext...),      // 0 = unlimited (opt-in cap)
			ConcurrencyGetLegacyBlockReaderPeer: getInt("asset_concurrency_get_legacy_block_reader_peer", 0, alternativeContext...), // 0 = unlimited (opt-in cap)

			// Streaming configuration
			LegacyPeerPoolToken:             getString("asset_legacyPeerPoolToken", "", alternativeContext...),
			SubtreeDataStreamingChunkSize:   getInt("asset_subtreeDataStreamingChunkSize", 10000, alternativeContext...),
			SubtreeDataStreamingConcurrency: getInt("asset_subtreeDataStreamingConcurrency", 2, alternativeContext...),

			// Batch and response admission budgets and detail switches. Each default preserves today's
			// behaviour (0, false, empty, or true for the public*Detail/txMetaRawEnabled switches),
			// except asset_maxBatchRecords, which defaults to 16384. Several keys are already wired
			// (enforced for any non-default value) while others remain warn-only prep - see each key's
			// own longdesc for its current status.
			MaxBatchRecords:       getInt("asset_maxBatchRecords", 16384, alternativeContext...),
			MaxBatchResponseBytes: getInt64("asset_maxBatchResponseBytes", 0, alternativeContext...),
			MaxUTXOsPerTx:         getInt("asset_maxUTXOsPerTx", 0, alternativeContext...),

			// Numeric bounds, enforced by their handlers now (see asset_settings.go)
			MaxBlockHeaders: getInt("asset_maxBlockHeaders", 0, alternativeContext...),
			MaxLastNBlocks:  getInt("asset_maxLastNBlocks", 0, alternativeContext...),
			// Floored at 100, the default blockvalidation_fetch_large_batch_size: the
			// catchup client rejects any batch shorter than it asked for, so a lower cap
			// breaks every batch of peer catchup from this node.
			MaxNBlocks:                   getIntFloorUnlessZero("asset_maxNBlocks", 0, 100, "blockvalidation_fetch_large_batch_size", alternativeContext...),
			RequireAuthCredentials:       getBool("asset_requireAuthCredentials", true, alternativeContext...),
			SecureCookies:                getBool("asset_secureCookies", false, alternativeContext...),
			CORSAllowOrigins:             getString("asset_corsAllowOrigins", "", alternativeContext...),
			EnforcePostAuth:              getBool("asset_enforcePostAuth", false, alternativeContext...),
			MaxWebsocketConnections:      getInt("asset_maxWebsocketConnections", 0, alternativeContext...),
			MaxWebsocketConnectionsPerIP: getInt("asset_maxWebsocketConnectionsPerIP", 0, alternativeContext...),
			WebsocketReadLimit:           getInt64("asset_websocketReadLimit", 0, alternativeContext...),
			SubtreeStreamConcurrency:     getInt("asset_subtreeStreamConcurrency", 0, alternativeContext...),
			PublicErrorDetail:            getBool("asset_publicErrorDetail", true, alternativeContext...),
			PublicHealthDetail:           getBool("asset_publicHealthDetail", true, alternativeContext...),
			HealthStrictStatus:           getBool("asset_healthStrictStatus", false, alternativeContext...),
			PublicPeersDetail:            getBool("asset_publicPeersDetail", true, alternativeContext...),
			TxMetaRawEnabled:             getBool("asset_txMetaRawEnabled", true, alternativeContext...),
			MaxBlockGraphPoints:          getInt("asset_maxBlockGraphPoints", 0, alternativeContext...),
		},
		Block: BlockSettings{
			MinedCacheMaxMB:                       getInt("blockMinedCacheMaxMB", 256, alternativeContext...),
			CheckDuplicateTransactionsConcurrency: getInt("block_checkDuplicateTransactionsConcurrency", -1, alternativeContext...),
			GetAndValidateSubtreesConcurrency:     getInt("block_getAndValidateSubtreesConcurrency", -1, alternativeContext...),
			ValidOrderAndBlessedConcurrency:       getInt("block_validOrderAndBlessedConcurrency", -1, alternativeContext...),
			BlockStore:                            getURL("blockstore", "file://./data/blockstore", alternativeContext...),
			FailFastValidation:                    getBool("blockvalidation_fail_fast_validation", true, alternativeContext...),
			FinalizeBlockValidationConcurrency:    getInt("blockvalidation_finalizeBlockValidationConcurrency", 8, alternativeContext...),
			GetMissingTransactions:                getInt("blockvalidation_getMissingTransactions", 32, alternativeContext...),
			QuorumTimeout:                         getDuration("block_quorum_timeout", 10*time.Second, alternativeContext...),
			ProcessTxMetaUsingStoreBatchSize:      getInt("blockvalidation_processTxMetaUsingStore_BatchSize", 1024, alternativeContext...),
			UTXOPersisterBufferSize:               getString("utxoPersister_buffer_size", "256KB", alternativeContext...),
			UTXOPersisterLivenessStallTimeout:     getDuration("utxoPersister_livenessStallTimeout", 0, alternativeContext...),
			UTXOPersisterDirect:                   getBool("direct", true, alternativeContext...),
			TxStore:                               getURL("txstore", "", alternativeContext...),
			UtxoStore:                             getURL("txmeta_store", "", alternativeContext...),
			FileStoreReadConcurrency:              getInt("filestore_read_concurrency", 768, alternativeContext...),
			FileStoreWriteConcurrency:             getInt("filestore_write_concurrency", 256, alternativeContext...),
			FileStoreUseSystemLimits:              getBool("filestore_use_system_limits", true, alternativeContext...),
			DiskMapDirs:                           getMultiString("block_diskMapDirs", "|", []string{}, alternativeContext...),
			ParentSpendsCapacityMultiplier:        getUint64("block_parentSpendsCapacityMultiplier", 2, alternativeContext...),
		},
		BlockPersister: BlockPersisterSettings{
			Store:             getURL("blockpersister_store", "file://./data/blockstore", alternativeContext...),
			HTTPListenAddress: getString("blockpersister_httpListenAddress", "127.0.0.1:8083", alternativeContext...),
			HTTPAuthToken:     strings.TrimSpace(getString("blockpersister_httpAuthToken", "", alternativeContext...)),
			Concurrency:       getInt("blockpersister_concurrency", 8, alternativeContext...),
			SkipUTXODelete:    getBool("blockpersister_skipUTXODelete", false, alternativeContext...),
			PersistSleep:      getDuration("blockpersister_persistSleep", 10*time.Second, alternativeContext...),
			ProcessUTXOFiles:  getBool("blockpersister_processUTXOFiles", true, alternativeContext...),
		},
		BlockAssembly: BlockAssemblySettings{
			LivenessStallTimeout:                 getDuration("blockassembly_livenessStallTimeout", 0, alternativeContext...),
			ReorgStoreDeadline:                   getDuration("blockassembly_reorgStoreDeadline", 0, alternativeContext...),
			StoreQueueMaxMB:                      getInt("blockassembly_storeQueueMaxMB", 4096, alternativeContext...),
			StoredPrefixTemplate:                 getBool("blockassembly_storedPrefixTemplate", false, alternativeContext...),
			ReorgFastPath:                        getBool("blockassembly_reorgFastPath", false, alternativeContext...),
			ReorgAwaitedSubtrees:                 getInt("blockassembly_reorgAwaitedSubtrees", 0, alternativeContext...),
			ReconcileInterval:                    getDuration("blockassembly_reconcileInterval", 30*time.Second, alternativeContext...),
			Disabled:                             getBool("blockassembly_disabled", false, alternativeContext...),
			GenerateTipWaitTimeout:               getDuration("blockassembly_generateTipWaitTimeout", DefaultGenerateTipWaitTimeout, alternativeContext...),
			GRPCAddress:                          getString("blockassembly_grpcAddress", "localhost:8085", alternativeContext...),
			GRPCListenAddress:                    getString("blockassembly_grpcListenAddress", ":8085", alternativeContext...),
			GRPCMaxRetries:                       getInt("blockassembly_grpcMaxRetries", 3, alternativeContext...),
			GRPCRetryBackoff:                     getDuration("blockassembly_grpcRetryBackoff", 2*time.Second, alternativeContext...),
			LocalDAHCache:                        getString("blockassembly_localDAHCache", "", alternativeContext...),
			MaxBlockReorgRollback:                getInt("blockassembly_maxBlockReorgRollback", 100, alternativeContext...),
			MoveBackBlockConcurrency:             getInt("blockassembly_moveBackBlockConcurrency", 375, alternativeContext...),
			ProcessRemainderTxHashesConcurrency:  getInt("blockassembly_processRemainderTxHashesConcurrency", 375, alternativeContext...),
			SendBatchSize:                        getInt("blockassembly_sendBatchSize", 100, alternativeContext...),
			SendBatchTimeout:                     getInt("blockassembly_sendBatchTimeout", 2, alternativeContext...),
			SendBatchMaxConcurrent:               getInt("blockassembly_sendBatchMaxConcurrent", 0, alternativeContext...),
			SendBatchTickerIntervalMillis:        getInt("blockassembly_sendBatchTickerIntervalMillis", 0, alternativeContext...),
			SubtreeProcessorBatcherSize:          getInt("blockassembly_subtreeProcessorBatcherSize", 1000, alternativeContext...),
			SubtreeProcessorConcurrentReads:      getInt("blockassembly_subtreeProcessorConcurrentReads", 375, alternativeContext...),
			NewSubtreeChanBuffer:                 getInt("blockassembly_newSubtreeChanBuffer", 1_000, alternativeContext...),
			SubtreeRetryChanBuffer:               getInt("blockassembly_subtreeRetryChanBuffer", 1_000, alternativeContext...),
			SubtreeStorageWorkers:                getInt("blockassembly_subtreeStorageWorkers", 4, alternativeContext...),
			SubtreeStorageMetaWorkers:            getInt("blockassembly_subtreeStorageMetaWorkers", 0, alternativeContext...),
			SubtreeStorageWriters:                getInt("blockassembly_subtreeStorageWriters", 0, alternativeContext...),
			SubmitMiningSolutionWaitForResponse:  getBool("blockassembly_SubmitMiningSolution_waitForResponse", true, alternativeContext...),
			InitialMerkleItemsPerSubtree:         getInt("initial_merkle_items_per_subtree", 1_048_576, alternativeContext...),
			MinimumMerkleItemsPerSubtree:         getInt("minimum_merkle_items_per_subtree", 1024, alternativeContext...),
			MaximumMerkleItemsPerSubtree:         getInt("maximum_merkle_items_per_subtree", 1024*1024, alternativeContext...),
			DoubleSpendWindow:                    doubleSpendWindow,
			MaxGetReorgHashes:                    getInt("blockassembly_maxGetReorgHashes", 10_000, alternativeContext...),
			CoinbaseRecoveryMaxGapBlocks:         getInt("blockassembly_coinbaseRecoveryMaxGapBlocks", 200, alternativeContext...),
			CoinbaseRecoveryConsecutiveGood:      getInt("blockassembly_coinbaseRecoveryConsecutiveGood", 6, alternativeContext...),
			CoinbaseRecoveryMaxAttempts:          getInt("blockassembly_coinbaseRecoveryMaxAttempts", 3, alternativeContext...),
			MinerWalletPrivateKeys:               getMultiString("miner_wallet_private_keys", "|", []string{}, alternativeContext...),
			EmergencyDifficultyDelay:             getDuration("blockassembly_emergencyDifficultyDelay", 0, alternativeContext...),
			DifficultyCache:                      getBool("blockassembly_difficultyCache", true, alternativeContext...),
			UseDynamicSubtreeSize:                getBool("blockassembly_useDynamicSubtreeSize", false, alternativeContext...),
			BlockchainSubscriptionTimeout:        getDuration("blockassembly_blockchainSubscriptionTimeout", 5*time.Minute, alternativeContext...),
			OnRestartValidateParentChain:         getBool("blockassembly_onRestartValidateParentChain", true, alternativeContext...),
			ParentValidationBatchSize:            getInt("blockassembly_parentValidationBatchSize", 1000, alternativeContext...),
			OnRestartRemoveInvalidParentChainTxs: getBool("blockassembly_onRestartRemoveInvalidParentChainTxs", true, alternativeContext...),
			UseColumnarBatch:                     getBool("blockassembly_useColumnarBatch", false, alternativeContext...),
			UnminedTxDiskSortPaths:               getMultiString("blockassembly_unminedTxDiskSortPath", "|", []string{}, alternativeContext...),
			UnminedTxDiskSortEnabled:             getBool("blockassembly_unminedTxDiskSortEnabled", false, alternativeContext...),
			UnminedLoadingBatchSize:              getInt("blockassembly_unminedLoadingBatchSize", 1024*1024*10, alternativeContext...), // 10 million
			UnminedTxSortBufferRecords:           getInt("blockassembly_unminedTxSortBufferRecords", 32*1024*1024, alternativeContext...),
			SubtreeAnnouncementInterval:          getDuration("blockassembly_subtreeAnnouncementInterval", 10*time.Second, alternativeContext...),
			ParallelSetIfNotExistsThreshold:      getInt("blockassembly_parallelSetIfNotExistsThreshold", 10_000, alternativeContext...),
			SplitMapBuckets:                      getInt("blockassembly_splitMapBuckets", 16*1024, alternativeContext...),
			StoreTxInpointsForSubtreeMeta:        getBool("blockassembly_storeTxInpointsForSubtreeMeta", true, alternativeContext...),
			IdleSleepDuration:                    getDuration("blockassembly_idle_sleep_duration", 10*time.Millisecond, alternativeContext...),
			MaxQueueItems:                        getInt64("blockassembly_maxQueueItems", 0, alternativeContext...),
			QueueFullWaitTimeout:                 getDuration("blockassembly_queueFullWaitTimeout", 100*time.Millisecond, alternativeContext...),
			MinedTxSetRetention:                  getDuration("blockassembly_minedTxSetRetention", 10*time.Second, alternativeContext...),
			MaxTransactionsInMemory:              getUint64("blockassembly_maxTransactionsInMemory", 0, alternativeContext...),
			TxMapDirs:                            getMultiString("blockassembly_txMapDirs", "|", []string{}, alternativeContext...),
			SubtreeMmapDir:                       getString("blockassembly_subtreeMmapDir", "", alternativeContext...),
		},

		BlockChain: BlockChainSettings{
			GRPCAddress:                getString("blockchain_grpcAddress", "localhost:8087", alternativeContext...),
			GRPCListenAddress:          getString("blockchain_grpcListenAddress", ":8087", alternativeContext...),
			HTTPListenAddress:          getString("blockchain_httpListenAddress", ":8082", alternativeContext...),
			MaxRetries:                 getInt("blockchain_maxRetries", 3, alternativeContext...),
			RetrySleep:                 getInt("blockchain_retrySleep", 1000, alternativeContext...),
			StoreURL:                   getURL("blockchain_store", "sqlite:///blockchain", alternativeContext...),
			FSMStateRestore:            getBool("fsm_state_restore", false, alternativeContext...),
			FSMStateChangeDelay:        getDuration("fsm_state_change_delay", 0, alternativeContext...),
			StoreDBTimeoutMillis:       getInt("blockchain_store_dbTimeoutMillis", DefaultBlockchainStoreDBTimeoutMillis, alternativeContext...),
			InitializeNodeInState:      strings.TrimSpace(getString("blockchain_initializeNodeInState", "", alternativeContext...)),
			PostgresPool:               getPostgresPoolSettings("blockchain", alternativeContext...),
			UseInMemoryChainCheck:      getBool("blockchain_use_in_memory_chain_check", false, alternativeContext...),
			ChainCheckShadowCompare:    getBool("blockchain_chain_check_shadow_compare", true, alternativeContext...),
			HeartbeatInterval:          getDuration("blockchain_heartbeat_interval", 10*time.Second, alternativeContext...),
			RawMinerTag:                getBool("blockchain_raw_miner_tag", false, alternativeContext...),
			PeerRegistryStore:          getURL("blockchain_peerRegistryStore", "", alternativeContext...),
			PeerRegistrySaveInterval:   getDuration("blockchain_peerRegistrySaveInterval", 60*time.Second, alternativeContext...),
			MaxBlockHeadersPerRequest:  getInt("blockchain_maxBlockHeadersPerRequest", 1000000, alternativeContext...),
			MaxMedianTimePastHeights:   getInt("blockchain_maxMedianTimePastHeights", 10000, alternativeContext...),
			MaxBlocksByHeightRange:     getInt("blockchain_maxBlocksByHeightRange", 2000, alternativeContext...),
			GenerationalCacheCapacity:  getInt("blockchain_generationalCacheCapacity", 100000, alternativeContext...),
			MaxInvalidBlocksPerRequest: getInt("blockchain_maxInvalidBlocksPerRequest", 10000, alternativeContext...),
			LaneLeaseRenewInterval:     getDuration("blockchain_laneLeaseRenewInterval", 30*time.Second, alternativeContext...),
			LaneLeaseStopAfter:         getDuration("blockchain_laneLeaseStopAfter", 2*time.Minute, alternativeContext...),
			LaneLeaseCloseAfter:        getDuration("blockchain_laneLeaseCloseAfter", 3*time.Minute, alternativeContext...),
			LaneGrantMin:               getUint64AtLeast("blockchain_laneGrantMin", 10_000, 1, alternativeContext...),
			LaneGrantDuration:          getDuration("blockchain_laneGrantDuration", 2*time.Minute, alternativeContext...),
			RequireAlertSystem:         getBool("blockchain_requireAlertSystem", true, alternativeContext...),
		},
		BlockValidation: BlockValidationSettings{
			MaxRetries:                                getInt("blockValidationMaxRetries", 3, alternativeContext...),
			RetrySleep:                                getDuration("blockValidationRetrySleep", 1*time.Second, alternativeContext...),
			GRPCAddress:                               getString("blockvalidation_grpcAddress", "localhost:8088", alternativeContext...),
			GRPCListenAddress:                         getString("blockvalidation_grpcListenAddress", ":8088", alternativeContext...),
			LocalSetTxMinedConcurrency:                getInt("blockvalidation_localSetTxMinedConcurrency", 8, alternativeContext...),
			MaxPreviousBlockHeadersToCheck:            getUint64("blockvalidation_maxPreviousBlockHeadersToCheck", 100, alternativeContext...),
			MissingTransactionsBatchSize:              getInt("blockvalidation_missingTransactionsBatchSize", 5000, alternativeContext...),
			ProcessTxMetaUsingCacheBatchSize:          getInt("blockvalidation_processTxMetaUsingCache_BatchSize", 1024, alternativeContext...),
			ProcessTxMetaUsingCacheConcurrency:        getInt("blockvalidation_processTxMetaUsingCache_Concurrency", 32, alternativeContext...),
			ProcessTxMetaUsingCacheMissingTxThreshold: getInt("blockvalidation_processTxMetaUsingCache_MissingTxThreshold", 1, alternativeContext...),
			ProcessTxMetaUsingStoreBatchSize:          getInt("blockvalidation_processTxMetaUsingStore_BatchSize", 1024, alternativeContext...),
			ProcessTxMetaUsingStoreConcurrency:        getInt("blockvalidation_processTxMetaUsingStore_Concurrency", max(4, runtime.NumCPU()/2), alternativeContext...),
			ProcessTxMetaUsingStoreMissingTxThreshold: getInt("blockvalidation_processTxMetaUsingStore_MissingTxThreshold", 1, alternativeContext...),
			ProcessTxMetaUsingStoreRetries:            getInt("blockvalidation_processTxMetaUsingStore_Retries", 3, alternativeContext...),
			SkipCheckParentMined:                      getBool("blockvalidation_skipCheckParentMined", false, alternativeContext...),
			SubtreeFoundChConcurrency:                 getInt("blockvalidation_subtreeFoundChConcurrency", 1, alternativeContext...),
			SubtreeValidationAbandonThreshold:         getInt("blockvalidation_subtree_validation_abandon_threshold", 1, alternativeContext...),
			ValidateBlockSubtreesConcurrency:          getInt("blockvalidation_validateBlockSubtreesConcurrency", max(4, runtime.NumCPU()/2), alternativeContext...),
			ValidationMaxRetries:                      getInt("blockvalidation_validation_max_retries", 3, alternativeContext...),
			ValidationRetrySleep:                      getDuration("blockvalidation_validation_retry_sleep", 5*time.Second, alternativeContext...),
			OptimisticMining:                          getBool("blockvalidation_optimistic_mining", true, alternativeContext...),
			OptimisticMiningPeerBlocks:                getBool("blockvalidation_optimistic_mining_peer_blocks", false, alternativeContext...),
			IsParentMinedRetryMaxRetry:                getInt("blockvalidation_isParentMined_retry_max_retry", 45, alternativeContext...),
			IsParentMinedRetryBackoffMultiplier:       getInt("blockvalidation_isParentMined_retry_backoff_multiplier", 4, alternativeContext...),
			IsParentMinedRetryBackoffDuration:         getDuration("blockvalidation_isParentMined_retry_backoff_duration", 20*time.Millisecond, alternativeContext...),
			SubtreeGroupConcurrency:                   getInt("blockvalidation_subtreeGroupConcurrency", 1, alternativeContext...),
			BlockFoundChBufferSize:                    getInt("blockvalidation_blockFoundCh_buffer_size", 1000, alternativeContext...),
			ValidationWarmupCount:                     getInt("blockvalidation_validation_warmup_count", 128, alternativeContext...),
			BatchMissingTransactions:                  getBool("blockvalidation_batch_missing_transactions", false, alternativeContext...),
			CheckSubtreeFromBlockTimeout:              getDuration("blockvalidation_check_subtree_from_block_timeout", 5*time.Minute, alternativeContext...),
			SubtreeDataFetchTimeout:                   getDuration("blockvalidation_subtree_data_fetch_timeout", DefaultSubtreeDataFetchTimeout, alternativeContext...),
			SubtreeMetaPeerFetchTimeout:               getDuration("blockvalidation_subtree_meta_peer_fetch_timeout", DefaultSubtreeMetaPeerFetchTimeout, alternativeContext...),
			CheckSubtreeFromBlockRetries:              getInt("blockvalidation_check_subtree_from_block_retries", 5, alternativeContext...),
			CheckSubtreeFromBlockRetryBackoffDuration: getDuration("blockvalidation_check_subtree_from_block_retry_backoff_duration", 30*time.Second, alternativeContext...),
			SecretMiningThreshold:                     getUint32("blockvalidation_secret_mining_threshold", uint32(params.CoinbaseMaturity-1), alternativeContext...), // golint:nolint
			PreviousBlockHeaderCount:                  getUint64AtLeast("blockvalidation_previous_block_header_count", 100, MedianTimeSpan, alternativeContext...),
			MaxBlocksBehindBlockAssembly:              getInt("blockvalidation_maxBlocksBehindBlockAssembly", 20, alternativeContext...),
			PeriodicProcessingInterval:                getDuration("blockvalidation_periodic_processing_interval", 1*time.Minute, alternativeContext...),
			RecentBlockIDsLimit:                       getUint64("blockvalidation_recentBlockIDsLimit", 50000, alternativeContext...),
			SubtreeMmapDir:                            getString("blockvalidation_subtreeMmapDir", "", alternativeContext...),
			// Catchup configuration
			CatchupChBufferSize:                   getInt("blockvalidation_catchupCh_buffer_size", 100, alternativeContext...),
			UseCatchupWhenBehind:                  getBool("blockvalidation_useCatchupWhenBehind", false, alternativeContext...),
			CatchupConcurrency:                    getInt("blockvalidation_catchupConcurrency", max(4, runtime.NumCPU()/2), alternativeContext...),
			CatchupMaxRetries:                     getInt("blockvalidation_catchup_max_retries", 3, alternativeContext...),
			CatchupRetryBackoff:                   getDuration("blockvalidation_catchup_retry_backoff", time.Second, alternativeContext...),
			CatchupMaxAttemptsPerBlock:            getInt("blockvalidation_catchup_max_attempts_per_block", 5, alternativeContext...),
			MaxCorruptAttemptsPerBlock:            getInt("blockvalidation_max_corrupt_attempts_per_block", 3, alternativeContext...),
			CorruptAttemptCooldown:                getDuration("blockvalidation_corrupt_attempt_cooldown", DefaultCorruptAttemptCooldown, alternativeContext...),
			CatchupIterationTimeout:               getInt("blockvalidation_catchup_iteration_timeout", 30, alternativeContext...),
			CatchupOperationTimeout:               getInt("blockvalidation_catchup_operation_timeout", 300, alternativeContext...),
			CatchupMaxAccumulatedHeaders:          getInt("blockvalidation_max_accumulated_headers", 100000, alternativeContext...),
			CatchupCheckpointHash:                 getString("blockvalidation_catchup_checkpoint_hash", "", alternativeContext...),
			CatchupCheckpointHeight:               getInt32("blockvalidation_catchup_checkpoint_height", 0, alternativeContext...),
			QuickValidateSkipUtxoLock:             getBool("blockvalidation_quick_validate_skip_utxo_lock", false, alternativeContext...),
			QuickValidateNetRange:                 getInt("blockvalidation_quick_validate_net_range", 65536, alternativeContext...),
			SkipUnspendableTxStorageDuringCatchup: getBool("blockvalidation_skipUnspendableTxStorageDuringCatchup", false, alternativeContext...),
			QuickValidateCreateConcurrency:        getInt("blockvalidation_quick_validate_create_concurrency", 0, alternativeContext...),
			QuickValidateBelowCheckpoint:          getBoolRenamed("blockvalidation_quick_validate_below_checkpoint", "blockvalidation_catchup_allow_quick_validation", true, alternativeContext...),
			OutpointOnlyBelowCheckpoint:           getBool("blockvalidation_outpoint_only_below_checkpoint", false, alternativeContext...),
			LegacyBelowCheckpointFailClosed:       getBool("blockvalidation_legacy_below_checkpoint_fail_closed", false, alternativeContext...),
			// Catchup circuit breaker configuration
			CircuitBreakerFailureThreshold: getInt("blockvalidation_circuit_breaker_failure_threshold", 5, alternativeContext...),
			CircuitBreakerSuccessThreshold: getInt("blockvalidation_circuit_breaker_success_threshold", 2, alternativeContext...),
			CircuitBreakerTimeoutSeconds:   getInt("blockvalidation_circuit_breaker_timeout_seconds", 30, alternativeContext...),
			// Block fetching configuration
			FetchLargeBatchSize:             getInt("blockvalidation_fetch_large_batch_size", 100, alternativeContext...),
			MaxIncomingBlockMessageBytes:    int64(getInt("blockvalidation_max_incoming_block_message_bytes", 128*1024*1024, alternativeContext...)),
			FetchNumWorkers:                 getInt("blockvalidation_fetch_num_workers", 16, alternativeContext...),
			FetchBufferSize:                 getInt("blockvalidation_fetch_buffer_size", 50, alternativeContext...),
			SubtreeFetchConcurrency:         getInt("blockvalidation_subtree_fetch_concurrency", 32, alternativeContext...),
			CatchupPrefetchBudgetBytes:      getInt64("blockvalidation_catchup_prefetch_budget_bytes", 256*1024*1024, alternativeContext...),
			SubtreeBatchSize:                getInt("blockvalidation_subtree_batch_size", 16, alternativeContext...),
			ExtendTransactionTimeout:        getDuration("blockvalidation_extend_transaction_timeout", 120*time.Second, alternativeContext...),
			GetBlockTransactionsConcurrency: getInt("blockvalidation_get_block_transactions_concurrency", 64, alternativeContext...),
			// Priority queue and fork processing settings
			NearForkThreshold: getInt("blockvalidation_near_fork_threshold", 0, alternativeContext...), // 0 means use default (coinbase maturity / 2)
			MaxParallelForks:  getInt("blockvalidation_max_parallel_forks", 4, alternativeContext...),
			MaxTrackedForks:   getInt("blockvalidation_max_tracked_forks", 1000, alternativeContext...),
			// Pipeline processing settings
			SubtreeBatchPrefetchDepth:    getInt("blockvalidation_subtree_batch_prefetch_depth", 2, alternativeContext...),
			SubtreeBatchWriteConcurrency: getInt("blockvalidation_subtree_batch_write_concurrency", 64, alternativeContext...),
			// Dynamic peer switching and parallel fetching
			CatchupMinThroughputKBps:          getInt("blockvalidation_catchup_min_throughput_kbps", 100, alternativeContext...),
			CatchupParallelFetchEnabled:       getBool("blockvalidation_catchup_parallel_fetch_enabled", true, alternativeContext...),
			CatchupParallelFetchWorkers:       getInt("blockvalidation_catchup_parallel_fetch_workers", 3, alternativeContext...),
			CatchupKeepBlockAssemblyMaxBlocks: getInt("blockvalidation_catchup_keep_block_assembly_max_blocks", 6, alternativeContext...),
		},
		Validator: ValidatorSettings{
			GRPCAddress:                          getString("validator_grpcAddress", "localhost:8081", alternativeContext...),
			GRPCListenAddress:                    getString("validator_grpcListenAddress", ":8081", alternativeContext...),
			SendBatchSize:                        getInt("validator_sendBatchSize", 100, alternativeContext...),
			SendBatchTimeout:                     getInt("validator_sendBatchTimeout", 2, alternativeContext...),
			SendBatchTickerIntervalMillis:        getInt("validator_sendBatchTickerIntervalMillis", 0, alternativeContext...),
			SendBatchWorkers:                     getInt("validator_sendBatchWorkers", 10, alternativeContext...),
			BlockValidationDelay:                 getInt("validator_blockvalidation_delay", 0, alternativeContext...),
			BlockValidationMaxRetries:            getInt("validator_blockvalidation_maxRetries", 5, alternativeContext...),
			BlockValidationRetrySleep:            getString("validator_blockvalidation_retrySleep", "2s", alternativeContext...),
			VerboseDebug:                         getBool("validator_verbose_debug", false, alternativeContext...),
			HTTPListenAddress:                    getString("validator_httpListenAddress", "", alternativeContext...),
			HTTPAddress:                          getURL("validator_httpAddress", "", alternativeContext...),
			HTTPRateLimit:                        getInt("validator_httpRateLimit", 1024, alternativeContext...),
			HTTPBodyLimit:                        getString("validator_httpBodyLimit", "100MB", alternativeContext...),
			KafkaMaxMessageBytes:                 getInt("validator_kafka_maxMessageBytes", 1024*1024, alternativeContext...), // Default 1MB
			ConsensusRerunSlots:                  getInt("validator_consensusRerunSlots", 1, alternativeContext...),
			UseLocalValidator:                    getBool("useLocalValidator", false, alternativeContext...),
			TxMetaKafkaBatchSize:                 getInt("validator_txmeta_kafka_batchSize", 1024, alternativeContext...),
			TxMetaKafkaBatchTimeoutMs:            getInt("validator_txmeta_kafka_batchTimeoutMs", 5, alternativeContext...),
			TxMetaKafkaBatchTickerIntervalMillis: getInt("validator_txmeta_kafka_batchTickerIntervalMillis", 0, alternativeContext...),
			TxLockedMaxRetries:                   getInt("validator_txlocked_maxRetries", 3, alternativeContext...),
			TxMetaWireFormat:                     getString("validator_txmeta_wireFormat", "v1", alternativeContext...),
			TxMetaNumPartitions:                  getInt("validator_txmeta_numPartitions", 32, alternativeContext...),
			BlockAssemblyShedRetryTimeout:        getDuration("validator_blockAssemblyShedRetryTimeout", 2*time.Second, alternativeContext...),
			ShedUnwindTimeout:                    getDuration("validator_shedUnwindTimeout", 2*time.Second, alternativeContext...),
			HandoffRoundTripSlack:                getDuration("validator_handoffRoundTripSlack", 500*time.Millisecond, alternativeContext...),
			TwoPhaseCommitTimeout:                getDuration("validator_twoPhaseCommitTimeout", 2*time.Second, alternativeContext...),
			KafkaBackpressure:                    loadValidatorKafkaBackpressureSettings(alternativeContext...),
		},
		Region: RegionSettings{
			Name: getString("regionName", "defaultRegionName", alternativeContext...),
		},
		Advertising: AdvertisingSettings{
			Interval: getString("advertisingInterval", "10s", alternativeContext...),
			URL:      getString("advertisingURL", "defaultAdvertisingURL", alternativeContext...),
		},
		UtxoStore: UtxoStoreSettings{
			UtxoStore:                               getURL("utxostore", "", alternativeContext...),
			BlockHeightRetention:                    getUint32("utxostore_blockHeightRetention", globalBlockHeightRetention, alternativeContext...),
			UnminedTxRetention:                      getUint32("utxostore_unminedTxRetention", globalBlockHeightRetention/2, alternativeContext...),
			ParentPreservationBlocks:                getUint32("utxostore_parentPreservationBlocks", blocksInADayOnAverage*10, alternativeContext...),
			BatchPreviousOutputsDecorateConcurrency: getInt("utxostore_batchPreviousOutputsDecorateConcurrency", 4, alternativeContext...),
			OutpointBatcherSize:                     getInt("utxostore_outpointBatcherSize", 100, alternativeContext...),
			OutpointBatcherDurationMillis:           getInt("utxostore_outpointBatcherDurationMillis", 10, alternativeContext...),
			SpendBatcherDurationMillis:              getInt("utxostore_spendBatcherDurationMillis", 100, alternativeContext...),
			SpendBatcherSize:                        getInt("utxostore_spendBatcherSize", 100, alternativeContext...),
			SpendBatcherConcurrency:                 getInt("utxostore_spendBatcherConcurrency", 32, alternativeContext...),
			SpendWaitTimeout:                        getDuration("utxostore_spendWaitTimeout", DefaultSpendWaitTimeout, alternativeContext...),
			SpendRollbackTimeout:                    getDuration("utxostore_spendRollbackTimeout", DefaultSpendRollbackTimeout, alternativeContext...),
			SpendCircuitBreakerFailureCount:         getInt("utxostore_spendCircuitBreakerFailureCount", 10, alternativeContext...),
			SpendCircuitBreakerCooldown:             getDuration("utxostore_spendCircuitBreakerCooldown", 30*time.Second, alternativeContext...),
			SpendCircuitBreakerHalfOpenMax:          getInt("utxostore_spendCircuitBreakerHalfOpenMax", 4, alternativeContext...),
			StoreBatcherDurationMillis:              getInt("utxostore_storeBatcherDurationMillis", 10, alternativeContext...),
			StoreBatcherSize:                        getInt("utxostore_storeBatcherSize", 100, alternativeContext...),
			UtxoBatchSize:                           getInt("utxostore_utxoBatchSize", 128, alternativeContext...),
			IncrementBatcherSize:                    getInt("utxostore_incrementBatcherSize", 256, alternativeContext...),
			IncrementBatcherDurationMillis:          getInt("utxostore_incrementBatcherDurationMillis", 10, alternativeContext...),
			SetDAHBatcherSize:                       getInt("utxostore_setDAHBatcherSize", 256, alternativeContext...),
			SetDAHBatcherDurationMillis:             getInt("utxostore_setDAHBatcherDurationMillis", 10, alternativeContext...),
			LockedBatcherSize:                       getInt("utxostore_lockedBatcherSize", 1024, alternativeContext...),
			LockedBatcherDurationMillis:             getInt("utxostore_lockedBatcherDurationMillis", 5, alternativeContext...),
			LongestChainBatcherSize:                 getInt("utxostore_longestChainBatcherSize", 1024, alternativeContext...),
			LongestChainBatcherDurationMillis:       getInt("utxostore_longestChainBatcherDurationMillis", 5, alternativeContext...),
			UseCreateFirstOrder:                     getBool("utxostore_useCreateFirstOrder", false, alternativeContext...),
			GetBatcherDrainMode:                     getBool("utxostore_getBatcherDrainMode", false, alternativeContext...),
			SpendBatcherDrainMode:                   getBool("utxostore_spendBatcherDrainMode", false, alternativeContext...),
			StoreBatcherDrainMode:                   getBool("utxostore_storeBatcherDrainMode", false, alternativeContext...),
			LockedBatcherDrainMode:                  getBool("utxostore_lockedBatcherDrainMode", false, alternativeContext...),
			OutpointBatcherDrainMode:                getBool("utxostore_outpointBatcherDrainMode", false, alternativeContext...),
			GetBatcherGreedyAccumulate:              getBool("utxostore_getBatcherGreedyAccumulate", false, alternativeContext...),
			SpendBatcherGreedyAccumulate:            getBool("utxostore_spendBatcherGreedyAccumulate", false, alternativeContext...),
			StoreBatcherGreedyAccumulate:            getBool("utxostore_storeBatcherGreedyAccumulate", false, alternativeContext...),
			LockedBatcherGreedyAccumulate:           getBool("utxostore_lockedBatcherGreedyAccumulate", false, alternativeContext...),
			NettedListWrite:                         getBool("utxostore_nettedListWrite", false, alternativeContext...),
			OutpointBatcherGreedyAccumulate:         getBool("utxostore_outpointBatcherGreedyAccumulate", false, alternativeContext...),
			GetBatcherSize:                          getInt("utxostore_getBatcherSize", 1, alternativeContext...),
			GetBatcherDurationMillis:                getInt("utxostore_getBatcherDurationMillis", 10, alternativeContext...),
			DBTimeout:                               getDuration("utxostore_dbTimeoutDuration", 5*time.Second, alternativeContext...),
			UseExternalTxCache:                      getBool("utxostore_useExternalTxCache", true, alternativeContext...),
			ExternalTxCacheMaxItems:                 getInt("utxostore_externalTxCacheMaxItems", 1024, alternativeContext...),
			ExternalOutputsCacheMaxBytes:            getInt64("utxostore_externalOutputsCacheMaxBytes", 256<<20, alternativeContext...),
			ExternalizeAllTransactions:              getBool("utxostore_externalizeAllTransactions", false, alternativeContext...),
			ExternalStoreConcurrency:                getInt("utxostore_externalStoreConcurrency", 16, alternativeContext...),
			PostgresPool:                            getPostgresPoolSettings("utxostore", alternativeContext...),
			VerboseDebug:                            getBool("utxostore_verbose_debug", false, alternativeContext...),
			MaxMinedRoutines:                        getInt("utxostore_maxMinedRoutines", 128, alternativeContext...),
			MaxMinedBatchSize:                       getInt("utxostore_maxMinedBatchSize", 1024, alternativeContext...),
			BlockHeightRetentionAdjustment:          getInt32("utxostore_blockHeightRetentionAdjustment", 0, alternativeContext...),
			BatchSQLOperations:                      getBool("utxostore_batch_sql_operations", true, alternativeContext...),
			DisableDAHCleaner:                       getBool("utxostore_disableDAHCleaner", false, alternativeContext...),
			SkipTxBodyBelowCheckpoint:               getBool("utxostore_skipTxBodyBelowCheckpoint", false, alternativeContext...),
			TrimExternalBelowCheckpoint:             getBool("utxostore_trimExternalBelowCheckpoint", false, alternativeContext...),
			NettedBelowWorkers:                      getInt("utxostore_nettedBelowWorkers", 16, alternativeContext...),
			RetainWindowsIndefinitely:               getBool("utxostore_retainWindowsIndefinitely", false, alternativeContext...),
			SpendJournalRetentionBlocks:             getUint32("utxostore_spendJournalRetentionBlocks", 0, alternativeContext...),
			AllowRetentionBelowReorgDepth:           getBool("utxostore_allowRetentionBelowReorgDepth", false, alternativeContext...),
			ReAssignedUtxoSpendableAfterBlocks:      getUint32("utxostore_reassignedUtxoSpendableAfterBlocks", 1000, alternativeContext...),
			BatcherMaxConcurrent:                    getInt("utxostore_batcherMaxConcurrent", 64, alternativeContext...),
			OutpointBatcherMaxConcurrent:            getInt("utxostore_outpointBatcherMaxConcurrent", 0, alternativeContext...),
			QueryIdleTimeoutSeconds:                 getInt("utxostore_queryIdleTimeoutSeconds", 60, alternativeContext...),
			ConflictingChildrenMaxNodes:             getInt("utxostore_conflictingChildrenMaxNodes", 100_000, alternativeContext...),
			StoreBatcherTickerIntervalMillis:        getInt("utxostore_storeBatcherTickerIntervalMillis", 0, alternativeContext...),
			GetBatcherTickerIntervalMillis:          getInt("utxostore_getBatcherTickerIntervalMillis", 0, alternativeContext...),
			SpendBatcherTickerIntervalMillis:        getInt("utxostore_spendBatcherTickerIntervalMillis", 0, alternativeContext...),
			OutpointBatcherTickerIntervalMillis:     getInt("utxostore_outpointBatcherTickerIntervalMillis", 0, alternativeContext...),
			IncrementBatcherTickerIntervalMillis:    getInt("utxostore_incrementBatcherTickerIntervalMillis", 0, alternativeContext...),
			SetDAHBatcherTickerIntervalMillis:       getInt("utxostore_setDAHBatcherTickerIntervalMillis", 0, alternativeContext...),
			LockedBatcherTickerIntervalMillis:       getInt("utxostore_lockedBatcherTickerIntervalMillis", 0, alternativeContext...),
			LaneMigration:                           LaneMigration(getString("utxostore_laneMigration", string(LaneMigrationOff), alternativeContext...)),
			LaneReaderHoleBudget:                    getUint64("utxostore_laneReaderHoleBudget", 256<<20, alternativeContext...),
		},
		P2P: P2PSettings{
			BlockTopic:          getString("p2p_block_topic", "", alternativeContext...),
			SubtreeTopic:        getString("p2p_subtree_topic", "", alternativeContext...),
			GRPCAddress:         getString("p2p_grpcAddress", "", alternativeContext...),
			GRPCListenAddress:   getString("p2p_grpcListenAddress", "localhost:9906", alternativeContext...),
			HTTPAddress:         getString("p2p_httpAddress", "localhost:9906", alternativeContext...),
			HTTPListenAddress:   getString("p2p_httpListenAddress", "", alternativeContext...),
			ListenAddresses:     getMultiString("p2p_listen_addresses", "|", []string{}, alternativeContext...),
			AdvertiseAddresses:  getMultiString("p2p_advertise_addresses", "|", []string{}, alternativeContext...), // This is used to announce the node to the network on a different address than the listen address
			Port:                getInt("p2p_port", 9905, alternativeContext...),                                   // This is the port that go-p2p-message-bus will listen on (0.0.0.0 and ::)
			ListenMode:          getString("listen_mode", ListenModeFull, alternativeContext...),
			PeerID:              getString("p2p_peer_id", "", alternativeContext...),
			PrivateKey:          getString("p2p_private_key", "", alternativeContext...),
			RejectedTxTopic:     getString("p2p_rejected_tx_topic", "", alternativeContext...),
			StaticPeers:         getMultiString("p2p_static_peers", "|", []string{}, alternativeContext...),
			BootstrapPeers:      getMultiString("p2p_bootstrap_peers", "|", []string{}, alternativeContext...),
			AllowedPublisherIDs: dropEmptyStrings(getMultiString("p2p_allowed_publisher_ids", "|", []string{}, alternativeContext...)),
			// Peer persistence
			PeerCacheDir: getString("p2p_peer_cache_dir", "", alternativeContext...), // Empty = binary directory
			BanThreshold: getInt("p2p_ban_threshold", 100, alternativeContext...),
			BanDuration:  getDuration("p2p_ban_duration", 24*time.Hour, alternativeContext...),
			// Peer map cleanup configuration. Defaults match the p2p service's
			// own fallback constants, so wiring these keys does not change
			// behaviour for a deployment that never set them.
			PeerMapMaxSize:         getInt("p2p_peer_map_max_size", 10000, alternativeContext...),
			PeerMapTTL:             getDuration("p2p_peer_map_ttl", 10*time.Minute, alternativeContext...),
			PeerMapCleanupInterval: getDuration("p2p_peer_map_cleanup_interval", time.Minute, alternativeContext...),
			SeenHashMaxSize:        getInt("p2p_seen_hash_max_size", 10000, alternativeContext...),
			SeenHashTTL:            getDuration("p2p_seen_hash_ttl", 2*time.Minute, alternativeContext...),
			SeenHashMaxPublishers:  getInt("p2p_seen_hash_max_publishers", 3, alternativeContext...),
			RejectedTxPublishRate:  getInt("p2p_rejected_tx_publish_rate", 10, alternativeContext...),
			RejectedTxPublishBurst: getInt("p2p_rejected_tx_publish_burst", 100, alternativeContext...),
			// Centralized peer registry (services/blockchain) TTL+LRU cleanup
			// configuration. Defaults match the struct tag defaults, so wiring
			// these keys does not change behaviour for a deployment that never
			// set them.
			PeerRegistryMaxSize:         getInt("p2p_peer_registry_max_size", 10000, alternativeContext...),
			PeerRegistryTTL:             getDuration("p2p_peer_registry_ttl", 24*time.Hour, alternativeContext...),
			PeerRegistryCleanupInterval: getDuration("p2p_peer_registry_cleanup_interval", time.Hour, alternativeContext...),
			// Sync manager configuration
			ForceSyncPeer:                         getString("p2p_force_sync_peer", "", alternativeContext...),
			NodeStatusTopic:                       getString("p2p_node_status_topic", "", alternativeContext...),
			SharePrivateAddresses:                 getBool("p2p_share_private_addresses", true, alternativeContext...),
			MaxUnvalidatedAdvertisedHeightLead:    getUint32("p2p_max_unvalidated_advertised_height_lead", 10000, alternativeContext...),
			MaxUnprovenSyncProbesPerBackoffWindow: getInt("p2p_max_unproven_sync_probes_per_backoff_window", 3, alternativeContext...),
			FullStoragePenaltyDuration:            getDuration("p2p_full_storage_penalty_duration", time.Hour, alternativeContext...),
			FullDeliveryFreshnessWindow:           getDuration("p2p_full_delivery_freshness_window", 24*time.Hour, alternativeContext...),
			SyncPeerNoProgressTimeout:             getDuration("p2p_sync_peer_no_progress_timeout", 5*time.Minute, alternativeContext...),
			// DHT configuration
			DHTMode:            getString("p2p_dht_mode", "server", alternativeContext...),
			DHTCleanupInterval: getDuration("p2p_dht_cleanup_interval", 24*time.Hour, alternativeContext...),
			// Network scanning prevention (important for shared hosting/cloud)
			// Safe defaults: NAT disabled, mDNS disabled, private IPs filtered, DHT discovery disabled
			EnableNAT:       getBool("p2p_enable_nat", false, alternativeContext...),        // Default false - UPnP scans gateway
			EnableMDNS:      getBool("p2p_enable_mdns", false, alternativeContext...),       // Default false to prevent LAN scanning
			AllowPrivateIPs: getBool("p2p_allow_private_ips", false, alternativeContext...), // Default false for production safety
			// GossipSub mesh protection: scoring on by default (Sybil defence), PX requires scoring
			EnablePeerScoring:              getBool("p2p_enable_peer_scoring", true, alternativeContext...),
			EnablePeerExchange:             getBool("p2p_enable_peer_exchange", true, alternativeContext...),
			PeerScoreIPColocationThreshold: getInt("p2p_peer_score_ip_colocation_threshold", 10, alternativeContext...),
			// Connection manager watermarks and libp2p resource manager overrides.
			// Every default is 0 / empty, which keeps the go-p2p-message-bus and
			// go-libp2p defaults, so a node that sets none of these builds the
			// same message bus config as before the keys existed.
			MaxConnections:          getInt("p2p_max_connections", 0, alternativeContext...),
			MinConnections:          getInt("p2p_min_connections", 0, alternativeContext...),
			ConnectionGracePeriod:   getDuration("p2p_connection_grace_period", 0, alternativeContext...),
			RcmgrConns:              getInt("p2p_rcmgr_conns", 0, alternativeContext...),
			RcmgrConnsInbound:       getInt("p2p_rcmgr_conns_inbound", 0, alternativeContext...),
			RcmgrConnsOutbound:      getInt("p2p_rcmgr_conns_outbound", 0, alternativeContext...),
			RcmgrStreams:            getInt("p2p_rcmgr_streams", 0, alternativeContext...),
			RcmgrStreamsInbound:     getInt("p2p_rcmgr_streams_inbound", 0, alternativeContext...),
			RcmgrStreamsOutbound:    getInt("p2p_rcmgr_streams_outbound", 0, alternativeContext...),
			RcmgrFD:                 getInt("p2p_rcmgr_fd", 0, alternativeContext...),
			RcmgrPeerConns:          getInt("p2p_rcmgr_peer_conns", 0, alternativeContext...),
			RcmgrPeerConnsInbound:   getInt("p2p_rcmgr_peer_conns_inbound", 0, alternativeContext...),
			RcmgrPeerStreamsInbound: getInt("p2p_rcmgr_peer_streams_inbound", 0, alternativeContext...),
			RcmgrIPv4SubnetLimits:   dropEmptyStrings(getMultiString("p2p_rcmgr_ipv4_subnet_limits", "|", []string{}, alternativeContext...)),
			RcmgrIPv6SubnetLimits:   dropEmptyStrings(getMultiString("p2p_rcmgr_ipv6_subnet_limits", "|", []string{}, alternativeContext...)),
			// Full/pruned node selection configuration
			AllowPrunedNodeFallback:                   getBool("p2p_allow_pruned_node_fallback", true, alternativeContext...),
			SyncCoordinatorPeriodicEvaluationInterval: getDuration("p2p_sync_coordinator_periodic_evaluation_interval", 30*time.Second, alternativeContext...),
			// On-demand peer health checking (uses built-in 2s timeout)
			HealthCheckEnabled: getBool("p2p_health_check_enabled", true, alternativeContext...),
			// Gossip handler load management
			PeerRegistryBatchInterval: getDuration("p2p_peer_registry_batch_interval", time.Second, alternativeContext...),
			GossipHandlerConcurrency:  getInt("p2p_gossip_handler_concurrency", 4, alternativeContext...),

			WebSocketMaxConnections:          getInt("p2p_websocket_max_connections", 1000, alternativeContext...),
			WebSocketMaxConnectionsPerSource: getInt("p2p_websocket_max_connections_per_source", 0, alternativeContext...),
			WebSocketAllowedOrigins:          getMultiString("p2p_websocket_allowed_origins", "|", []string{}, alternativeContext...),
			WebSocketTrustedSourceCIDRs:      getMultiString("p2p_websocket_trusted_source_cidrs", "|", []string{"127.0.0.1/32", "::1/128"}, alternativeContext...),
			HTTPRateLimit:                    getInt("p2p_httpRateLimit", 100, alternativeContext...),
		},
		Coinbase: CoinbaseSettings{
			DB:                          getString("coinbaseDB", "", alternativeContext...),
			UserPwd:                     getString("coinbaseDBUserPwd", "", alternativeContext...),
			ArbitraryText:               getString("coinbase_arbitrary_text", "", alternativeContext...),
			GRPCAddress:                 getString("coinbase_grpcAddress", "", alternativeContext...),
			GRPCListenAddress:           getString("coinbase_grpcListenAddress", "", alternativeContext...),
			NotificationThreshold:       getInt("coinbase_notification_threshold", 0, alternativeContext...),
			P2PPeerID:                   getString("coinbase_p2p_peer_id", "", alternativeContext...),
			P2PPrivateKey:               getString("coinbase_p2p_private_key", "", alternativeContext...),
			P2PStaticPeers:              getMultiString("coinbase_p2p_static_peers", "|", []string{}, alternativeContext...),
			ShouldWait:                  getBool("coinbase_should_wait", false, alternativeContext...),
			Store:                       getURL("coinbase_store", "", alternativeContext...),
			StoreDBTimeoutMillis:        getInt("coinbase_store_dbTimeoutMillis", 0, alternativeContext...),
			WaitForPeers:                getBool("coinbase_wait_for_peers", false, alternativeContext...),
			WalletPrivateKey:            getString("coinbase_wallet_private_key", "", alternativeContext...),
			PeerStatusTimeout:           getDuration("peerStatus_timeout", 30*time.Second, alternativeContext...),
			SlackChannel:                getString("slack_channel", "", alternativeContext...),
			SlackToken:                  getString("slack_token", "", alternativeContext...),
			TestMode:                    getBool("coinbase_test_mode", false, alternativeContext...),
			P2PPort:                     getInt("p2p_port_coinbase", 9906, alternativeContext...),
			DistributorFailureTolerance: getInt("distributor_failure_tolerance", 0, alternativeContext...),
			DistributorTimeout:          getDuration("distributor_timeout", 30*time.Second, alternativeContext...),
		},
		GCTuning: GCTuningSettings{
			Enabled:  getBool("gc_tuning_enabled", true, alternativeContext...),
			Ratio:    getFloat64("gc_tuning_ratio", 0.9, alternativeContext...),
			GCTarget: getInt("gc_tuning_gogc", 100, alternativeContext...),
		},
		Probe: ProbeSettings{
			HTTPListenAddress:      getString("probe_httpListenAddress", "localhost:8100", alternativeContext...),
			AuthToken:              strings.TrimSpace(getString("probe_authToken", "", alternativeContext...)),
			SampleInterval:         getDuration("probe_sampleInterval", 2*time.Second, alternativeContext...),
			SlowSampleInterval:     getDuration("probe_slowSampleInterval", 15*time.Second, alternativeContext...),
			BaselineWarmup:         getDuration("probe_baselineWarmup", 30*time.Minute, alternativeContext...),
			SnoozeDefault:          getDuration("probe_snoozeDefault", 15*time.Minute, alternativeContext...),
			AlarmLogRetention:      getDuration("probe_alarmLogRetention", 168*time.Hour, alternativeContext...),
			MetricsTargets:         getMultiString("probe_metricsTargets", "|", []string{}, alternativeContext...),
			StatePath:              getString("probe_statePath", "", alternativeContext...),
			AerospikeURL:           getURL("probe_aerospikeURL", "", alternativeContext...),
			PostgresURL:            getURL("probe_postgresURL", "", alternativeContext...),
			PostgresDiskCapacityGB: getFloat64("probe_postgresDiskCapacityGB", 0, alternativeContext...),
			Floors:                 getMultiString("probe_floors", "|", []string{}, alternativeContext...),
		},
		Pruner: PrunerSettings{
			GRPCAddress:                     getString("pruner_grpcAddress", "localhost:8096", alternativeContext...),
			GRPCListenAddress:               getString("pruner_grpcListenAddress", ":8096", alternativeContext...),
			BlockAssemblyWaitTimeout:        getDuration("pruner_blockAssemblyWaitTimeout", 10*time.Minute, alternativeContext...), // Wait up to 10 minutes for BA to be ready
			ConnectionPoolWarningThreshold:  getFloat64("pruner_connectionPoolWarningThreshold", 0.7, alternativeContext...),       // Warn/adjust when exceeding 70% of connection pool
			BlockTrigger:                    getString("pruner_block_trigger", PrunerBlockTriggerOnBlockPersisted, alternativeContext...),
			SkipDuringCatchup:               getBool("pruner_skipDuringCatchup", false, alternativeContext...),                    // Skip pruning during catchup off by default (see longdesc trade-off)
			UTXODefensiveEnabled:            getBool("pruner_utxoDefensiveEnabled", false, alternativeContext...),                 // Defensive mode off by default (production)
			UTXODefensiveBatchReadSize:      getInt("pruner_utxoDefensiveBatchReadSize", 10000, alternativeContext...),            // Batch size for child verification
			UTXOChunkSize:                   getInt("pruner_utxoChunkSize", 1000, alternativeContext...),                          // Chunk size for batch operations
			UTXOChunkGroupLimit:             getInt("pruner_utxoChunkGroupLimit", 10, alternativeContext...),                      // Process 10 chunks in parallel
			UTXOProgressLogInterval:         getDuration("pruner_utxoProgressLogInterval", 30*time.Second, alternativeContext...), // Progress every 30s
			UTXOPartitionQueries:            getInt("pruner_utxoPartitionQueries", 0, alternativeContext...),                      // 0 = auto-detect based on CPU cores
			UTXOSetTTL:                      getBool("pruner_utxoSetTTL", false, alternativeContext...),                           // Use TTL instead of delete (false = hard delete)
			RelaxRemovalCommitLevel:         getBool("pruner_relaxRemovalCommitLevel", true, alternativeContext...),               // Pruner removals ACK from the master only (idempotent, re-pruned next scan)
			SkipBlobDeletion:                getBool("pruner_skipBlobDeletion", false, alternativeContext...),                     // Skip blob deletion disabled by default (deletion enabled)
			BlobDeletionSafetyWindow:        getUint32("pruner_blobDeletionSafetyWindow", 10, alternativeContext...),              // Wait 10 blocks behind triggering height
			BlobDeletionBatchSize:           getInt("pruner_blobDeletionBatchSize", 1000, alternativeContext...),                  // Process 1000 deletions per batch
			BlobDeletionMaxRetries:          getInt("pruner_blobDeletionMaxRetries", 3, alternativeContext...),                    // Retry failed deletions up to 3 times
			SkipPreserveParents:             getBool("pruner_skipPreserveParents", false, alternativeContext...),                  // Skip Phase 1: preserve parents
			SkipProcessExpiredPreservations: getBool("pruner_skipProcessExpiredPreservations", false, alternativeContext...),      // Skip Phase 1b: expire old parent preservations
			SkipDeletions:                   getBool("pruner_skipDeletions", false, alternativeContext...),                        // Skip deletions for performance
			MinBlockHeight:                  getUint32("pruner_min_block_height", 0, alternativeContext...),                       // Do not prune blocks at or below this height
			CreatingTxSweepMinAgeBlocks:     getUint32("pruner_creatingTxSweepMinAgeBlocks", 2, alternativeContext...),            // Roll forward create-first creating txs older than this many blocks (0 disables)
			CreatingTxSweepBlockedAgeBlocks: getUint32("pruner_creatingTxSweepBlockedAgeBlocks", 0, alternativeContext...),        // Roll back creating txs once the sweep has watched a locked parent block them for this many blocks (0 turns it off)
			CreatingTxSweepMaxPerPass:       getUint32("pruner_creatingTxSweepMaxPerPass", 1000, alternativeContext...),           // Per-pass cap on creating txs rolled forward by the sweep (0 = 1000)
			CreatingTxSweepWindowMargin:     getUint32("pruner_creatingTxSweepWindowMargin", 3, alternativeContext...),            // At lanes: heights below the last window's top read again
			CreatingTxSweepStartLookBack:    getUint32("pruner_creatingTxSweepStartLookBack", 36, alternativeContext...),          // At lanes: heights the first window after a start reads; 0 = default
			CreatingTxSweepListLimit:        getUint32("pruner_creatingTxSweepListLimit", 200000, alternativeContext...),          // At lanes: records kept on the in-memory list (0 = 200000)
			CreatingTxSweepBandCycleBlocks:  getUint32("pruner_creatingTxSweepBandCycleBlocks", 144, alternativeContext...),       // At lanes: passes the band aims to take per cycle (0 = 144)
			CreatingTxSweepBandMaxHeights:   getUint32("pruner_creatingTxSweepBandMaxHeights", 18, alternativeContext...),         // At lanes: most heights the band reads a pass (0 = 18)
		},
		SubtreeValidation: SubtreeValidationSettings{
			QuorumAbsoluteTimeout:                     getDuration("subtree_quorum_absolute_timeout", 30*time.Second, alternativeContext...),
			QuorumPath:                                getString("subtree_quorum_path", "", alternativeContext...),
			SubtreeStore:                              getURL("subtreestore", "", alternativeContext...),
			GetMissingTransactions:                    getInt("subtreevalidation_getMissingTransactions", max(4, runtime.NumCPU()/2), alternativeContext...),
			GRPCAddress:                               getString("subtreevalidation_grpcAddress", "localhost:8089", alternativeContext...),
			GRPCListenAddress:                         getString("subtreevalidation_grpcListenAddress", ":8089", alternativeContext...),
			ProcessTxMetaUsingCacheConcurrency:        getInt("subtreevalidation_processTxMetaUsingCache_Concurrency", 32, alternativeContext...),
			PeerSubtreeConcurrency:                    getInt("subtreevalidation_peerSubtreeConcurrency", 32, alternativeContext...),
			SkippedSubtreeBackfillMax:                 getInt("subtreevalidation_skippedSubtreeBackfillMax", 4096, alternativeContext...),
			FailedSubtreeNegativeCacheTTL:             getDuration("subtreevalidation_failedSubtreeNegativeCacheTTL", 30*time.Second, alternativeContext...),
			ProcessTxMetaUsingCacheMissingTxThreshold: getInt("subtreevalidation_processTxMetaUsingCache_MissingTxThreshold", 1, alternativeContext...),
			SubtreeDAHConcurrency:                     getInt("subtreevalidation_subtreeDAHConcurrency", 8, alternativeContext...),
			TxMetaCacheEnabled:                        getBool("subtreevalidation_txMetaCacheEnabled", true, alternativeContext...),
			TxMetaCacheMaxMB:                          getInt("txMetaCacheMaxMB", 256, alternativeContext...),
			TxMetaCacheBucketType:                     getString("subtreevalidation_txMetaCacheBucketType", "unallocated", alternativeContext...),
			TxMetaCacheTrimRatio:                      getInt("subtreevalidation_txMetaCacheTrimRatio", 2, alternativeContext...),
			TxChanBufferSize:                          getInt("subtreevalidation_txChanBufferSize", 0, alternativeContext...),
			BatchMissingTransactions:                  getBool("subtreevalidation_batch_missing_transactions", true, alternativeContext...),
			SpendBatcherSize:                          getInt("subtreevalidation_spendBatcherSize", 1024, alternativeContext...),
			MissingTransactionsBatchSize:              getInt("subtreevalidation_missingTransactionsBatchSize", 16_384, alternativeContext...),
			MissingTransactionsFetchTimeout:           getDuration("subtreevalidation_missingTransactionsFetchTimeout", DefaultMissingTransactionsFetchTimeout, alternativeContext...),
			PercentageMissingGetFullData:              getFloat64("subtreevalidation_percentageMissingGetFullData", 20, alternativeContext...),
			BlacklistedBaseURLs:                       blacklistMap,
			BlockHeightRetentionAdjustment:            getInt32("subtreevalidation_blockHeightRetentionAdjustment", 0, alternativeContext...),
			CheckBlockSubtreesConcurrency:             getInt("subtreevalidation_check_block_subtrees_concurrency", 32, alternativeContext...),
			PauseTimeout:                              getDuration("subtreevalidation_pauseTimeout", 5*time.Minute, alternativeContext...),
			TxBatchSize:                               getInt("subtreevalidation_check_block_subtrees_tx_batch_size", 1048576, alternativeContext...),
			SpendAndCreateMultiMaxTxs:                 getInt("subtreevalidation_spendAndCreateMultiMaxTxs", 1048576, alternativeContext...),
			UseOrderedLevelAlgorithm:                  getBool("subtreevalidation_useOrderedLevelAlgorithm", true, alternativeContext...),
			BlocksOnly:                                getBool("subtreevalidation_blocks_only", false, alternativeContext...),
			TxPolicyRejectedCacheEnabled:              getBool("subtreevalidation_txPolicyRejectedCacheEnabled", true, alternativeContext...),
			TxPolicyRejectedCacheMaxMB:                getInt("subtreevalidation_txPolicyRejectedCacheMaxMB", 64, alternativeContext...),
			KeptAsideMaxBytesPerSubtree:               getInt("subtreevalidation_keptAsideMaxBytesPerSubtree", 16*1024*1024, alternativeContext...),
			CheckBlockSubtreesTimeout:                 getDuration("subtreevalidation_check_block_subtrees_timeout", 30*time.Minute, alternativeContext...),
			TxMetaTombstoneWindow:                     getDuration("subtreevalidation_txMetaTombstoneWindow", 30*time.Minute, alternativeContext...),
			MaxIncomingSubtreeBytes:                   int64(getInt("subtreevalidation_max_incoming_subtree_bytes", 128*1024*1024, alternativeContext...)),
		},
		// Adaptive subtreeData fetch gate. Defaults here mirror the struct
		// tags in settings/adaptivefetch_settings.go (the operator-facing
		// surface). Note these intentionally diverge from
		// adaptivefetch.DefaultConfig(): the settings layer defaults
		// BootstrapMode to "pessimistic" (safe by default), while
		// adaptivefetch.DefaultConfig() keeps ModeAuto for direct package
		// callers / tests. Defined once at the top level so ExportMetadata()
		// emits each adaptive_fetch_* key exactly once. Both blockvalidation
		// and subtreevalidation read from this single struct.
		AdaptiveFetch: AdaptiveFetchSettings{
			BootstrapMode:             getString("adaptive_fetch_bootstrap_mode", "pessimistic", alternativeContext...),
			WindowSize:                getInt("adaptive_fetch_window_size", 10, alternativeContext...),
			PessToOptHitRateThreshold: getFloat64("adaptive_fetch_pess_to_opt_hit_rate_threshold", 0.99, alternativeContext...),
			OptToPessMissThreshold:    getInt("adaptive_fetch_opt_to_pess_miss_threshold", 100, alternativeContext...),
			OptToPessAvgMissThreshold: getFloat64("adaptive_fetch_opt_to_pess_avg_miss_threshold", 10, alternativeContext...),
		},
		Legacy: LegacySettings{
			WorkingDir:                       getString("legacy_workingDir", "../../data", alternativeContext...),
			ListenAddresses:                  getMultiString("legacy_listen_addresses", "|", []string{}, alternativeContext...),
			ConnectPeers:                     getMultiString("legacy_connect_peers", "|", []string{}, alternativeContext...),
			OrphanEvictionDuration:           getDuration("legacy_orphanEvictionDuration", 10*time.Minute, alternativeContext...),
			MaxOrphanTxs:                     getInt("legacy_maxOrphanTxs", 100, alternativeContext...),
			StoreBatcherSize:                 getInt("legacy_storeBatcherSize", 1024, alternativeContext...),
			StoreBatcherConcurrency:          getInt("legacy_storeBatcherConcurrency", 32, alternativeContext...),
			SpendBatcherSize:                 getInt("legacy_spendBatcherSize", 1024, alternativeContext...),
			SpendBatcherConcurrency:          getInt("legacy_spendBatcherConcurrency", 4, alternativeContext...),
			OutpointBatcherSize:              getInt("legacy_outpointBatcherSize", 1024, alternativeContext...),
			OutpointBatcherConcurrency:       getInt("legacy_outpointBatcherConcurrency", 32, alternativeContext...),
			RelayTxBytesBudget:               getInt64("legacy_relayTxBytesBudget", 268435456, alternativeContext...),
			InvQueueMaxHashes:                getInt("legacy_invQueueMaxHashes", 400000, alternativeContext...),
			InvLookupWorkers:                 getInt("legacy_invLookupWorkers", 16, alternativeContext...),
			InvHandlerSlots:                  getInt("legacy_invHandlerSlots", 1024, alternativeContext...),
			PrintInvMessages:                 getBool("legacy_printInvMessages", false, alternativeContext...),
			GRPCAddress:                      getString("legacy_grpcAddress", "", alternativeContext...),
			AllowBlockPriority:               getBool("legacy_allowBlockPriority", true, alternativeContext...),
			GRPCListenAddress:                getString("legacy_grpcListenAddress", "", alternativeContext...),
			SavePeers:                        getBool("legacy_savePeers", false, alternativeContext...), // by default we do not save the peers
			AllowSyncCandidateFromLocalPeers: getBool("legacy_allowSyncCandidateFromLocalPeers", false, alternativeContext...),
			TempStore:                        getURL("temp_store", "file://./data/tempstore", alternativeContext...),
			PeerIdleTimeout:                  getDuration("legacy_peerIdleTimeout", 125*time.Second, alternativeContext...), // ping/pong interval is 2 mins, so we set this to 125s to be sure
			PeerSendTimeout:                  getDuration("legacy_peerSendTimeout", 20*time.Minute, alternativeContext...),  // SV Node -p2ptimeout default
			MaxPeers:                         getIntWithFallback("legacy_maxPeers", "legacy_config_MaxPeers", 125, alternativeContext...),
			MaxPeersPerIP:                    getIntWithFallback("legacy_maxPeersPerIP", "legacy_config_MaxPeersPerIP", 5, alternativeContext...),
			MaxAddnodePeers:                  getInt("legacy_maxAddnodePeers", 8, alternativeContext...),
			ReplenishInterval:                getDuration("legacy_replenishInterval", 2*time.Second, alternativeContext...),
			MaxFeelerPeers:                   getInt("legacy_maxFeelerPeers", 1, alternativeContext...),
			FeelerInterval:                   getDuration("legacy_feelerInterval", 120*time.Second, alternativeContext...),
			FeelerHandshakeTimeout:           getDuration("legacy_feelerHandshakeTimeout", 25*time.Second, alternativeContext...),
			PeerProcessingTimeout:            getDuration("legacy_peerProcessingTimeout", 3*time.Minute, alternativeContext...), // processing a block will be the largest message to process

			BlockDownloadTimeoutBasePercent:    getInt64("legacy_blockDownloadTimeoutBasePercent", 100, alternativeContext...),
			BlockDownloadTimeoutBaseIBDPercent: getInt64("legacy_blockDownloadTimeoutBaseIBDPercent", 600, alternativeContext...),
			BlockDownloadTimeoutPerPeerPercent: getInt64("legacy_blockDownloadTimeoutPerPeerPercent", 50, alternativeContext...),

			MultiPeerBlockDownload:    getBool("legacy_multiPeerBlockDownload", true, alternativeContext...),
			MaxBlocksInTransitPerPeer: getInt("legacy_maxBlocksInTransitPerPeer", 16, alternativeContext...),
			BlockDownloadWindow:       getInt("legacy_blockDownloadWindow", 1024, alternativeContext...),

			StreamDedupMaxInMemoryEntries: getInt("legacy_streamDedupMaxInMemoryEntries", 1<<20, alternativeContext...),
			ParkBackstopBytes:             getInt64("legacy_parkBackstopBytes", 100<<30, alternativeContext...),

			ParkStoreTimeout:         getDuration("legacy_parkStoreTimeout", 10*time.Second, alternativeContext...),
			PeerRegistryEnabled:      getBool("legacy_peerRegistryEnabled", true, alternativeContext...),
			PeerRegistrySyncInterval: getDuration("legacy_peerRegistrySyncInterval", 10*time.Second, alternativeContext...),
			Upnp:                     getBool("legacy_upnp", false, alternativeContext...),

			BlockFailureBackoffBase:        getDuration("legacy_blockFailureBackoffBase", 5*time.Second, alternativeContext...),
			BlockFailureBackoffMaxDuration: getDuration("legacy_blockFailureBackoffMaxDuration", 150*time.Second, alternativeContext...),
			BlockPrefetchBufferBytes:       getInt64("legacy_blockPrefetchBufferBytes", 256*1024*1024, alternativeContext...),
			// The parallel-fetch fuse and cap, defaults as SVNode's net.h:161
			// and net.h:163.
			BlockDownloadSlowFetchTimeout: getDuration("legacy_blockDownloadSlowFetchTimeout", 30*time.Second, alternativeContext...),
			BlockDownloadMaxParallelFetch: getInt("legacy_blockDownloadMaxParallelFetch", 3, alternativeContext...),
			// The outbound connection target, default as SVNode's net.h:96
			// DEFAULT_MAX_OUTBOUND_CONNECTIONS. Zero turns the svp2p
			// addrman-driven dialer off; legacy_connect_peers overrides it.
			TargetOutboundPeers: getInt("legacy_targetOutboundPeers", 8, alternativeContext...),
			// The sync-peer rotation rate floor, default as legacy's own
			// defaultMinSyncPeerNetworkSpeed (services/legacy/config.go:48).
			// 0 disables the floor, which is legacy's semantics and not this
			// port's invention: services/legacy/netsync/manager.go:266
			// compares the tick's byte delta against the floor with unsigned
			// operands, so nothing is ever below a floor of 0.
			//
			// OPERATOR TRAP: this key steers the svp2p bridge ONLY. The
			// legacy service reads the SAME rule from
			// `legacy_config_MinSyncPeerNetworkSpeed` through its reflective
			// loader (config.go:773 over config.go:154). Setting one does
			// nothing to the other, and cutover must reconcile the two.
			MinSyncPeerNetworkSpeed: getUint64WithFallback("legacy_minSyncPeerNetworkSpeed", "legacy_config_MinSyncPeerNetworkSpeed", 51200, alternativeContext...),
			// `legacy_disableBanning` is svp2p's own key for the bsvd --nobanning
			// switch. The legacy service reads `legacy_config_DisableBanning`
			// through its reflective loader (services/legacy/config.go
			// setConfigValuesFromSettings), a namespace deleted with that
			// service at cutover (spec §10 item 6). Until then an operator who set
			// only the old key keeps the behaviour, with a deprecation warning.
			DisableDNSSeed: getBoolWithFallback("legacy_disableDNSSeed", "legacy_config_DisableDNSSeed", false, alternativeContext...),
			DisableBanning: getBoolWithFallback("legacy_disableBanning", "legacy_config_DisableBanning", false, alternativeContext...),
			Whitelists:     getMultiStringWithFallback("legacy_whitelists", "legacy_config_Whitelists", "|", []string{}, alternativeContext...),
			CompactBlocks:  getBool("legacy_compactBlocks", false, alternativeContext...),
			CompactBlocksRecentTxs: func() int {
				n := getInt("legacy_compactBlocksRecentTxs", defaultCompactBlocksRecentTxs, alternativeContext...)
				if n <= 0 {
					return defaultCompactBlocksRecentTxs
				}

				return n
			}(),
		},
		Propagation: PropagationSettings{
			IPv6Addresses:         getString("ipv6_addresses", "", alternativeContext...),
			IPv6Interface:         getString("ipv6_interface", "", alternativeContext...),
			IPv6AllowedSources:    getMultiString("propagation_ipv6_allowed_sources", "|", []string{}, alternativeContext...),
			GRPCMaxConnectionAge:  getDuration("propagation_grpcMaxConnectionAge", 90*time.Second, alternativeContext...),
			HTTPListenAddress:     getString("propagation_httpListenAddress", "", alternativeContext...),
			HTTPAddresses:         getMultiString("propagation_httpAddresses", "|", []string{}, alternativeContext...),
			HTTPRateLimit:         getInt("propagation_httpRateLimit", 1024, alternativeContext...),
			AlwaysUseHTTP:         getBool("propagation_alwaysUseHTTP", false, alternativeContext...),
			SendBatchSize:         getInt("propagation_sendBatchSize", 100, alternativeContext...),
			SendBatchTimeout:      getInt("propagation_sendBatchTimeout", 5, alternativeContext...),
			GRPCAddresses:         getMultiString("propagation_grpcAddresses", "|", []string{}, alternativeContext...),
			GRPCListenAddress:     getString("propagation_grpcListenAddress", "", alternativeContext...),
			HTTPBodyLimit:         getString("propagation_httpBodyLimit", "100MB", alternativeContext...),
			BatchConcurrencyLimit: getInt("propagation_batchConcurrencyLimit", 0, alternativeContext...),
			BatchHandlerLimit:     getInt("propagation_batchHandlerLimit", 0, alternativeContext...),
		},
		RPC: RPCSettings{
			RPCUser:           getString("rpc_user", "", alternativeContext...),
			RPCPass:           getString("rpc_pass", "", alternativeContext...),
			RPCLimitUser:      getString("rpc_limit_user", "", alternativeContext...),
			RPCLimitPass:      getString("rpc_limit_pass", "", alternativeContext...),
			RPCMaxClients:     getInt("rpc_max_clients", 1, alternativeContext...),
			RPCQuirks:         getBool("rpc_quirks", true, alternativeContext...),
			RPCListenerURL:    getURL("rpc_listener_url", "", alternativeContext...),
			CacheEnabled:      getBool("rpc_cache_enabled", true, alternativeContext...),
			RPCTimeout:        getDuration("rpc_timeout", 30*time.Second, alternativeContext...),
			ClientCallTimeout: getDuration("rpc_client_call_timeout", 5*time.Second, alternativeContext...),
			RPCMaxRequestSize: getInt("rpc_maxRequestSize", 10*1024*1024, alternativeContext...), // 10MB
		},
		Faucet: FaucetSettings{
			HTTPListenAddress: getString("faucet_httpListenAddress", "", alternativeContext...),
		},
		Dashboard: DashboardSettings{
			Enabled:        getBool("dashboard_enabled", false, alternativeContext...),
			DevServerPorts: getIntSlice("dashboard_devServerPorts", []int{5173, 4173}, alternativeContext...),
			WebSocketPort:  getString("dashboard_websocketPort", "8090", alternativeContext...),
			WebSocketPath:  getString("dashboard_websocketPath", "/connection/websocket", alternativeContext...),
		},
		GRPC: GRPCSettings{
			HighThroughputMode:       getBool("grpc_high_throughput_mode", false, alternativeContext...),
			InitialWindowSize:        getInt32("grpc_initial_window_size", 0, alternativeContext...),
			InitialConnWindowSize:    getInt32("grpc_initial_conn_window_size", 0, alternativeContext...),
			MaxConcurrentStreams:     getUint32("grpc_max_concurrent_streams", 0, alternativeContext...),
			ReadBufferSize:           getInt("grpc_read_buffer_size", 0, alternativeContext...),
			WriteBufferSize:          getInt("grpc_write_buffer_size", 0, alternativeContext...),
			KeepaliveTime:            getInt("grpc_keepalive_time_seconds", 30, alternativeContext...),
			KeepaliveTimeout:         getInt("grpc_keepalive_timeout_seconds", 20, alternativeContext...),
			ServerMinPingTime:        getInt("grpc_server_min_ping_time_seconds", 20, alternativeContext...), // strictly below grpc_keepalive_time_seconds: equal values race at the boundary and the server answers GOAWAY too_many_pings
			PermitWithoutStream:      getBool("grpc_permit_without_stream", true, alternativeContext...),
			MaxConnectionIdleSeconds: getInt("grpc_max_connection_idle_seconds", 300, alternativeContext...),
		},
	}
}

// GetBlobStoreURL returns the blob store URL for the given store type enum value.
// This allows the pruner to look up blob stores dynamically by their type,
// enabling distributed deployments where each server may have different local paths
// to the same shared storage (e.g., different NFS mount points, different S3 endpoints).
//
// BlobStoreType enum values (defined in services/pruner/pruner_api/pruner_api.proto):
//
//	0 = TXSTORE
//	1 = SUBTREESTORE
//	2 = BLOCKSTORE
//	3 = TEMPSTORE
//	4 = BLOCKPERSISTERSTORE
func (s *Settings) GetBlobStoreURL(storeType int32) (*url.URL, error) {
	switch storeType {
	case 0: // TXSTORE
		return s.Block.TxStore, nil
	case 1: // SUBTREESTORE
		return s.SubtreeValidation.SubtreeStore, nil
	case 2: // BLOCKSTORE
		return s.Block.BlockStore, nil
	case 3: // TEMPSTORE
		return s.Legacy.TempStore, nil
	case 4: // BLOCKPERSISTERSTORE
		return s.BlockPersister.Store, nil
	default:
		return nil, errors.New("unknown blob store type: " + fmt.Sprintf("%d", storeType))
	}
}

// dropEmptyStrings removes empty entries from a pipe-separated multi-value
// setting. gocore's GetMulti trims whitespace but keeps empty items, so a
// trailing or doubled separator (e.g. "12D3KooWA|") otherwise reaches the
// consumer as a genuinely empty entry - not to be confused with a malformed
// one, which must still reach the consumer and fail there. Used for
// p2p_allowed_publisher_ids, where an empty entry fails peer-ID decoding and
// stops the node from starting over what is usually a typo, not a genuinely
// malformed entry.
func dropEmptyStrings(values []string) []string {
	out := values[:0:0]

	for _, v := range values {
		if v != "" {
			out = append(out, v)
		}
	}

	return out
}

func max(a, b int) int {
	if a > b {
		return a
	}

	return b
}
