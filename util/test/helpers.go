package test

import (
	"context"
	"net/url"
	"os"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/testcontainers/testcontainers-go"
)

// AerospikeImage is the Aerospike server image that tests run against unless they choose
// another. Teranode needs Aerospike 8.1 or later, so no test runs on an older server.
const AerospikeImage = "aerospike/aerospike-server:8.1"

type TestingT interface {
	Errorf(format string, args ...interface{})
	Logf(format string, args ...interface{})
	TempDir() string
}

func CreateBaseTestSettings(t TestingT) *settings.Settings {
	tSettings := settings.NewSettings()
	tSettings.DataFolder = t.TempDir()
	// Shared only by test servers and their clients; production has no default key.
	tSettings.GRPCAdminAPIKey = "teranode-unit-test-service-key"
	t.Logf("using temp data folder: %s", tSettings.DataFolder)

	// Create a copy of RegressionNetParams to avoid race conditions
	chainParams := chaincfg.RegressionNetParams
	chainParams.CoinbaseMaturity = 1
	tSettings.ChainCfgParams = &chainParams
	tSettings.GlobalBlockHeightRetention = 10
	// A test chain never forks deeper than a few blocks, so a utxoset store may run its journal
	// and stamp depth at this retention, below the reorg depth a real network needs.
	tSettings.UtxoStore.AllowRetentionBelowReorgDepth = true
	tSettings.BlockValidation.OptimisticMining = false
	tSettings.BlockAssembly.StoreTxInpointsForSubtreeMeta = true
	// Shrink the in-memory currentTxMap shard count for tests. The production default
	// (16384 buckets) pre-allocates ~107MB of empty swiss-map shards per SubtreeProcessor;
	// across the ~100 SubtreeProcessors a single package's tests construct sequentially,
	// that dominated blockassembly.test / subtreeprocessor.test peak RSS under -race
	// (#1051). Bucket count only affects sharding/lock-contention, not results, so test
	// outcomes are unchanged; 16 is the value the subtreeprocessor unit tests already use.
	tSettings.BlockAssembly.SplitMapBuckets = 16
	// Shrink the UTXO store get batch for tests. A batcher's input channel holds 64
	// batches, so the production 4096 gives every SQL UTXO store a ~21 MB queue, and a
	// test binary builds hundreds of stores. 256 still batches (sql.New only builds the
	// get batcher above 1) at ~1.3 MB per store.
	tSettings.UtxoStore.GetBatcherSize = 256
	// Give every UTXO store batcher a 1 ms window. Tests mostly call a store one request at
	// a time, so each request waited out the production window (5 to 10 ms in settings.conf)
	// before its batch ran: in stores/utxo/utxoset a chain of 600 SpendAndCreate calls took
	// 18 s with 10 ms windows and 5 s with 1 ms ones. A test that measures batching sets its
	// own.
	tSettings.UtxoStore.StoreBatcherDurationMillis = 1
	tSettings.UtxoStore.GetBatcherDurationMillis = 1
	tSettings.UtxoStore.SpendBatcherDurationMillis = 1
	tSettings.UtxoStore.OutpointBatcherDurationMillis = 1
	tSettings.UtxoStore.IncrementBatcherDurationMillis = 1
	tSettings.UtxoStore.SetDAHBatcherDurationMillis = 1
	tSettings.UtxoStore.LockedBatcherDurationMillis = 1
	tSettings.UtxoStore.LongestChainBatcherDurationMillis = 1

	// We sometimes get 'hot key' errors while running the test
	// To mitigate this, we use more aggressive retry settings with exponential backoff
	tSettings.Aerospike.WritePolicyURL = &url.URL{
		Scheme:   "aerospike",
		RawQuery: "MaxRetries=30&SleepBetweenRetries=50ms&SleepMultiplier=2&TotalTimeout=30s&SocketTimeout=10s",
	}

	// AEROSPIKE_EXPECT_NATIVE_OPS drives the fork-image CI job: it points
	// AEROSPIKE_CONTAINER_IMAGE at the BSV fork of aerospike-server and runs
	// the full suite with the native operate-path enabled, asserting in the
	// store tests that the capability probe actually engaged it. Enabling the
	// setting here (rather than per test) routes every store the suite builds
	// through the same probe production uses; without the env var nothing
	// changes and the default UDF path is tested.
	if os.Getenv("AEROSPIKE_EXPECT_NATIVE_OPS") == "true" {
		tSettings.Aerospike.UseNativeTeranodeOps = true
	}

	return tSettings
}

// containerRuntimeHealthProbe reports whether the TestContainers-backed
// container runtime (Docker/OrbStack) is reachable and healthy. It is a
// package variable so tests can substitute a fake probe; production code
// always uses dockerRuntimeHealth.
var containerRuntimeHealthProbe = dockerRuntimeHealth

// dockerRuntimeHealth asks testcontainers-go itself whether the configured
// Docker provider is reachable, the same check testcontainers-go's own
// SkipIfProviderIsNotHealthy performs. Reusing it avoids re-implementing
// fragile matching against Docker's connection-error strings.
func dockerRuntimeHealth(ctx context.Context) error {
	provider, err := testcontainers.ProviderDocker.GetProvider()
	if err != nil {
		return err
	}

	return provider.Health(ctx)
}

// skipT is the subset of *testing.T (and testing.TB) SkipIfContainerUnavailable
// needs. Declared as an interface, rather than requiring *testing.T directly,
// so tests can substitute a fake and assert the skip-vs-fail decision without
// the assertion itself skipping or failing the real test.
type skipT interface {
	Helper()
	Skipf(format string, args ...interface{})
	Fatalf(format string, args ...interface{})
}

// SkipIfContainerUnavailable skips the current test only when the container
// runtime backing TestContainers (Docker/OrbStack) is genuinely unreachable.
// Pass the error returned directly from the container-start call: if it is
// nil, this is a no-op. If it is non-nil, the runtime is probed independently
// of the error's content - a failure unrelated to runtime availability (a
// missing fixture, an image-pull failure, a readiness-check timeout, etc.)
// fails the test instead of being silently reported as skipped.
func SkipIfContainerUnavailable(t skipT, err error) {
	t.Helper()

	if err == nil {
		return
	}

	if probeErr := containerRuntimeHealthProbe(context.Background()); probeErr != nil {
		t.Skipf("skipping: container runtime unavailable: %v", probeErr)
		return
	}

	t.Fatalf("container setup failed for a reason other than runtime unavailability: %v", err)
}

// MainNetParamsForSyntheticPoW returns a COPY of the mainnet parameters whose
// proof-of-work limit is relaxed to admit the trivially-easy nBits (0x207fffff)
// that tests grind to produce a block header quickly.
//
// Two reasons this exists rather than tests using &chaincfg.MainNetParams:
//
//  1. Mainnet's PowLimit and PowLimitBits both encode a target of about 2^224, so
//     model.BlockHeader.HasMetPowLimit correctly rejects a 0x207fffff header
//     (target about 2^255) against them. Tests that mine synthetic PoW are not
//     asserting anything about the difficulty schedule, so they need params whose
//     limit admits their shortcut; a test that IS about the limit should use the
//     real mainnet params.
//  2. Taking the address of the chaincfg.MainNetParams package global and then
//     mutating a field through it (CoinbaseMaturity, and so on) leaks that
//     mutation into every other test in the binary. Returning a copy removes that
//     latent cross-test coupling.
func MainNetParamsForSyntheticPoW() *chaincfg.Params {
	params := chaincfg.MainNetParams

	// Widen both declarations of the limit consistently, so the looser-of-the-two
	// rule in HasMetPowLimit lands on the same relaxed ceiling either way.
	params.PowLimit = chaincfg.RegressionNetParams.PowLimit
	params.PowLimitBits = 0x207fffff

	return &params
}
