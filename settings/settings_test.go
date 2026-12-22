package settings

import (
	"math"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/stretchr/testify/require"
)

// check settings object is initialised
func TestInitialiseSettings(t *testing.T) {
	tSettings := NewSettings()

	if tSettings.ChainCfgParams == nil {
		t.Errorf("ChainCfgParams is nil")
	}

	require.NotNil(t, tSettings.Policy)
	require.NotNil(t, tSettings.BlockAssembly)
	require.NotNil(t, tSettings.SubtreeValidation)
	require.NotNil(t, tSettings.BlockChain)
	require.NotNil(t, tSettings.BlockValidation)

	require.NotNil(t, tSettings.BlockChain)
	require.NotNil(t, tSettings.BlockChain.StoreURL)

	require.NotNil(t, tSettings.UtxoStore)

	require.NotNil(t, tSettings.Block)
}

func TestGenesisActivationHeight(t *testing.T) {
	tests := []struct {
		name   string
		params *chaincfg.Params
		expect uint32
	}{
		{"RegressionNet", &chaincfg.RegressionNetParams, 100},
		{"TestNet", &chaincfg.TestNetParams, 1344302},
		{"MainNet", &chaincfg.MainNetParams, 620538},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tSettings := NewSettings()
			tSettings.ChainCfgParams = tt.params
			require.Equal(t, tt.expect, tSettings.ChainCfgParams.GenesisActivationHeight)
		})
	}
}

func TestBlockHeightRetentionAdjustments(t *testing.T) {
	t.Run("DefaultAdjustmentValues", func(t *testing.T) {
		tSettings := NewSettings()
		tSettings.GlobalBlockHeightRetention = 100

		// Test that default adjustment values are 0
		require.Equal(t, int32(0), tSettings.UtxoStore.BlockHeightRetentionAdjustment)
		require.Equal(t, int32(0), tSettings.SubtreeValidation.BlockHeightRetentionAdjustment)

		// Test that calculated values equal global value when adjustments are 0
		require.Equal(t, uint32(100), tSettings.GetUtxoStoreBlockHeightRetention())
		require.Equal(t, uint32(100), tSettings.GetSubtreeValidationBlockHeightRetention())
	})

	t.Run("PositiveAdjustments", func(t *testing.T) {
		tSettings := NewSettings()
		tSettings.GlobalBlockHeightRetention = 100
		tSettings.UtxoStore.BlockHeightRetentionAdjustment = 50
		tSettings.SubtreeValidation.BlockHeightRetentionAdjustment = 25

		// Test positive adjustments increase the effective values
		require.Equal(t, uint32(150), tSettings.GetUtxoStoreBlockHeightRetention())
		require.Equal(t, uint32(125), tSettings.GetSubtreeValidationBlockHeightRetention())
	})

	t.Run("NegativeAdjustments", func(t *testing.T) {
		tSettings := NewSettings()
		tSettings.GlobalBlockHeightRetention = 100
		tSettings.UtxoStore.BlockHeightRetentionAdjustment = -30
		tSettings.SubtreeValidation.BlockHeightRetentionAdjustment = -20

		// Test negative adjustments decrease the effective values
		require.Equal(t, uint32(70), tSettings.GetUtxoStoreBlockHeightRetention())
		require.Equal(t, uint32(80), tSettings.GetSubtreeValidationBlockHeightRetention())
	})

	t.Run("BoundsChecking", func(t *testing.T) {
		tSettings := NewSettings()
		tSettings.GlobalBlockHeightRetention = 50
		tSettings.UtxoStore.BlockHeightRetentionAdjustment = -100
		tSettings.SubtreeValidation.BlockHeightRetentionAdjustment = -75

		// Test that negative results are clamped to 0
		require.Equal(t, uint32(0), tSettings.GetUtxoStoreBlockHeightRetention())
		require.Equal(t, uint32(0), tSettings.GetSubtreeValidationBlockHeightRetention())
	})

	t.Run("LargeValues", func(t *testing.T) {
		tSettings := NewSettings()
		tSettings.GlobalBlockHeightRetention = 1000000
		tSettings.UtxoStore.BlockHeightRetentionAdjustment = 500000
		tSettings.SubtreeValidation.BlockHeightRetentionAdjustment = -250000

		// Test with large values to ensure no overflow issues
		require.Equal(t, uint32(1500000), tSettings.GetUtxoStoreBlockHeightRetention())
		require.Equal(t, uint32(750000), tSettings.GetSubtreeValidationBlockHeightRetention())
	})

	t.Run("ZeroGlobalValue", func(t *testing.T) {
		tSettings := NewSettings()
		tSettings.GlobalBlockHeightRetention = 0
		tSettings.UtxoStore.BlockHeightRetentionAdjustment = 100
		tSettings.SubtreeValidation.BlockHeightRetentionAdjustment = -50

		// Test behavior with zero global value
		require.Equal(t, uint32(100), tSettings.GetUtxoStoreBlockHeightRetention())
		require.Equal(t, uint32(0), tSettings.GetSubtreeValidationBlockHeightRetention())
	})

	// A fully spent record is kept for the UTXO retention plus the unmined retention; no
	// retention means pruning is off, and the unmined retention must not turn stamping on.
	t.Run("SpentDeleteRetention", func(t *testing.T) {
		tSettings := NewSettings()
		tSettings.GlobalBlockHeightRetention = 144
		tSettings.UtxoStore.BlockHeightRetentionAdjustment = 0
		tSettings.UtxoStore.UnminedTxRetention = 72
		require.Equal(t, uint32(216), tSettings.GetUtxoStoreSpentDeleteRetention())

		// The base is the UTXO store's adjusted retention, not the global one.
		tSettings.UtxoStore.BlockHeightRetentionAdjustment = -44
		require.Equal(t, uint32(172), tSettings.GetUtxoStoreSpentDeleteRetention())
		tSettings.UtxoStore.BlockHeightRetentionAdjustment = 0

		// The smallest retention still pads, and the getter changes no setting.
		tSettings.GlobalBlockHeightRetention = 1
		require.Equal(t, uint32(73), tSettings.GetUtxoStoreSpentDeleteRetention())
		require.Equal(t, uint32(1), tSettings.GlobalBlockHeightRetention)
		require.Equal(t, uint32(72), tSettings.UtxoStore.UnminedTxRetention)

		tSettings.GlobalBlockHeightRetention = 0
		require.Equal(t, uint32(0), tSettings.GetUtxoStoreSpentDeleteRetention())

		// A huge unmined retention is capped so a height plus the result cannot wrap; a
		// retention already past the cap is kept.
		tSettings.GlobalBlockHeightRetention = 288
		tSettings.UtxoStore.UnminedTxRetention = math.MaxUint32
		require.Equal(t, uint32(math.MaxUint32/2), tSettings.GetUtxoStoreSpentDeleteRetention())

		tSettings.GlobalBlockHeightRetention = math.MaxUint32/2 + 10
		require.Equal(t, uint32(math.MaxUint32/2+10), tSettings.GetUtxoStoreSpentDeleteRetention())

		tSettings.GlobalBlockHeightRetention = math.MaxUint32
		require.Equal(t, uint32(math.MaxUint32), tSettings.GetUtxoStoreSpentDeleteRetention())
	})
}

// Pin the runtime default for the absurd-fee user-protection ceiling
// (sendrawtransaction). Without this NewSettings wiring the field would
// stay at zero, silently disabling the check in production. Default
// matches bitcoin-sv's DEFAULT_TRANSACTION_MAXFEE = COIN/10 = 10_000_000
// satoshis (0.1 BSV).
func TestMaxRawTxFee_DefaultIsNonZero(t *testing.T) {
	tSettings := NewSettings()
	require.NotNil(t, tSettings.Policy)
	require.Equal(t, uint64(10_000_000), tSettings.Policy.MaxRawTxFee,
		"runtime default must be 10M sats so the RPC absurd-fee guard fires by default")
}

// Pin that operators can override the ceiling via the maxrawtxfee env key,
// and that the override path produces the literal value (not a clamped one).
func TestMaxRawTxFee_EnvOverride(t *testing.T) {
	t.Setenv("maxrawtxfee", "25000000")
	tSettings := NewSettings()
	require.Equal(t, uint64(25_000_000), tSettings.Policy.MaxRawTxFee)
}

// Operator opt-out: maxrawtxfee=0 disables the RPC check entirely. The
// handler shortcuts when MaxRawTxFee == 0, so this also pins that path.
func TestMaxRawTxFee_EnvZeroDisables(t *testing.T) {
	t.Setenv("maxrawtxfee", "0")
	tSettings := NewSettings()
	require.Equal(t, uint64(0), tSettings.Policy.MaxRawTxFee)
}

// Pin the script-size policy default. This is the ceiling on an individual
// locking or unlocking script and is pushed into the BDK script engine at
// validator startup; it matches maxtxsizepolicy (100MB) so the script limit is
// not the binding constraint on an otherwise-acceptable transaction.
func TestMaxScriptSizePolicy_Default(t *testing.T) {
	tSettings := NewSettings()
	require.NotNil(t, tSettings.Policy)
	require.Equal(t, 100_000_000, tSettings.Policy.MaxScriptSizePolicy)
}

// Operators can still tighten (or loosen) the ceiling via the
// maxscriptsizepolicy key.
func TestMaxScriptSizePolicy_EnvOverride(t *testing.T) {
	t.Setenv("maxscriptsizepolicy", "500000")
	tSettings := NewSettings()
	require.Equal(t, 500_000, tSettings.Policy.MaxScriptSizePolicy)
}

func TestP2PSyncHardeningDefaultsAreLoaded(t *testing.T) {
	tSettings := NewSettings()
	require.NotNil(t, tSettings)

	require.Equal(t, uint32(10_000), tSettings.P2P.MaxUnvalidatedAdvertisedHeightLead)
	require.Equal(t, 3, tSettings.P2P.MaxUnprovenSyncProbesPerBackoffWindow)
	require.Equal(t, time.Hour, tSettings.P2P.FullStoragePenaltyDuration)
	require.Equal(t, 24*time.Hour, tSettings.P2P.FullDeliveryFreshnessWindow)
	require.Equal(t, 5*time.Minute, tSettings.P2P.SyncPeerNoProgressTimeout)
}

func TestP2PFullStoragePenaltyDuration_EnvOverride(t *testing.T) {
	t.Setenv("p2p_full_storage_penalty_duration", "2h")
	tSettings := NewSettings()
	require.NotNil(t, tSettings)
	require.Equal(t, 2*time.Hour, tSettings.P2P.FullStoragePenaltyDuration)
}

func TestP2PSyncPeerNoProgressTimeout_EnvOverride(t *testing.T) {
	t.Setenv("p2p_sync_peer_no_progress_timeout", "12m")
	tSettings := NewSettings()
	require.NotNil(t, tSettings)
	require.Equal(t, 12*time.Minute, tSettings.P2P.SyncPeerNoProgressTimeout)
}

// Pin the Postgres circuit breaker defaults. CircuitBreakerEnabled must stay
// false so the breaker remains an opt-in feature - a default-only assertion
// can't tell "wired to false" from "never read", so the accompanying env
// override tests below are what actually prove the five keys reach
// NewSettings().
func TestPostgresCircuitBreakerDefaults(t *testing.T) {
	tSettings := NewSettings()
	require.NotNil(t, tSettings.Postgres.CircuitBreakerEnabled, "global setting must always be a concrete value, never nil")
	require.False(t, *tSettings.Postgres.CircuitBreakerEnabled)
	require.Equal(t, 5, tSettings.Postgres.CircuitBreakerFailureThreshold)
	require.Equal(t, 3, tSettings.Postgres.CircuitBreakerHalfOpenMax)
	require.Equal(t, 30*time.Second, tSettings.Postgres.CircuitBreakerCooldown)
	require.Equal(t, 10*time.Second, tSettings.Postgres.CircuitBreakerFailureWindow)
}

// Each of the five keys must independently reach its NewSettings() field.
func TestPostgresCircuitBreaker_EnvOverride(t *testing.T) {
	t.Setenv("postgres_circuitBreakerEnabled", "true")
	t.Setenv("postgres_circuitBreakerFailureThreshold", "7")
	t.Setenv("postgres_circuitBreakerHalfOpenMax", "4")
	t.Setenv("postgres_circuitBreakerCooldown", "45s")
	t.Setenv("postgres_circuitBreakerFailureWindow", "20s")

	tSettings := NewSettings()

	require.NotNil(t, tSettings.Postgres.CircuitBreakerEnabled)
	require.True(t, *tSettings.Postgres.CircuitBreakerEnabled)
	require.Equal(t, 7, tSettings.Postgres.CircuitBreakerFailureThreshold)
	require.Equal(t, 4, tSettings.Postgres.CircuitBreakerHalfOpenMax)
	require.Equal(t, 45*time.Second, tSettings.Postgres.CircuitBreakerCooldown)
	require.Equal(t, 20*time.Second, tSettings.Postgres.CircuitBreakerFailureWindow)
}

// TestCreateFirstSettingsWired guards against the struct-tag-default trap: fields must be
// populated via get* in NewSettings, not merely carry a `default` tag (docs-only).
func TestCreateFirstSettingsWired(t *testing.T) {
	tSettings := NewSettings()

	require.Equal(t, uint32(2), tSettings.Pruner.CreatingTxSweepMinAgeBlocks,
		"pruner_creatingTxSweepMinAgeBlocks must be wired in NewSettings (default 2), else the sweep is dead code")
	require.Equal(t, uint32(1000), tSettings.Pruner.CreatingTxSweepMaxPerPass,
		"pruner_creatingTxSweepMaxPerPass must be wired in NewSettings (default 1000), else the cap is zero")
	require.False(t, tSettings.UtxoStore.UseCreateFirstOrder,
		"utxostore_useCreateFirstOrder must be wired in NewSettings (default false)")
	require.Equal(t, uint32(0), tSettings.Pruner.CreatingTxSweepBlockedAgeBlocks,
		"pruner_creatingTxSweepBlockedAgeBlocks must default to 0, which turns the rollback of a transaction blocked by a parent off")
}

// A default of 0 cannot show that a setting is read, so this sets the key and expects the value.
func TestCreatingTxSweepBlockedAgeBlocksIsRead(t *testing.T) {
	t.Setenv("pruner_creatingTxSweepBlockedAgeBlocks", "37")

	require.Equal(t, uint32(37), NewSettings().Pruner.CreatingTxSweepBlockedAgeBlocks,
		"pruner_creatingTxSweepBlockedAgeBlocks must be wired in NewSettings, else the operator has no lever")
}

// LaneDepth is the larger of the UTXO store retention and the coinbase maturity, or the retention
// alone with utxostore_allowRetentionBelowReorgDepth, and LaneDepthLowered names the lowering.
func TestLaneDepth(t *testing.T) {
	mainnet := chaincfg.MainNetParams
	regtestMaturity1 := chaincfg.RegressionNetParams
	regtestMaturity1.CoinbaseMaturity = 1

	for _, tc := range []struct {
		name       string
		params     *chaincfg.Params
		retention  uint32
		adjustment int32
		lowered    bool
		want       uint32
		wantLate   uint32 // LaneLateRowDepth
		warning    string
	}{
		{name: "retention below maturity", params: &mainnet, retention: 8, want: 100, wantLate: 8},
		{name: "retention above maturity", params: &mainnet, retention: 288, want: 288, wantLate: 100},
		{name: "the adjustment counts", params: &mainnet, retention: 288, adjustment: -200, want: 100, wantLate: 88},
		{name: "lowered", params: &mainnet, retention: 8, lowered: true, want: 8, wantLate: 8,
			warning: "utxostore_allowRetentionBelowReorgDepth lowers the lane index depth to the UTXO store retention 8, below the coinbase maturity 100: the index folds, the floors anchor and the pruner's lane rule settles at 8 blocks, so a reorg deeper than 8 blocks fails"},
		{name: "retention 0 is never lowered to", params: &mainnet, lowered: true, want: 100, wantLate: 100},
		{name: "no chain parameters and no retention", want: 1, wantLate: 1},
		{name: "no chain parameters", retention: 288, want: 288, wantLate: 100},
		{name: "a test chain's maturity of 1", params: &regtestMaturity1, retention: 10, want: 10, wantLate: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Settings{ChainCfgParams: tc.params, GlobalBlockHeightRetention: tc.retention}
			s.UtxoStore.BlockHeightRetentionAdjustment = tc.adjustment
			s.UtxoStore.AllowRetentionBelowReorgDepth = tc.lowered

			require.Equal(t, tc.want, s.LaneDepth())
			require.Equal(t, tc.wantLate, s.LaneLateRowDepth())
			require.LessOrEqual(t, s.LaneLateRowDepth(), s.LaneDepth(), "every floor writer anchors at least the late-row depth deep")
			require.Equal(t, tc.warning, s.LaneDepthLowered())
		})
	}
}
