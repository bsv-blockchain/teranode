package model

import (
	"net/url"
	"testing"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// eligibilityStore is a minimal utxo.Store stub: nil-embedded interface panics on
// any method except SupportsOutpointOnlySpend.
type eligibilityStore struct {
	utxo.Store
	supports bool
	// unproven is a server that has not proven the outpoint-only skip (Aerospike).
	unproven bool
}

func (s *eligibilityStore) SupportsOutpointOnlySpend() bool { return s.supports }

func (s *eligibilityStore) OutpointOnlySpendReady() bool { return !s.unproven }

// TestBelowCheckpoint: the single boundary definition. highest>0 (no checkpoints
// = never below), height>0 (genesis excluded), height <= highest inclusive.
func TestBelowCheckpoint(t *testing.T) {
	cps := []chaincfg.Checkpoint{{Height: 100}, {Height: 2000}, {Height: 500}}

	tests := []struct {
		name        string
		checkpoints []chaincfg.Checkpoint
		height      uint32
		want        bool
	}{
		{name: "no checkpoints", checkpoints: nil, height: 1, want: false},
		{name: "empty checkpoints", checkpoints: []chaincfg.Checkpoint{}, height: 1, want: false},
		{name: "genesis excluded", checkpoints: cps, height: 0, want: false},
		{name: "height 1", checkpoints: cps, height: 1, want: true},
		{name: "below highest", checkpoints: cps, height: 1999, want: true},
		{name: "at highest (inclusive)", checkpoints: cps, height: 2000, want: true},
		{name: "above highest", checkpoints: cps, height: 2001, want: false},
		{name: "negative-height checkpoint ignored", checkpoints: []chaincfg.Checkpoint{{Height: -5}}, height: 1, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, BelowCheckpoint(tt.checkpoints, tt.height))
		})
	}
}

// TestForkBelowCheckpoint: bitcoin-sv's bad-fork-prior-to-checkpoint. Only checkpoints
// the tip has reached count; a block below the highest of those is a fork below it.
func TestForkBelowCheckpoint(t *testing.T) {
	cps := []chaincfg.Checkpoint{{Height: 100}, {Height: 2000}, {Height: 500}}

	tests := []struct {
		name        string
		checkpoints []chaincfg.Checkpoint
		blockHeight uint32
		tipHeight   uint32
		want        bool
	}{
		{name: "no checkpoints", checkpoints: nil, blockHeight: 1, tipHeight: 5000, want: false},
		{name: "tip below every checkpoint (initial sync)", checkpoints: cps, blockHeight: 50, tipHeight: 49, want: false},
		{name: "below highest checkpoint the tip reached", checkpoints: cps, blockHeight: 499, tipHeight: 1999, want: true},
		{name: "at highest checkpoint the tip reached", checkpoints: cps, blockHeight: 500, tipHeight: 1999, want: false},
		{name: "above reached checkpoint, below unreached one", checkpoints: cps, blockHeight: 1500, tipHeight: 1999, want: false},
		{name: "tip exactly at highest checkpoint", checkpoints: cps, blockHeight: 1999, tipHeight: 2000, want: true},
		{name: "tip past all checkpoints, block above them", checkpoints: cps, blockHeight: 2001, tipHeight: 3000, want: false},
		{name: "negative-height checkpoint ignored", checkpoints: []chaincfg.Checkpoint{{Height: -5}}, blockHeight: 1, tipHeight: 10, want: false},
		{name: "genesis has no parent to fork from", checkpoints: cps, blockHeight: 0, tipHeight: 3000, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, ForkBelowCheckpoint(tt.checkpoints, tt.blockHeight, tt.tipHeight))
		})
	}
}

// TestOutpointOnlyEligible: full truth table for the shared outpoint-only gate.
// Every conjunct must hold; any one missing keeps the gate closed (fail-safe).
func TestOutpointOnlyEligible(t *testing.T) {
	params := chaincfg.RegressionNetParams
	params.Checkpoints = []chaincfg.Checkpoint{{Height: 2000}}

	newSettings := func(enabled bool) *settings.Settings {
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockValidation.OutpointOnlyBelowCheckpoint = enabled
		u, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)
		tSettings.UtxoStore.UtxoStore = u
		tSettings.ChainCfgParams = &params
		return tSettings
	}

	supported := &eligibilityStore{supports: true}
	unsupported := &eligibilityStore{supports: false}
	unproven := &eligibilityStore{supports: true, unproven: true}

	tests := []struct {
		name     string
		settings *settings.Settings
		store    *eligibilityStore
		params   *chaincfg.Params
		height   uint32
		want     bool
	}{
		{name: "all conjuncts hold, below", settings: newSettings(true), store: supported, params: &params, height: 1000, want: true},
		{name: "at checkpoint", settings: newSettings(true), store: supported, params: &params, height: 2000, want: true},
		{name: "above checkpoint", settings: newSettings(true), store: supported, params: &params, height: 2001, want: false},
		{name: "server has not proven the skip", settings: newSettings(true), store: unproven, params: &params, height: 1000, want: false},
		{name: "height 0 (genesis)", settings: newSettings(true), store: supported, params: &params, height: 0, want: false},
		{name: "flag off", settings: newSettings(false), store: supported, params: &params, height: 1000, want: false},
		{name: "store does not support", settings: newSettings(true), store: unsupported, params: &params, height: 1000, want: false},
		{name: "nil params", settings: newSettings(true), store: supported, params: nil, height: 1000, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, OutpointOnlyEligible(tt.settings, tt.store, tt.params, tt.height))
		})
	}

	t.Run("nil settings", func(t *testing.T) {
		require.False(t, OutpointOnlyEligible(nil, supported, &params, 1000))
	})

	t.Run("nil store", func(t *testing.T) {
		require.False(t, OutpointOnlyEligible(newSettings(true), nil, &params, 1000))
	})

	t.Run("no checkpoints on params", func(t *testing.T) {
		noCp := chaincfg.RegressionNetParams
		noCp.Checkpoints = nil
		require.False(t, OutpointOnlyEligible(newSettings(true), supported, &noCp, 1000))
	})
}
