package netsync

import (
	"context"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// outpointOnlySpyStore wraps NullStore to count BatchPreviousOutputsDecorate calls
// and capture the CreateOptions passed to Create, so tests can assert which legacy
// path engaged without standing up a real SQL store.
type outpointOnlySpyStore struct {
	*nullstore.NullStore
	decorateCalls atomic.Int32
}

func (s *outpointOnlySpyStore) BatchPreviousOutputsDecorate(ctx context.Context, txs []*bt.Tx) error {
	s.decorateCalls.Add(1)
	return s.NullStore.BatchPreviousOutputsDecorate(ctx, txs)
}

// SupportsOutpointOnlySpend overrides the embedded NullStore to model a store that
// honours outpoint-only spends (the SQL stores).
func (s *outpointOnlySpyStore) SupportsOutpointOnlySpend() bool { return true }

// newOutpointOnlySettings returns settings with the outpoint-only spend mode set to enabled,
// a SQL-backed (sqlitememory) or Aerospike UTXO store URL, and a single hard-coded checkpoint
// at checkpointHeight on the chain params.
func newOutpointOnlySettings(t *testing.T, enabled bool, sqlStore bool, checkpointHeight int32) (*settings.Settings, *chaincfg.Params) {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.OutpointOnlyBelowCheckpoint = enabled

	if sqlStore {
		u, err := url.Parse("sqlitememory://test")
		require.NoError(t, err)
		tSettings.UtxoStore.UtxoStore = u
	} else {
		// aerospike scheme = non-SQL
		u, err := url.Parse("aerospike://host:3000/ns/set")
		require.NoError(t, err)
		tSettings.UtxoStore.UtxoStore = u
	}

	params := chaincfg.RegressionNetParams
	params.Checkpoints = []chaincfg.Checkpoint{{Height: checkpointHeight}}
	tSettings.ChainCfgParams = &params

	return tSettings, &params
}

// TestSyncManager_unifiedRoute is the truth table for legacy's route rule. Below the highest
// hardcoded checkpoint a block takes quick validation on every store, whatever the outpoint-only
// spend mode and whether or not the store supports it; only the quick-validation setting off,
// the height, or missing checkpoints keep it on full validation.
func TestSyncManager_unifiedRoute(t *testing.T) {
	const checkpointHeight = int32(1000)
	const below = uint32(500)
	const atCheckpoint = uint32(1000)
	const above = uint32(1500)

	tests := []struct {
		name         string
		quickOff     bool
		outpointOnly bool
		supporting   bool
		nilChain     bool
		noCheckpts   bool
		nilSettings  bool
		height       uint32
		want         bool
	}{
		{name: "outpoint-only off, non-supporting store (aerospike), below", height: below, want: true},
		{name: "outpoint-only on, non-supporting store, below", outpointOnly: true, height: below, want: true},
		{name: "outpoint-only off, supporting store (SQL), below", supporting: true, height: below, want: true},
		{name: "outpoint-only on, supporting store, at checkpoint", outpointOnly: true, supporting: true, height: atCheckpoint, want: true},
		{name: "quick validation off: not the quick route", quickOff: true, outpointOnly: true, supporting: true, height: below, want: false},
		{name: "above checkpoint", supporting: true, height: above, want: false},
		// Height 0 is fail-closed: genesis carries only a coinbase and never flows through here.
		{name: "height 0 fail-closed", height: 0, want: false},
		{name: "nil chain params", nilChain: true, height: below, want: false},
		{name: "no checkpoints", noCheckpts: true, height: below, want: false},
		{name: "nil settings fail closed", nilSettings: true, height: below, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tSettings, params := newOutpointOnlySettings(t, tt.outpointOnly, tt.supporting, checkpointHeight)
			tSettings.BlockValidation.QuickValidateBelowCheckpoint = !tt.quickOff

			sm := &SyncManager{
				settings:    tSettings,
				chainParams: params,
				logger:      ulogger.TestLogger{},
			}

			if tt.supporting {
				sm.utxoStore = &outpointOnlySpyStore{NullStore: &nullstore.NullStore{}}
			} else {
				sm.utxoStore = &nullstore.NullStore{}
			}

			if tt.nilChain {
				sm.chainParams = nil
				sm.settings.ChainCfgParams = nil
			}

			if tt.noCheckpts {
				noCp := chaincfg.RegressionNetParams
				noCp.Checkpoints = nil
				sm.chainParams = &noCp
				sm.settings.ChainCfgParams = &noCp
			}

			if tt.nilSettings {
				sm.settings = nil
			}

			require.Equal(t, tt.want, sm.unifiedRoute(tt.height), "unifiedRoute(%d)", tt.height)
		})
	}
}

// TestSyncManager_needsParentMinedWait: the parent-mined wait is skipped only for a header-proven
// block on the quick-validation route, on every store. An unproven block, a block above the
// checkpoint, or quick validation switched off takes the wait.
func TestSyncManager_needsParentMinedWait(t *testing.T) {
	const checkpointHeight = int32(1000)

	tests := []struct {
		name       string
		quickOff   bool
		supporting bool
		origin     blockRequestOrigin
		height     uint32
		want       bool
	}{
		{name: "height 0 never waits", quickOff: true, origin: headerProven, height: 0, want: false},
		{name: "height 1 never waits", quickOff: true, origin: headerProven, height: 1, want: false},
		{name: "quick validation off, below checkpoint: waits", quickOff: true, supporting: true, origin: headerProven, height: 500, want: true},
		{name: "unproven, below checkpoint: waits", supporting: true, origin: peerAdvertised, height: 500, want: true},
		{name: "proven, non-supporting store (aerospike), below checkpoint: skips", origin: headerProven, height: 500, want: false},
		{name: "proven, supporting store, at checkpoint: skips", supporting: true, origin: headerProven, height: 1000, want: false},
		{name: "proven, above checkpoint: waits", supporting: true, origin: headerProven, height: 1500, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tSettings, params := newOutpointOnlySettings(t, false, tt.supporting, checkpointHeight)
			tSettings.BlockValidation.QuickValidateBelowCheckpoint = !tt.quickOff

			sm := &SyncManager{
				settings:    tSettings,
				chainParams: params,
				logger:      ulogger.TestLogger{},
			}

			if tt.supporting {
				sm.utxoStore = &outpointOnlySpyStore{NullStore: &nullstore.NullStore{}}
			} else {
				sm.utxoStore = &nullstore.NullStore{}
			}

			require.Equal(t, tt.want, sm.needsParentMinedWait(tt.origin, tt.height), "needsParentMinedWait(%d)", tt.height)
		})
	}
}

// nettingSpyStore is outpointOnlySpyStore on a store that nets below the checkpoint (utxoset).
type nettingSpyStore struct {
	outpointOnlySpyStore
}

func (s *nettingSpyStore) NetsBelowCheckpoint() bool { return true }

// TestSyncManager_unifiedRouteIgnoresTheRouteSettingsOnANettingStore: on a store that nets
// below the checkpoint the legacy service takes the unified route, and holds back an unproven
// block, whatever its copies of the quick-validation and spend-mode settings say. Block
// validation reaches the same answer from the store, so services whose copies differ cannot
// disagree on the route.
func TestSyncManager_unifiedRouteIgnoresTheRouteSettingsOnANettingStore(t *testing.T) {
	const checkpointHeight = int32(1000)

	for _, flags := range []struct{ allowQuick, outpointOnly bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		tSettings, params := newOutpointOnlySettings(t, flags.outpointOnly, true, checkpointHeight)
		tSettings.BlockValidation.QuickValidateBelowCheckpoint = flags.allowQuick

		sm := &SyncManager{settings: tSettings, chainParams: params, utxoStore: &nettingSpyStore{outpointOnlySpyStore{NullStore: &nullstore.NullStore{}}}}
		require.True(t, sm.unifiedRoute(500), "netting store, allowQuick=%v outpointOnly=%v: below the checkpoint", flags.allowQuick, flags.outpointOnly)
		require.False(t, sm.unifiedRoute(1001), "netting store, allowQuick=%v outpointOnly=%v: above the checkpoint", flags.allowQuick, flags.outpointOnly)
		require.False(t, sm.needsParentMinedWait(headerProven, 500), "netting store, allowQuick=%v outpointOnly=%v: no mined wait for a proven block", flags.allowQuick, flags.outpointOnly)

		// A store that does not net follows the quick-validation setting alone.
		sm.utxoStore = &outpointOnlySpyStore{NullStore: &nullstore.NullStore{}}
		require.Equal(t, flags.allowQuick, sm.unifiedRoute(500), "non-netting store, allowQuick=%v outpointOnly=%v", flags.allowQuick, flags.outpointOnly)
	}
}
