package blockvalidation

import (
	"net/url"
	"testing"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// unifiedRouteStore stubs only SupportsOutpointOnlySpend; nil-embedded interface
// panics on any other use, proving the routing decision touches nothing else.
// The route no longer reads SupportsOutpointOnlySpend; the rows vary it to prove that.
type unifiedRouteStore struct {
	utxo.Store
	supports bool
}

func (s *unifiedRouteStore) SupportsOutpointOnlySpend() bool { return s.supports }

// nettingUnifiedRouteStore is unifiedRouteStore on a store that nets below the checkpoint.
type nettingUnifiedRouteStore struct {
	unifiedRouteStore
}

func (s *nettingUnifiedRouteStore) NetsBelowCheckpoint() bool { return true }

func newUnifiedRouteSettings(t *testing.T, allowQuick, outpointOnly bool, checkpointHeight int32) *settings.Settings {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.QuickValidateBelowCheckpoint = allowQuick
	tSettings.BlockValidation.OutpointOnlyBelowCheckpoint = outpointOnly

	u, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = u

	params := chaincfg.RegressionNetParams
	params.Checkpoints = []chaincfg.Checkpoint{{Height: checkpointHeight}}
	tSettings.ChainCfgParams = &params

	return tSettings
}

// TestServer_legacyUnifiedRoute: full truth table. The route opens when quick validation is not
// switched off, the source is legacy, the height is at or below the hardcoded checkpoint and the
// caller has proved the block's ancestry, on every store and whatever the outpoint-only spend
// mode. wantEligible is legacyUnifiedEligible's answer for the same row, which must not read the
// proof.
func TestServer_legacyUnifiedRoute(t *testing.T) {
	t.Parallel()

	const cp = int32(2000)

	tests := []struct {
		name         string
		allowQuick   bool
		outpointOnly bool
		supports     bool
		nets         bool
		baseURL      string
		height       uint32
		headerProven bool
		nilChain     bool
		want         bool
		wantEligible bool
	}{
		{name: "all on, legacy, below, proven", allowQuick: true, outpointOnly: true, supports: true, baseURL: "legacy", height: 1000, headerProven: true, want: true, wantEligible: true},
		{name: "all on, legacy, below, unproven", allowQuick: true, outpointOnly: true, supports: true, baseURL: "legacy", height: 1000, headerProven: false, want: false, wantEligible: true},
		{name: "at checkpoint, proven", allowQuick: true, outpointOnly: true, supports: true, baseURL: "legacy", height: 2000, headerProven: true, want: true, wantEligible: true},
		{name: "at checkpoint, unproven", allowQuick: true, outpointOnly: true, supports: true, baseURL: "legacy", height: 2000, headerProven: false, want: false, wantEligible: true},
		{name: "above checkpoint", allowQuick: true, outpointOnly: true, supports: true, baseURL: "legacy", height: 2001, headerProven: true, want: false, wantEligible: false},
		{name: "quick validation off", allowQuick: false, outpointOnly: true, supports: true, baseURL: "legacy", height: 1000, headerProven: true, want: false, wantEligible: false},
		{name: "outpoint-only spend mode off", allowQuick: true, outpointOnly: false, supports: true, baseURL: "legacy", height: 1000, headerProven: true, want: true, wantEligible: true},
		{name: "store without outpoint-only spends (aerospike), proven", allowQuick: true, outpointOnly: true, supports: false, baseURL: "legacy", height: 1000, headerProven: true, want: true, wantEligible: true},
		{name: "store without outpoint-only spends, unproven", allowQuick: true, outpointOnly: false, supports: false, baseURL: "legacy", height: 1000, headerProven: false, want: false, wantEligible: true},
		{name: "store without outpoint-only spends, quick validation off", allowQuick: false, outpointOnly: false, supports: false, baseURL: "legacy", height: 1000, headerProven: true, want: false, wantEligible: false},
		{name: "non-legacy source", allowQuick: true, outpointOnly: true, supports: true, baseURL: "http://peer:8090", height: 1000, headerProven: true, want: false, wantEligible: false},
		{name: "height 0", allowQuick: true, outpointOnly: true, supports: true, baseURL: "legacy", height: 0, headerProven: true, want: false, wantEligible: false},
		{name: "no chain params fail closed", allowQuick: true, supports: true, baseURL: "legacy", height: 1000, headerProven: true, nilChain: true, want: false, wantEligible: false},
		// On a netting store the quick-validation setting is not read: full validation cannot
		// take such a block, and the route must not depend on this service's copy, which may
		// differ from the legacy service's. Every other conjunct still holds the route closed.
		{name: "netting, quick validation off, proven", allowQuick: false, outpointOnly: true, supports: true, nets: true, baseURL: "legacy", height: 1000, headerProven: true, want: true, wantEligible: true},
		{name: "netting, quick validation off, unproven", allowQuick: false, outpointOnly: true, supports: true, nets: true, baseURL: "legacy", height: 1000, headerProven: false, want: false, wantEligible: true},
		{name: "netting, quick validation off, above checkpoint", allowQuick: false, outpointOnly: true, supports: true, nets: true, baseURL: "legacy", height: 2001, headerProven: true, want: false, wantEligible: false},
		{name: "netting, quick validation off, non-legacy source", allowQuick: false, outpointOnly: true, supports: true, nets: true, baseURL: "http://peer:8090", height: 1000, headerProven: true, want: false, wantEligible: false},
		{name: "netting, outpoint-only spend mode off", allowQuick: true, outpointOnly: false, supports: true, nets: true, baseURL: "legacy", height: 1000, headerProven: true, want: true, wantEligible: true},
		{name: "netting, both settings off, proven", allowQuick: false, outpointOnly: false, supports: true, nets: true, baseURL: "legacy", height: 1000, headerProven: true, want: true, wantEligible: true},
		{name: "netting, both settings off, unproven", allowQuick: false, outpointOnly: false, supports: true, nets: true, baseURL: "legacy", height: 1000, headerProven: false, want: false, wantEligible: true},
		{name: "netting, both settings off, above checkpoint", allowQuick: false, outpointOnly: false, supports: true, nets: true, baseURL: "legacy", height: 2001, headerProven: true, want: false, wantEligible: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tSettings := newUnifiedRouteSettings(t, tt.allowQuick, tt.outpointOnly, cp)
			if tt.nilChain {
				tSettings.ChainCfgParams = nil
			}

			var store utxo.Store = &unifiedRouteStore{supports: tt.supports}
			if tt.nets {
				store = &nettingUnifiedRouteStore{unifiedRouteStore{supports: tt.supports}}
			}

			u := &Server{
				settings:  tSettings,
				utxoStore: store,
			}

			block := &model.Block{Height: tt.height}
			require.Equal(t, tt.want, u.legacyUnifiedRoute(block, tt.baseURL, tt.headerProven))
			require.Equal(t, tt.wantEligible, u.legacyUnifiedEligible(block, tt.baseURL), "eligibility never reads the proof")
		})
	}
}
