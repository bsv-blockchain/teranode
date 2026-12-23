package settings

import (
	"reflect"
	"testing"
	"time"

	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/require"
)

func TestCheckLaneLeaseRefusesStopNotShorterThanClose(t *testing.T) {
	s := BlockChainSettings{LaneLeaseRenewInterval: 30 * time.Second, LaneLeaseStopAfter: 3 * time.Minute, LaneLeaseCloseAfter: 3 * time.Minute, LaneGrantDuration: 2 * time.Minute}
	require.Error(t, s.CheckLaneLease())

	s.LaneLeaseStopAfter = 2 * time.Minute
	require.NoError(t, s.CheckLaneLease())
}

func TestCheckLaneLeaseRefusesRenewNotShorterThanStop(t *testing.T) {
	s := BlockChainSettings{LaneLeaseRenewInterval: 2 * time.Minute, LaneLeaseStopAfter: 2 * time.Minute, LaneLeaseCloseAfter: 3 * time.Minute, LaneGrantDuration: 2 * time.Minute}
	require.Error(t, s.CheckLaneLease())
}

// A grant duration of zero would leave every grant after its first position.
func TestCheckLaneLeaseRefusesANonPositiveGrantDuration(t *testing.T) {
	s := BlockChainSettings{LaneLeaseRenewInterval: 30 * time.Second, LaneLeaseStopAfter: 2 * time.Minute, LaneLeaseCloseAfter: 3 * time.Minute}
	require.Error(t, s.CheckLaneLease())

	s.LaneGrantDuration = 2 * time.Minute
	require.NoError(t, s.CheckLaneLease())
}

// There is no rows stage: a node goes from shadow straight to lanes, so rows is refused at start.
func TestCheckLaneMigrationAcceptsOffShadowAndLanes(t *testing.T) {
	require.NoError(t, CheckLaneMigration(LaneMigrationOff))
	require.NoError(t, CheckLaneMigration(LaneMigrationShadow))
	require.NoError(t, CheckLaneMigration(LaneMigrationLanes))

	for _, m := range []LaneMigration{LaneMigrationRows, "on", ""} {
		require.Error(t, CheckLaneMigration(m), "%q", m)
	}

	// Only lanes stops the mined write and stores the reorg files; an unknown value does neither.
	for _, m := range []LaneMigration{LaneMigrationOff, LaneMigrationShadow, LaneMigrationRows, "on", ""} {
		require.False(t, m.StopsMinedWrites(), "%q", m)
		require.False(t, m.StoresReorgFiles(), "%q", m)
	}

	require.True(t, LaneMigrationLanes.StopsMinedWrites())
	require.True(t, LaneMigrationLanes.StoresReorgFiles())

	require.False(t, LaneMigrationOff.Stamps())
	require.True(t, LaneMigrationShadow.Stamps())
	require.True(t, LaneMigrationRows.Stamps())
	require.True(t, LaneMigrationLanes.Stamps())

	// An unknown value never stamps, so code that checks Stamps before CheckLaneMigration still
	// writes nothing for a typo.
	require.False(t, LaneMigration("on").Stamps())
	require.False(t, LaneMigration("").Stamps())

	// Subtree meta is stored when its setting is on, and at lanes with it off.
	for _, tc := range []struct {
		setting   bool
		migration LaneMigration
		want      bool
	}{
		{false, LaneMigrationOff, false},
		{false, LaneMigrationShadow, false},
		{false, LaneMigrationLanes, true},
		{true, LaneMigrationOff, true},
		{true, LaneMigrationLanes, true},
	} {
		s := &Settings{}
		s.BlockAssembly.StoreTxInpointsForSubtreeMeta = tc.setting
		s.UtxoStore.LaneMigration = tc.migration
		require.Equal(t, tc.want, s.SubtreeMetaStored(), "setting %t at %q", tc.setting, tc.migration)
	}
}

// The running cap must be below the retention at rows and lanes, where it acts; off and shadow refuse
// nothing.
func TestCheckLaneCap(t *testing.T) {
	tests := []struct {
		step      LaneMigration
		cap, keep uint32
		refused   bool
	}{
		{LaneMigrationRows, 144, 288, false},
		{LaneMigrationLanes, 287, 288, false},
		{LaneMigrationRows, 288, 288, true},
		{LaneMigrationLanes, 300, 288, true},
		{LaneMigrationShadow, 300, 288, false},
		{LaneMigrationOff, 300, 288, false},
	}

	for _, tt := range tests {
		s := NewSettings()
		s.UtxoStore.LaneMigration = tt.step
		s.UtxoStore.UnminedTxRetention = tt.cap
		s.GlobalBlockHeightRetention = tt.keep

		require.Equal(t, tt.refused, s.CheckLaneCap() != nil, "%s cap %d retention %d", tt.step, tt.cap, tt.keep)
	}
}

// Lane input is strict at rows and lanes, and at shadow only once the conversion has finished, so a
// node mid-conversion keeps counting what is missing instead of refusing it. The running cap acts
// under strict lane input, at lanes too, where it judges mined state from the lane index.
func TestLaneStrict(t *testing.T) {
	tests := []struct {
		name     string
		step     LaneMigration
		finished bool
		want     bool
		capActs  bool
	}{
		{"off", LaneMigrationOff, false, false, false},
		{"off with the conversion finished", LaneMigrationOff, true, false, false},
		{"shadow", LaneMigrationShadow, false, false, false},
		{"shadow with the conversion finished", LaneMigrationShadow, true, true, true},
		{"rows", LaneMigrationRows, false, true, true},
		{"lanes", LaneMigrationLanes, false, true, true},
		{"lanes with the conversion finished", LaneMigrationLanes, true, true, true},
		{"unknown value", LaneMigration("on"), true, false, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewSettings()
			s.UtxoStore.LaneMigration = tt.step
			s.UtxoStore.SetLaneConversionFinished(tt.finished)

			require.Equal(t, tt.want, s.UtxoStore.LaneStrict())
			require.Equal(t, tt.capActs, s.UtxoStore.RunningCapActs())
		})
	}
}

func TestLaneLeaseDefaults(t *testing.T) {
	s := NewSettings()

	require.Equal(t, 30*time.Second, s.BlockChain.LaneLeaseRenewInterval)
	require.Equal(t, 2*time.Minute, s.BlockChain.LaneLeaseStopAfter)
	require.Equal(t, 3*time.Minute, s.BlockChain.LaneLeaseCloseAfter)
	require.Equal(t, uint64(10_000), s.BlockChain.LaneGrantMin)
	require.Equal(t, 2*time.Minute, s.BlockChain.LaneGrantDuration)
	require.Equal(t, LaneMigrationOff, s.UtxoStore.LaneMigration)
	require.NoError(t, s.BlockChain.CheckLaneLease())
}

// setConfigForTest sets a config key and, when the test ends, puts back what was there: the old
// value, or no value at all if the key was missing, so the default applies again.
func setConfigForTest(t *testing.T, key, value string) {
	t.Helper()

	old, had := gocore.Config().Get(key)

	gocore.Config().Set(key, value)

	t.Cleanup(func() {
		if had {
			gocore.Config().Set(key, old)
		} else {
			gocore.Config().Unset(key)
		}
	})
}

// TestLaneMigrationIsWired proves the loader reads the key: a struct tag alone is not wiring.
func TestLaneMigrationIsWired(t *testing.T) {
	setConfigForTest(t, "utxostore_laneMigration", "shadow")

	require.Equal(t, LaneMigrationShadow, NewSettings().UtxoStore.LaneMigration)
}

// Each lane lease setting is read from its own key. Every value differs from every default and
// from the others, so a field read from the wrong key shows.
func TestLaneLeaseSettingsAreWired(t *testing.T) {
	setConfigForTest(t, "blockchain_laneLeaseRenewInterval", "7s")
	setConfigForTest(t, "blockchain_laneLeaseStopAfter", "11s")
	setConfigForTest(t, "blockchain_laneLeaseCloseAfter", "13s")
	setConfigForTest(t, "blockchain_laneGrantMin", "123")
	setConfigForTest(t, "blockchain_laneGrantDuration", "17s")

	s := NewSettings().BlockChain

	require.Equal(t, 7*time.Second, s.LaneLeaseRenewInterval)
	require.Equal(t, 11*time.Second, s.LaneLeaseStopAfter)
	require.Equal(t, 13*time.Second, s.LaneLeaseCloseAfter)
	require.Equal(t, uint64(123), s.LaneGrantMin)
	require.Equal(t, 17*time.Second, s.LaneGrantDuration)
	require.NoError(t, s.CheckLaneLease())
}

// A grant of no positions is useless, so a configured minimum of zero is raised to one.
func TestLaneGrantMinHasAFloorOfOne(t *testing.T) {
	setConfigForTest(t, "blockchain_laneGrantMin", "0")

	require.Equal(t, uint64(1), NewSettings().BlockChain.LaneGrantMin)
}

// CheckLaneLease at the edge of each rule: the value on the line is refused and one step inside is
// accepted.
func TestCheckLaneLeaseBoundaries(t *testing.T) {
	valid := BlockChainSettings{
		LaneLeaseRenewInterval: 30 * time.Second,
		LaneLeaseStopAfter:     2 * time.Minute,
		LaneLeaseCloseAfter:    3 * time.Minute,
		LaneGrantDuration:      2 * time.Minute,
	}
	require.NoError(t, valid.CheckLaneLease())

	tests := []struct {
		name   string
		change func(*BlockChainSettings)
		refuse bool
	}{
		{"renew zero", func(s *BlockChainSettings) { s.LaneLeaseRenewInterval = 0 }, true},
		{"renew negative", func(s *BlockChainSettings) { s.LaneLeaseRenewInterval = -time.Second }, true},
		{"renew one nanosecond", func(s *BlockChainSettings) { s.LaneLeaseRenewInterval = time.Nanosecond }, false},
		{"stop equals close", func(s *BlockChainSettings) { s.LaneLeaseStopAfter = s.LaneLeaseCloseAfter }, true},
		{"stop one nanosecond before close", func(s *BlockChainSettings) { s.LaneLeaseStopAfter = s.LaneLeaseCloseAfter - time.Nanosecond }, false},
		{"grant duration zero", func(s *BlockChainSettings) { s.LaneGrantDuration = 0 }, true},
		{"grant duration one nanosecond", func(s *BlockChainSettings) { s.LaneGrantDuration = time.Nanosecond }, false},
		{"renew equals stop", func(s *BlockChainSettings) { s.LaneLeaseRenewInterval = s.LaneLeaseStopAfter }, true},
		{"renew one nanosecond before stop", func(s *BlockChainSettings) { s.LaneLeaseRenewInterval = s.LaneLeaseStopAfter - time.Nanosecond }, false},
		{"grant minimum at the documented cap", func(s *BlockChainSettings) { s.LaneGrantMin = 1 << 40 }, false},
		{"grant minimum one above the documented cap", func(s *BlockChainSettings) { s.LaneGrantMin = 1<<40 + 1 }, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := valid
			test.change(&s)

			if test.refuse {
				require.Error(t, s.CheckLaneLease())
			} else {
				require.NoError(t, s.CheckLaneLease())
			}
		})
	}
}

// The utxostore_laneMigration text says lanes runs on utxoset as well as Aerospike, and how utxoset's
// identity rows leave at lanes, so an operator is not told utxoset refuses a step it now runs.
func TestLaneMigrationDocNamesUtxosetAtLanes(t *testing.T) {
	field, ok := reflect.TypeOf(UtxoStoreSettings{}).FieldByName("LaneMigration")
	require.True(t, ok)

	longdesc, usage := field.Tag.Get("longdesc"), field.Tag.Get("usage")

	require.Contains(t, usage, "lanes on Aerospike and utxoset only")
	require.Contains(t, longdesc, "Only the Aerospike and utxoset UTXO stores run at lanes")
	require.Contains(t, longdesc, "Aerospike and utxoset only\n- **rows**")
	require.Contains(t, longdesc, "On utxoset, lanes writes no new containment row (tx_mined)")
	require.NotContains(t, longdesc, "Only the Aerospike UTXO store runs at lanes")
	require.NotContains(t, longdesc, "(Lanes, above); Aerospike only")
}
