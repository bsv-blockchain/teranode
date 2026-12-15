package settings

import (
	"testing"
	"time"

	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/require"
)

// TestLegacyBlockPark_Defaults guards the loader entries for the two settings
// that control keeping an out-of-order block instead of throwing it away. A
// struct tag on its own loads nothing: without the matching lines in
// NewSettings() both fields arrive zero, and zero means "off" for each of them,
// so the park would be permanently unreachable no matter what an operator
// configures. This repo has shipped that mistake before.
//
// The park's byte bound, legacy_parkBackstopBytes, is not here: it brakes the
// download pass before a block is asked for (TestLegacyBlockScheduler_Defaults), not
// the park when a block arrives, so a block already asked for is never refused.
func TestLegacyBlockPark_Defaults(t *testing.T) {
	tSettings := NewSettings()

	require.NotNil(t, tSettings)
	require.Equal(t, 10*time.Second, tSettings.Legacy.ParkStoreTimeout,
		"default must be 10s, well under the blob store's own 25s permit deadline")
	require.Less(t, tSettings.Legacy.ParkStoreTimeout, 25*time.Second,
		"a caller deadline can only shorten the store's 25s permit wait, so above 25s this setting does nothing")
}

// TestLegacyBlockPark_LoaderReadsOverrides catches the field-exists-but-the-
// loader-never-reads-it mistake: distinctive configured values must come back
// out of the loaded settings.
func TestLegacyBlockPark_LoaderReadsOverrides(t *testing.T) {
	gocore.Config().Set("legacy_parkStoreTimeout", "45s")

	t.Cleanup(func() {
		gocore.Config().Set("legacy_parkStoreTimeout", "")
	})

	tSettings := NewSettings()

	require.Equal(t, 45*time.Second, tSettings.Legacy.ParkStoreTimeout)
}
