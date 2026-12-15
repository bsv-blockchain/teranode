package settings

import (
	"testing"

	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/require"
)

// TestBelowCheckpointSwitches_LoaderReadsKey guards each below-checkpoint switch against a key:
// struct tag that no getBool in NewSettings reads. The default is false, the Go zero value, so
// the test sets the key and reads it back.
func TestBelowCheckpointSwitches_LoaderReadsKey(t *testing.T) {
	cases := []struct {
		key  string
		read func(*Settings) bool
	}{
		{"utxostore_skipTxBodyBelowCheckpoint", func(s *Settings) bool { return s.UtxoStore.SkipTxBodyBelowCheckpoint }},
		{"utxostore_trimExternalBelowCheckpoint", func(s *Settings) bool { return s.UtxoStore.TrimExternalBelowCheckpoint }},
	}

	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			require.False(t, tc.read(NewSettings()), "the default must be off: the switch is opt-in")

			// t.Setenv wins over every settings.conf entry in gocore's lookup and restores the
			// previous state afterwards, so the test is hermetic whatever context the run carries.
			t.Setenv(tc.key, "true")

			require.True(t, tc.read(NewSettings()), "loader must read %s under context %q", tc.key, gocore.Config().GetContext())
		})
	}
}
