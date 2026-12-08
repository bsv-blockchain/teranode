//go:build bvgaps

package settings_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// GAP-BV-033 (BV-CONFIG-006): production code reads every BlockValidation setting. Today the 14
// settings in knownUnreadBlockValidationSettings are read into the struct and used by nothing.
func TestKnownDefect_EveryBlockValidationSettingIsRead(t *testing.T) {
	require.Empty(t, unreadBlockValidationSettings(t))
}
