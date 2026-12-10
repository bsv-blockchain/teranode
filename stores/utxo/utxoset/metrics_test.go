package utxoset

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// A partition is overdue from its due height on, by one block at that height and one more for
// every block after; before it, zero. The table's horizon gauge is the partition's first height.
func TestObserveRetention(t *testing.T) {
	const table = "test_table"

	for _, c := range []struct {
		name                     string
		oldest, width, reclaimAt uint32
		wantFrom, wantOverdue    float64
	}{
		{"not yet due", 2, 48, 143, 96, 0},
		{"due this block and still there", 2, 48, 144, 96, 1},
		{"left behind for 56 more blocks", 2, 48, 200, 96, 57},
		{"journal partition, retention already taken off", 3474, 288, 1_000_224, 1_000_512, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			observeRetention(table, c.oldest, c.width, c.reclaimAt)

			require.Equal(t, c.wantFrom, testutil.ToFloat64(retainedFromHeight.WithLabelValues(table)))
			require.Equal(t, c.wantOverdue, testutil.ToFloat64(reclaimOverdue.WithLabelValues(table)))
		})
	}
}
