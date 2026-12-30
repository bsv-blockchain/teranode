package pruner

import "testing"

// SetReapPageSize sets how many conflicting records the reaper lists at once, for one test.
func SetReapPageSize(t *testing.T, n int) {
	t.Helper()

	previous := reapPageSize
	reapPageSize = n

	t.Cleanup(func() { reapPageSize = previous })
}
