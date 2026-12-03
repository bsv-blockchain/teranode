package sql

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
)

// TestStuckLockedFlag runs the shared stuck-lock tests on SQLite and Postgres, whose clears take the
// row's lock differently: a move-back's lock written while the clear holds the row must survive it.
// Each case's context ends after two minutes, so a lock wait that hangs fails by name.
func TestStuckLockedFlag(t *testing.T) {
	parallelPostgres(t)

	for _, backend := range heightBackends() {
		t.Run(backend.name, func(t *testing.T) {
			store, buildCtx := backend.build(t)

			ctx, cancel := context.WithTimeout(buildCtx, 2*time.Minute)
			defer cancel()

			tests.StuckLockedFlag(t, ctx, store)
			tests.StuckLockedFlagByLaneRow(t, ctx, store)
		})
	}
}
