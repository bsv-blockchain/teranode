package sql

import (
	"testing"

	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
)

// TestStuckLockedFlag runs the shared stuck-lock test on SQLite and Postgres, whose clears take the
// row's lock differently: a move-back's lock written while the clear holds the row must survive it.
func TestStuckLockedFlag(t *testing.T) {
	parallelPostgres(t)

	for _, backend := range heightBackends() {
		t.Run(backend.name, func(t *testing.T) {
			store, _ := backend.build(t)

			tests.StuckLockedFlag(t, store)
		})
	}
}
