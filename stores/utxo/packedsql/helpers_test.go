package packedsql

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/stretchr/testify/require"
)

// createTx stores tx without spending its inputs.
func createTx(ctx context.Context, store *Store, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	md, _, err := store.SpendAndCreate(ctx, tx, blockHeight, append(opts, utxo.WithCreateOnly())...)

	return md, err
}

// spendTx spends the inputs of tx without storing it.
func spendTx(ctx context.Context, store *Store, tx *bt.Tx, blockHeight uint32, ignoreFlags ...utxo.IgnoreFlags) ([]*utxo.Spend, error) {
	opts := []utxo.CreateOption{utxo.WithSpendOnly()}

	for _, ig := range ignoreFlags {
		opts = append(opts, func(o *utxo.CreateOptions) { o.IgnoreFlags = ig })
	}

	_, spends, err := store.SpendAndCreate(ctx, tx, blockHeight, opts...)

	return spends, err
}

// waitForLockWait waits until a statement that contains fragment waits for a row lock.
func waitForLockWait(t *testing.T, store *Store, fragment string) {
	t.Helper()

	require.Eventually(t, func() bool {
		var waiting bool

		require.NoError(t, store.pool.QueryRow(context.Background(),
			`SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			  WHERE datname = current_database() AND wait_event_type = 'Lock' AND strpos(query, $1) > 0)`,
			fragment).Scan(&waiting))

		return waiting
	}, 20*time.Second, 5*time.Millisecond, "no statement with %q waits for a lock", fragment)
}

// awaitErr returns what a goroutine sent, and fails the test when it hangs.
func awaitErr(t *testing.T, ch <-chan error) error {
	t.Helper()

	select {
	case err := <-ch:
		return err
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the store call did not return")
		return nil
	}
}
