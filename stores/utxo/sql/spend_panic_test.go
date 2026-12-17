package sql

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// TestSpendPanicRecovery pins that a panic recovered in Spend is returned as an error, and not as a
// transient local fault, from Spend and from SpendAndCreate around it: a fault callers retry would
// repeat the panic forever. A nil *bt.Tx panics inside utxo.GetSpends.
func TestSpendPanicRecovery(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spend func(ctx context.Context, store *Store) ([]*utxo.Spend, error)
	}{
		{
			name: "Spend",
			spend: func(ctx context.Context, store *Store) ([]*utxo.Spend, error) {
				return store.Spend(ctx, nil, store.GetBlockHeight()+1)
			},
		},
		{
			name: "SpendAndCreate",
			spend: func(ctx context.Context, store *Store) ([]*utxo.Spend, error) {
				_, spends, err := store.SpendAndCreate(ctx, nil, store.GetBlockHeight()+1)
				return spends, err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			store, _ := setup(ctx, t)

			spends, err := tc.spend(ctx, store)
			require.Error(t, err, "the panic must surface as an error, not (nil, nil)")
			require.Nil(t, spends)
			require.Contains(t, err.Error(), "panic")
			require.False(t, errors.IsTransientLocalError(err), "a recovered panic must not read as a retryable fault: %v", err)
		})
	}
}

// TestHandleSpendPanic exercises the helper directly so the panic-recovery
// contract is unit-tested without needing to provoke a real panic.
func TestHandleSpendPanic(t *testing.T) {
	initPrometheusMetrics()

	logger := ulogger.TestLogger{}

	t.Run("nil recovered leaves err untouched", func(t *testing.T) {
		var err error
		handleSpendPanic(nil, &err, logger)
		require.NoError(t, err)
	})

	t.Run("recovered value sets err when nil", func(t *testing.T) {
		var err error
		handleSpendPanic("boom", &err, logger)
		require.Error(t, err)
		require.Contains(t, err.Error(), "panic")
		require.Contains(t, err.Error(), "boom")
	})

	t.Run("existing err is preserved", func(t *testing.T) {
		var (
			original error = errors.NewUnknownError("original failure")
			err            = original
		)
		handleSpendPanic("late panic", &err, logger)
		require.Same(t, original, err)
	})
}
