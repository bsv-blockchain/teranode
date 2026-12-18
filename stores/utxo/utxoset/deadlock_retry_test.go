package utxoset

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// TestWithDeadlockRetry pins the retry. The store wraps a statement's error in a storage error,
// which keeps the message and drops the *pgconn.PgError, so the first version of the check
// found no deadlock and never retried. A wrapped deadlock is retried until it succeeds; any
// other error is returned at once; and a deadlock that persists stops after deadlockRetries.
func TestWithDeadlockRetry(t *testing.T) {
	ctx := context.Background()
	wrapped := errors.NewStorageError("[utxoset][SetLocked] ident", &pgconn.PgError{Code: "40P01", Message: "deadlock detected"})

	require.True(t, isDeadlock(wrapped), "a wrapped deadlock is still a deadlock")
	require.False(t, isDeadlock(errors.NewStorageError("[utxoset] other", &pgconn.PgError{Code: "23505"})))
	require.False(t, isDeadlock(nil))

	t.Run("a wrapped deadlock is retried until it succeeds", func(t *testing.T) {
		before := testutil.ToFloat64(deadlockRetried.WithLabelValues("test"))
		calls := 0

		err := withDeadlockRetry(ctx, "test", func() error {
			calls++
			if calls < 3 {
				return wrapped
			}

			return nil
		})
		require.NoError(t, err)
		require.Equal(t, 3, calls)
		require.Equal(t, before+2, testutil.ToFloat64(deadlockRetried.WithLabelValues("test")))
	})

	t.Run("another error is not retried", func(t *testing.T) {
		calls := 0
		other := errors.NewStorageError("[utxoset] other")

		err := withDeadlockRetry(ctx, "test", func() error {
			calls++

			return other
		})
		require.ErrorIs(t, err, other)
		require.Equal(t, 1, calls)
	})

	t.Run("a deadlock that persists stops after the bound", func(t *testing.T) {
		calls := 0

		err := withDeadlockRetry(ctx, "test", func() error {
			calls++

			return wrapped
		})
		require.True(t, isDeadlock(err))
		require.Equal(t, deadlockRetries+1, calls)
	})
}

// A single spend-and-create chosen as a deadlock's victim runs again from the start and commits,
// rather than handing the caller a storage error for a transaction it could store.
func TestSpendAndCreateRetriesADeadlock(t *testing.T) {
	s, ctx := newTestStore(t)

	p := parents(t, s, ctx, 1, 100)[0]
	c := spendOutput(t, p, 0, 2)

	deadlocked := false
	spendAndCreateFault = func() error {
		if deadlocked {
			return nil
		}

		deadlocked = true

		return errors.NewStorageError("[utxoset] spend", &pgconn.PgError{Code: "40P01", Message: "deadlock detected"})
	}

	t.Cleanup(func() { spendAndCreateFault = nil })

	before := testutil.ToFloat64(deadlockRetried.WithLabelValues("spend_and_create"))

	_, _, err := s.spendAndCreateOne(ctx, c, 101, &utxo.CreateOptions{})
	require.NoError(t, err)
	require.True(t, deadlocked)
	require.Equal(t, before+1, testutil.ToFloat64(deadlockRetried.WithLabelValues("spend_and_create")))
	require.Positive(t, utxoCount(t, s, ctx, c), "created on the second attempt")
	require.Zero(t, utxoCount(t, s, ctx, p), "the parent's output is spent once")

	// A false claim about the parent's output: the first attempt answers it with the store's value,
	// so the rerun must put the caller's claim back and be refused again.
	q := parents(t, s, ctx, 1, 100)[0]
	forged := spendOutput(t, q, 0, 2)
	forged.Inputs[0].PreviousTxSatoshis++

	deadlocked = false

	_, _, err = s.spendAndCreateOne(ctx, forged, 101, &utxo.CreateOptions{})
	require.True(t, deadlocked)
	require.ErrorIs(t, err, errors.ErrUtxoHashMismatch, "the rerun meets the caller's claim, not the store's")
	require.Zero(t, utxoCount(t, s, ctx, forged), "not created")
	require.Equal(t, 1, utxoCount(t, s, ctx, q), "the parent's output stays unspent")
}
