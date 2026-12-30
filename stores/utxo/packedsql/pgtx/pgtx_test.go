package pgtx

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestIsDeadlock(t *testing.T) {
	deadlock := &pgconn.PgError{Code: "40P01", Message: "deadlock detected"}

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "no error"},
		{name: "driver error", err: deadlock, want: true},
		{name: "wrapped in a storage error", err: errors.NewStorageError("spend failed", deadlock), want: true},
		{name: "other driver error", err: &pgconn.PgError{Code: "23505"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, IsDeadlock(tc.err)) })
	}
}

func TestRetryIsBounded(t *testing.T) {
	calls := 0
	deadlock := &pgconn.PgError{Code: "40P01"}

	err := Retry(context.Background(), func() error {
		calls++
		return deadlock
	})
	require.True(t, IsDeadlock(err), "the deadlock surfaces once the retries are spent")
	require.Equal(t, deadlockRetries+1, calls)
}

// TestRun drives Run against a real server: it commits, it rolls back on an error, and two
// transactions that lock the same rows in opposite orders both land.
func TestRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	dsn, cleanup, err := postgres.SetupTestPostgresContainer()
	require.NoError(t, err)

	t.Cleanup(func() { _ = cleanup() })

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)

	t.Cleanup(pool.Close)

	_, err = pool.Exec(ctx, `CREATE TABLE counters (id INT PRIMARY KEY, n INT NOT NULL)`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO counters VALUES (1, 0), (2, 0)`)
	require.NoError(t, err)

	counter := func(id int) (n int) {
		require.NoError(t, pool.QueryRow(ctx, `SELECT n FROM counters WHERE id = $1`, id).Scan(&n))
		return n
	}

	bump := func(dbTx pgx.Tx, id int) error {
		_, execErr := dbTx.Exec(ctx, `UPDATE counters SET n = n + 1 WHERE id = $1`, id)
		return execErr
	}

	refused := errors.NewProcessingError("refused")

	require.ErrorIs(t, Run(ctx, pool, "test", func(dbTx pgx.Tx) error {
		require.NoError(t, bump(dbTx, 1))
		return refused
	}), refused)
	require.Zero(t, counter(1), "an error rolls the transaction back")

	var (
		wg      sync.WaitGroup
		barrier sync.WaitGroup
		errs    [2]error
	)

	barrier.Add(2)

	for i, order := range [][2]int{{1, 2}, {2, 1}} {
		wg.Add(1)

		go func() {
			defer wg.Done()

			first := true

			errs[i] = Run(ctx, pool, "test", func(dbTx pgx.Tx) error {
				if bumpErr := bump(dbTx, order[0]); bumpErr != nil {
					return bumpErr
				}

				if first {
					first = false

					barrier.Done()
					barrier.Wait()
				}

				return bump(dbTx, order[1])
			})
		}()
	}

	wg.Wait()

	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.Equal(t, 2, counter(1))
	require.Equal(t, 2, counter(2))
}
