// Package pgtx runs the packedsql store's PostgreSQL transactions.
package pgtx

import (
	"context"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// deadlockRetries is how many times a transaction PostgreSQL stopped as a deadlock runs again.
const deadlockRetries = 5

// deadlockRetryBase is the first back-off before a retry. It doubles each time, with jitter.
// PostgreSQL has already waited deadlock_timeout to detect the cycle, so the back-off only
// spreads the retries out.
const deadlockRetryBase = 5 * time.Millisecond

// Run runs fn in one READ COMMITTED transaction and commits it. An error from fn rolls the
// transaction back and is returned as it is. A deadlock, from fn or from the commit, runs the
// whole transaction again, so fn must reset any result it writes outside the transaction.
//
// The isolation level is explicit because the store's row locks depend on it: a statement that
// follows a row lock must see everything committed before the lock was granted, whatever default
// the role or the database sets.
func Run(ctx context.Context, pool *pgxpool.Pool, what string, fn func(dbTx pgx.Tx) error) error {
	return Retry(ctx, func() error { return runOnce(ctx, pool, what, fn) })
}

// Retry runs fn, and runs it again when it fails with a deadlock. fn must be one whole
// transaction or one autocommit statement, so a retry starts from nothing.
func Retry(ctx context.Context, fn func() error) error {
	err := fn()

	for attempt := 0; attempt < deadlockRetries && IsDeadlock(err); attempt++ {
		wait := deadlockRetryBase << attempt
		wait += time.Duration(rand.Int64N(int64(wait))) //nolint:gosec // jitter, not security

		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait):
		}

		err = fn()
	}

	return err
}

func runOnce(ctx context.Context, pool *pgxpool.Pool, what string, fn func(dbTx pgx.Tx) error) error {
	dbTx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return errors.NewStorageError("packedsql: failed to begin %s transaction", what, err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	if err = fn(dbTx); err != nil {
		return err
	}

	if err = dbTx.Commit(ctx); err != nil {
		return &CommitError{err: errors.NewStorageError("packedsql: failed to commit %s transaction", what, err)}
	}

	return nil
}

// CommitError is a failed commit. Whether the transaction landed is unknown, unlike every other
// error of Run, which means it did not.
type CommitError struct{ err error }

func (e *CommitError) Error() string { return e.err.Error() }

func (e *CommitError) Unwrap() error { return e.err }

// IsDeadlock reports whether err is PostgreSQL's deadlock error, SQLSTATE 40P01. A teranode
// error keeps the text of the driver error it wraps and not the error itself, so the text is
// checked too. pgconn always writes the state into it.
func IsDeadlock(err error) bool {
	if err == nil {
		return false
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "40P01" {
		return true
	}

	return strings.Contains(err.Error(), "(SQLSTATE 40P01)")
}
