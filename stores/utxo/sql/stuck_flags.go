package sql

import (
	"context"
	"database/sql"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// The store side of utxo.CheckAndClearStuckFlags (stores/utxo/stuck_flags.go). The SQL store writes
// a transaction in one database transaction, so it has no creating flag and no pages: the only
// stuck flag is locked, on the transaction's row. A row with no flag is answered from a read without
// the lock. Otherwise the clear takes the row's write lock, reads and judges again, then unlocks the
// row as SetLocked(false) does, all in one database transaction, so a lock
// written by another writer either committed before the read, and is judged, or waits for the clear
// and lands after it.

// sqliteStuckFlagHold bounds how long a clear holds SQLite's write lock. A variable so a test can
// shorten it.
var sqliteStuckFlagHold = 4 * time.Second

// stuckFlagBlockListErr is the message of every failure reading a transaction's block list.
const stuckFlagBlockListErr = "[StuckFlags][%s] reading the block list"

// stuckFlagQueryer is what readStuckFlags reads through: the pool or an open transaction.
type stuckFlagQueryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// ReadStuckFlags implements utxo.StuckFlagClearer.
func (s *Store) ReadStuckFlags(ctx context.Context, hash chainhash.Hash) (_ *utxo.StuckFlagState, err error) {
	defer wrapDriverFault(&err)

	state, _, err := s.readStuckFlags(ctx, s.db, hash)

	return state, err
}

// ClearStuckFlags implements utxo.StuckFlagClearer.
// It wraps its own driver faults where they occur, not at the exit, so decide's refusal reaches the
// caller with its type.
func (s *Store) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	// A first read without the row lock, so a transaction with nothing stuck takes no lock, and on
	// SQLite not the database's write lock. A lock written after this read is left for a later check;
	// a stuck transaction is read and judged again under the lock below.
	first, _, err := s.readStuckFlags(ctx, s.db, hash)
	if err != nil {
		return nil, nil, err
	}

	if !first.Stuck() {
		return first, nil, decide(ctx, first)
	}

	// On SQLite the transaction below holds the database's write lock while decide asks the chain, so
	// it is cut off before the busy timeout util/sql.go gives every connection (5 s): a node write
	// waiting for it then waits instead of failing with SQLITE_BUSY.
	if s.engine == "sqlite" || s.engine == "sqlitememory" {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(ctx, sqliteStuckFlagHold)
		defer cancel()
	}

	txn, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, errors.NewStorageError("[StuckFlags][%s] begin", hash.String(), err)
	}

	defer func() {
		_ = txn.Rollback()
	}()

	// Take the row's write lock before the read. On Postgres a locking read; on SQLite a write that
	// changes nothing takes the database's write lock, which no other writer can hold at once.
	lockSQL := "UPDATE transactions SET locked = locked WHERE hash = $1"
	if s.engine == "postgres" {
		lockSQL = "SELECT id FROM transactions WHERE hash = $1 FOR NO KEY UPDATE"
	}

	if _, err = txn.ExecContext(ctx, lockSQL, hash[:]); err != nil {
		return nil, nil, errors.NewStorageError("[StuckFlags][%s] locking the row", hash.String(), err)
	}

	state, id, err := s.readStuckFlags(ctx, txn, hash)
	if err != nil {
		return nil, nil, err
	}

	if s.stuckFlagReadHook != nil {
		s.stuckFlagReadHook()
	}

	if err = decide(ctx, state); err != nil {
		return state, nil, err
	}

	if !state.Stuck() {
		return state, nil, nil
	}

	if _, err = txn.ExecContext(ctx, "UPDATE transactions SET locked = false WHERE id = $1", id); err != nil {
		return state, nil, errors.NewStorageError("[StuckFlags][%s] clearing locked", hash.String(), err)
	}

	// SetLocked(false) recomputes the row's delete-at height; the clear is the same unlock.
	if err = s.setDAH(ctx, txn, id); err != nil {
		return state, nil, err
	}

	if err = txn.Commit(); err != nil {
		return state, nil, errors.NewStorageError("[StuckFlags][%s] commit", hash.String(), err)
	}

	return state, []utxo.StuckFlagRecord{state.Records[0]}, nil
}

// readStuckFlags reads the transaction's row and mined block list through q, and returns the state
// and the row's id. Each result set is closed before the next query, as SQLite needs.
func (s *Store) readStuckFlags(ctx context.Context, q stuckFlagQueryer, hash chainhash.Hash) (*utxo.StuckFlagState, int, error) {
	var (
		id            int
		locked        bool
		position      sql.NullInt64
		conflictOwned bool
	)

	err := q.QueryRowContext(ctx, "SELECT id, locked, lane_position, conflict_owner IS NOT NULL FROM transactions WHERE hash = $1", hash[:]).Scan(&id, &locked, &position, &conflictOwned)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, 0, errors.NewTxNotFoundError("[StuckFlags][%s] no transaction row", hash.String())
		}

		return nil, 0, errors.NewStorageError("[StuckFlags][%s] reading the transaction row", hash.String(), err)
	}

	rows, err := q.QueryContext(ctx, "SELECT block_id FROM block_ids WHERE transaction_id = $1", id)
	if err != nil {
		return nil, 0, errors.NewStorageError(stuckFlagBlockListErr, hash.String(), err)
	}

	var blockIDs []uint32

	for rows.Next() {
		var blockID uint32
		if err = rows.Scan(&blockID); err != nil {
			_ = rows.Close()

			return nil, 0, errors.NewStorageError(stuckFlagBlockListErr, hash.String(), err)
		}

		blockIDs = append(blockIDs, blockID)
	}

	if err = rows.Close(); err != nil {
		return nil, 0, errors.NewStorageError(stuckFlagBlockListErr, hash.String(), err)
	}

	if err = rows.Err(); err != nil {
		return nil, 0, errors.NewStorageError(stuckFlagBlockListErr, hash.String(), err)
	}

	state := &utxo.StuckFlagState{
		TxHash:       hash,
		Records:      []utxo.StuckFlagRecord{{Index: 0, Locked: locked}},
		BlockIDs:     blockIDs,
		LanePosition: lane.None,
		// A lock a conflict resolution owns (SetConflictLocks) may still be guarding its work. The
		// store's other writers of locked clear the owner, so an owner means the lock is the resolution's.
		ConflictLockHeld: conflictOwned,
	}

	if position.Valid {
		state.LanePosition = lane.FromSigned(position.Int64)
	}

	return state, id, nil
}
