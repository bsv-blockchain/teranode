package utxoset

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/jackc/pgx/v5"
)

// The store side of utxo.CheckAndClearStuckFlags (stores/utxo/stuck_flags.go). utxoset writes a
// transaction in one database transaction, so it has no creating flag and no pages: the only stuck
// flag is locked, which SetLocked keeps on the transaction's identity, containment and UTXO rows
// together.
//
// The clear reads the record through Get first, on a connection of its own that it gives back. Then,
// in one database transaction, it takes those rows' write locks in SetLocked's order, reading each
// row's flags as it locks it, judges, and runs SetLocked(false)'s statements. A lock written by
// another writer either committed before the row locks, so the flags show it and the judgement made
// after them sees the chain as that writer left it, or waits for the clear and lands after it. Get is
// not called while the transaction holds its connection, so one clear never needs two connections.

// Row locks, in SetLocked's order: identity, then containment, then UTXO. Each returns the row's flags.
const (
	stuckFlagLockIdentSQL = `SELECT flags FROM tx_ident WHERE leaf = $1::smallint AND txid = $2::bytea FOR NO KEY UPDATE`
	stuckFlagLockMinedSQL = `SELECT flags FROM tx_mined WHERE txid = $1::bytea AND mined_height >= $2::int FOR NO KEY UPDATE`
	stuckFlagLockUtxoSQL  = `SELECT flags FROM utxo WHERE leaf = $1::smallint AND ukey >= $2::uuid AND ukey <= $3::uuid AND txid = $4::bytea FOR NO KEY UPDATE`
)

// ReadStuckFlags implements utxo.StuckFlagClearer.
func (s *Store) ReadStuckFlags(ctx context.Context, hash chainhash.Hash) (*utxo.StuckFlagState, error) {
	return s.readStuckFlags(ctx, hash)
}

// ClearStuckFlags implements utxo.StuckFlagClearer.
func (s *Store) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	var (
		state   *utxo.StuckFlagState
		cleared []utxo.StuckFlagRecord
	)

	err := withDeadlockRetry(ctx, "clear_stuck_flags", func() error {
		var err error

		state, cleared, err = s.clearStuckFlagsOnce(ctx, hash, decide)

		return err
	})

	return state, cleared, err
}

// clearStuckFlagsOnce is one attempt of ClearStuckFlags, in one database transaction.
func (s *Store) clearStuckFlagsOnce(ctx context.Context, hash chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	// The block list and lane position from before the locks. The judge asks the chain or the lane
	// index after them, so a block that left the main chain since this read is still seen as gone.
	state, err := s.readStuckFlags(ctx, hash)
	if err != nil {
		return nil, nil, err
	}

	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, errors.NewStorageError("[utxoset][StuckFlags][%s] begin", hash.String(), err)
	}

	defer func() {
		_ = dbTx.Rollback(ctx)
	}()

	// The lock as the rows hold it now: a SetLocked that committed before the locks is seen, and one
	// that has not started waits for this transaction.
	locked, err := lockStuckFlagRows(ctx, dbTx, hash, s.lookupFloor())
	if err != nil {
		return nil, nil, err
	}

	state.Records[0].Locked = locked

	if err = decide(ctx, state); err != nil {
		return state, nil, err
	}

	if !state.Stuck() {
		return state, nil, nil
	}

	if err = s.setLockedIn(ctx, dbTx, []chainhash.Hash{hash}, false); err != nil {
		return state, nil, err
	}

	if err = dbTx.Commit(ctx); err != nil {
		return state, nil, errors.NewStorageError("[utxoset][StuckFlags][%s] commit", hash.String(), err)
	}

	return state, []utxo.StuckFlagRecord{state.Records[0]}, nil
}

// lockStuckFlagRows takes the write locks of every row of hash that SetLocked changes, and reports
// whether any of them carries the lock.
func lockStuckFlagRows(ctx context.Context, dbTx pgx.Tx, hash chainhash.Hash, floor int32) (bool, error) {
	leaf := LeafFor(hash[:])
	lo, hi := Pack(hash[:], 0), Pack(hash[:], ^uint32(0))

	batch := &pgx.Batch{}
	batch.Queue(stuckFlagLockIdentSQL, leaf, hash[:])
	batch.Queue(stuckFlagLockMinedSQL, hash[:], floor)
	batch.Queue(stuckFlagLockUtxoSQL, leaf, lo, hi, hash[:])

	results := dbTx.SendBatch(ctx, batch)
	locked := false

	for range 3 {
		rows, err := results.Query()
		if err == nil {
			for rows.Next() {
				var flags int16
				if err = rows.Scan(&flags); err != nil {
					break
				}

				locked = locked || flags&FlagLocked != 0
			}

			rows.Close()

			if err == nil {
				err = rows.Err()
			}
		}

		if err != nil {
			_ = results.Close()

			return false, errors.NewStorageError("[utxoset][StuckFlags][%s] locking the rows", hash.String(), err)
		}
	}

	if err := results.Close(); err != nil {
		return false, errors.NewStorageError("[utxoset][StuckFlags][%s] locking the rows", hash.String(), err)
	}

	return locked, nil
}

// readStuckFlags reads the transaction's lock, mined block list and lane position through Get, which
// knows where each lives.
func (s *Store) readStuckFlags(ctx context.Context, hash chainhash.Hash) (*utxo.StuckFlagState, error) {
	data, err := s.Get(ctx, &hash, fields.LanePosition)
	if err != nil {
		return nil, err
	}

	return &utxo.StuckFlagState{
		TxHash:       hash,
		Records:      []utxo.StuckFlagRecord{{Index: 0, Locked: data.Locked}},
		BlockIDs:     data.BlockIDs,
		LanePosition: data.LanePosition,
	}, nil
}
