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
// together. The clear takes those rows' write locks in SetLocked's order, reads and judges, then
// runs SetLocked(false)'s statements, all in one database transaction, so a lock written by another
// writer either committed before the read, and is judged, or waits for the clear and lands after it.

// Row locks taken before the read, in SetLocked's order: identity, then containment, then UTXO.
const (
	stuckFlagLockIdentSQL = `SELECT 1 FROM tx_ident WHERE leaf = $1::smallint AND txid = $2::bytea FOR NO KEY UPDATE`
	stuckFlagLockMinedSQL = `SELECT 1 FROM tx_mined WHERE txid = $1::bytea AND mined_height >= $2::int FOR NO KEY UPDATE`
	stuckFlagLockUtxoSQL  = `SELECT 1 FROM utxo WHERE leaf = $1::smallint AND ukey >= $2::uuid AND ukey <= $3::uuid AND txid = $4::bytea FOR NO KEY UPDATE`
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
	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, errors.NewStorageError("[utxoset][StuckFlags][%s] begin", hash.String(), err)
	}

	defer func() {
		_ = dbTx.Rollback(ctx)
	}()

	if err = lockStuckFlagRows(ctx, dbTx, hash, s.lookupFloor()); err != nil {
		return nil, nil, err
	}

	// Read after the locks: a SetLocked that committed before them is seen, and one that has not
	// started waits for this transaction.
	state, err := s.readStuckFlags(ctx, hash)
	if err != nil {
		return nil, nil, err
	}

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

// lockStuckFlagRows takes the write locks of every row of hash that SetLocked changes.
func lockStuckFlagRows(ctx context.Context, dbTx pgx.Tx, hash chainhash.Hash, floor int32) error {
	leaf := LeafFor(hash[:])
	lo, hi := Pack(hash[:], 0), Pack(hash[:], ^uint32(0))

	batch := &pgx.Batch{}
	batch.Queue(stuckFlagLockIdentSQL, leaf, hash[:])
	batch.Queue(stuckFlagLockMinedSQL, hash[:], floor)
	batch.Queue(stuckFlagLockUtxoSQL, leaf, lo, hi, hash[:])

	results := dbTx.SendBatch(ctx, batch)

	for range 3 {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()

			return errors.NewStorageError("[utxoset][StuckFlags][%s] locking the rows", hash.String(), err)
		}
	}

	if err := results.Close(); err != nil {
		return errors.NewStorageError("[utxoset][StuckFlags][%s] locking the rows", hash.String(), err)
	}

	return nil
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
