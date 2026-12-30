package packedsql

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
)

// The store side of utxo.CheckAndClearStuckFlags (stores/utxo/stuck_flags.go). This store writes a
// transaction in one database transaction, so it has no creating flag: the only stuck flag is
// locked, on the master row.

// ReadStuckFlags implements utxo.StuckFlagClearer.
func (s *Store) ReadStuckFlags(ctx context.Context, hash chainhash.Hash) (*utxo.StuckFlagState, error) {
	return readStuckFlags(ctx, s.pool, hash)
}

// ClearStuckFlags implements utxo.StuckFlagClearer. A transaction with nothing stuck takes no lock.
// A stuck one is read and judged again under its row lock, so a lock written by another writer is
// either judged or lands after the clear.
func (s *Store) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	state, err := readStuckFlags(ctx, s.pool, hash)
	if err != nil {
		return nil, nil, err
	}

	if !state.Stuck() {
		return state, nil, decide(ctx, state)
	}

	var cleared []utxo.StuckFlagRecord

	err = s.inTx(ctx, "ClearStuckFlags", func(dbTx pgx.Tx) error {
		cleared = nil

		if err := lockMasters(ctx, dbTx, [][]byte{hash[:]}); err != nil {
			return err
		}

		var err error

		if state, err = readStuckFlags(ctx, dbTx, hash); err != nil {
			return err
		}

		if err = decide(ctx, state); err != nil || !state.Stuck() {
			return err
		}

		if _, err = dbTx.Exec(ctx,
			`UPDATE packed_txs SET flags = flags & ~8, `+s.unlockDAHSQL()+` WHERE hash = ANY($1::bytea[])`,
			[][]byte{hash[:]}, s.unlockDAH()); err != nil {
			return errors.NewStorageError("packedsql: failed to clear the stuck lock of %s", hash, err)
		}

		cleared = []utxo.StuckFlagRecord{state.Records[0]}

		return nil
	})
	if err != nil {
		return state, nil, err
	}

	return state, cleared, nil
}

func readStuckFlags(ctx context.Context, q pgxQuerier, hash chainhash.Hash) (*utxo.StuckFlagState, error) {
	var (
		locked, conflictOwned bool
		blockRefs             []byte
	)

	if err := q.QueryRow(ctx,
		`SELECT (flags & 8) <> 0, conflict_owner IS NOT NULL, block_refs FROM packed_txs WHERE hash = $1`,
		hash[:]).Scan(&locked, &conflictOwned, &blockRefs); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errors.NewTxNotFoundError("packedsql: transaction not found: %s", hash)
		}

		return nil, errors.NewStorageError("packedsql: failed to read the stuck flags of %s", hash, err)
	}

	blockIDs, _, _ := unpackBlockRefs(blockRefs)

	return &utxo.StuckFlagState{
		TxHash:           hash,
		Records:          []utxo.StuckFlagRecord{{Index: 0, Locked: locked}},
		BlockIDs:         blockIDs,
		LanePosition:     lane.None,
		ConflictLockHeld: conflictOwned,
	}, nil
}
