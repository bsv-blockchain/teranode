package utxoset

import (
	"context"
	"slices"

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
// The clear reads the record through Get first, on a connection of its own that it gives back, and
// stops there when no row is locked. Otherwise, in one database transaction, it takes those rows' write locks in SetLocked's order, reading each
// row's flags as it locks it, judges, and runs SetLocked(false)'s statements. A lock written by
// another writer either committed before the row locks, so the flags show it and the judgement made
// after them sees the chain as that writer left it, or waits for the clear and lands after it. Get is
// not called while the transaction holds its connection, so one clear never needs two connections.
// The rows' versions are read before Get and again under the locks; a difference means the record
// Get read may not be the one locked, and the clear reads and judges again.

// Row locks, in SetLocked's order: identity, then containment (tx_below at lanes, then tx_mined), then UTXO. Each returns the row's flags
// and its version, the xmin of the transaction that wrote it, which a row lock does not change.
const (
	stuckFlagLockIdentSQL = `SELECT flags, xmin::text FROM tx_ident WHERE leaf = $1::smallint AND txid = $2::bytea FOR NO KEY UPDATE`
	stuckFlagLockMinedSQL = `SELECT flags, xmin::text FROM tx_mined WHERE txid = $1::bytea AND mined_height >= $2::int FOR NO KEY UPDATE`
	stuckFlagLockBelowSQL = `SELECT flags, xmin::text FROM tx_below WHERE txid = $1::bytea FOR NO KEY UPDATE`
	stuckFlagLockUtxoSQL  = `SELECT flags, xmin::text FROM utxo WHERE leaf = $1::smallint AND ukey >= $2::uuid AND ukey <= $3::uuid AND txid = $4::bytea FOR NO KEY UPDATE`
)

// stuckFlagVersionsSQL reads the versions of the rows the locks take, and whether any of them is
// locked, without locking them.
const stuckFlagVersionsSQL = `
SELECT ARRAY(
    SELECT xmin::text FROM tx_ident WHERE leaf = $1::smallint AND txid = $2::bytea
    UNION ALL
    SELECT xmin::text FROM tx_mined WHERE txid = $2::bytea AND mined_height >= $3::int
    UNION ALL
    SELECT xmin::text FROM utxo WHERE leaf = $1::smallint AND ukey >= $4::uuid AND ukey <= $5::uuid AND txid = $2::bytea
), EXISTS (
    SELECT 1 FROM tx_ident WHERE leaf = $1::smallint AND txid = $2::bytea AND flags & $6::smallint <> 0
    UNION ALL
    SELECT 1 FROM tx_mined WHERE txid = $2::bytea AND mined_height >= $3::int AND flags & $6::smallint <> 0
    UNION ALL
    SELECT 1 FROM utxo WHERE leaf = $1::smallint AND ukey >= $4::uuid AND ukey <= $5::uuid AND txid = $2::bytea AND flags & $6::smallint <> 0
)`

// stuckFlagVersionsBelowSQL is stuckFlagVersionsSQL at lanes, where tx_below holds rows too.
var stuckFlagVersionsBelowSQL = laneStatement(stuckFlagVersionsSQL,
	"    SELECT xmin::text FROM tx_mined WHERE txid = $2::bytea AND mined_height >= $3::int\n",
	"    SELECT xmin::text FROM tx_mined WHERE txid = $2::bytea AND mined_height >= $3::int\n    UNION ALL\n    SELECT xmin::text FROM tx_below WHERE txid = $2::bytea\n",
	"    SELECT 1 FROM tx_mined WHERE txid = $2::bytea AND mined_height >= $3::int AND flags & $6::smallint <> 0\n",
	"    SELECT 1 FROM tx_mined WHERE txid = $2::bytea AND mined_height >= $3::int AND flags & $6::smallint <> 0\n    UNION ALL\n    SELECT 1 FROM tx_below WHERE txid = $2::bytea AND flags & $6::smallint <> 0\n",
)

// ReadStuckFlags implements utxo.StuckFlagClearer. The lock is read from every row SetLocked writes,
// as the clear reads it, so a lock left on the UTXO rows alone is reported.
func (s *Store) ReadStuckFlags(ctx context.Context, hash chainhash.Hash) (*utxo.StuckFlagState, error) {
	_, anyLocked, err := s.readStuckFlagVersions(ctx, hash, s.lookupFloor())
	if err != nil {
		return nil, err
	}

	state, err := s.readStuckFlags(ctx, hash)
	if err != nil {
		return nil, err
	}

	state.Records[0].Locked = state.Records[0].Locked || anyLocked

	return state, nil
}

// readStuckFlagVersions reads the versions of the transaction's rows and whether any of them is locked.
func (s *Store) readStuckFlagVersions(ctx context.Context, hash chainhash.Hash, floor int32) ([]string, bool, error) {
	leaf := LeafFor(hash[:])
	lo, hi := Pack(hash[:], 0), Pack(hash[:], ^uint32(0))

	var (
		versions  []string
		anyLocked bool
	)

	stmt := stuckFlagVersionsSQL
	if s.stopsMinedWrites() {
		stmt = stuckFlagVersionsBelowSQL
	}

	if err := s.pool.QueryRow(ctx, inline(stmt, lit{1, int64(leaf)}, lit{3, int64(floor)}), hash[:], lo, hi, FlagLocked).Scan(&versions, &anyLocked); err != nil {
		return nil, false, errors.NewStorageError("[utxoset][StuckFlags][%s] reading the row versions", hash.String(), err)
	}

	return versions, anyLocked, nil
}

// ClearStuckFlags implements utxo.StuckFlagClearer.
func (s *Store) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	var (
		state   *utxo.StuckFlagState
		cleared []utxo.StuckFlagRecord
	)

	err := withClosedPartitionRetry(ctx, func() error {
		return withDeadlockRetry(ctx, "clear_stuck_flags", func() error {
			var err error

			state, cleared, err = s.clearStuckFlagsOnce(ctx, hash, decide)

			return err
		})
	})

	return state, cleared, err
}

// clearStuckFlagsOnce is one attempt of ClearStuckFlags, in one database transaction.
func (s *Store) clearStuckFlagsOnce(ctx context.Context, hash chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	// The rows' versions, then the block list and lane position, all before the locks. The judge asks
	// the chain or the lane index after them, so a block that left the main chain since this read is
	// still seen as gone.
	floor := s.lookupFloor()

	versions, anyLocked, err := s.readStuckFlagVersions(ctx, hash, floor)
	if err != nil {
		return nil, nil, err
	}

	state, err := s.readStuckFlags(ctx, hash)
	if err != nil {
		return nil, nil, err
	}

	if s.stuckFlagReadHook != nil {
		s.stuckFlagReadHook()
	}

	// No row locked at those reads: no transaction and no row locks. A lock written since is new and
	// is left alone.
	if !anyLocked && !state.Stuck() {
		return state, nil, decide(ctx, state)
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
	rows, err := lockStuckFlagRows(ctx, dbTx, hash, floor, s.stopsMinedWrites())
	if err != nil {
		return nil, nil, err
	}

	// A row written since the versions were read, a transaction deleted and created again among them,
	// may make the block list read belong to another record: read and judge again.
	if !slices.Equal(sortedVersions(versions), sortedVersions(rows.versions)) {
		return state, nil, &utxo.StuckFlagsChangedError{TxHash: hash}
	}

	state.Records[0].Locked = rows.locked

	if err = decide(ctx, state); err != nil {
		return state, nil, err
	}

	if !state.Stuck() {
		return state, nil, nil
	}

	// The floor the rows were read and locked at: the judge may move the store's height (the CLI gives
	// it the chain tip), and a containment row between the two floors was neither checked nor locked.
	if err = s.setLockedInFloor(ctx, dbTx, []chainhash.Hash{hash}, false, floor); err != nil {
		return state, nil, err
	}

	if err = dbTx.Commit(ctx); err != nil {
		return state, nil, errors.NewStorageError("[utxoset][StuckFlags][%s] commit", hash.String(), err)
	}

	return state, []utxo.StuckFlagRecord{state.Records[0]}, nil
}

// stuckFlagRows is what lockStuckFlagRows reads from the rows it locks: whether any carries the lock,
// and every row's version.
type stuckFlagRows struct {
	locked   bool
	versions []string
}

// sortedVersions returns a sorted copy of versions.
func sortedVersions(versions []string) []string {
	sorted := slices.Clone(versions)
	slices.Sort(sorted)

	return sorted
}

// lockStuckFlagRows takes the write locks of every row of hash that SetLocked changes, the
// tx_below ones too when below is set.
func lockStuckFlagRows(ctx context.Context, dbTx pgx.Tx, hash chainhash.Hash, floor int32, below bool) (stuckFlagRows, error) {
	leaf := LeafFor(hash[:])
	lo, hi := Pack(hash[:], 0), Pack(hash[:], ^uint32(0))

	batch := &pgx.Batch{}
	batch.Queue(inline(stuckFlagLockIdentSQL, lit{1, int64(leaf)}), hash[:])
	if below {
		batch.Queue(stuckFlagLockBelowSQL, hash[:])
	}

	batch.Queue(inline(stuckFlagLockMinedSQL, lit{2, int64(floor)}), hash[:])
	batch.Queue(inline(stuckFlagLockUtxoSQL, lit{1, int64(leaf)}), lo, hi, hash[:])

	results := dbTx.SendBatch(ctx, batch)

	var got stuckFlagRows

	for range batch.Len() {
		rows, err := results.Query()
		if err == nil {
			for rows.Next() {
				var (
					flags   int16
					version string
				)

				if err = rows.Scan(&flags, &version); err != nil {
					break
				}

				got.locked = got.locked || flags&FlagLocked != 0
				got.versions = append(got.versions, version)
			}

			rows.Close()

			if err == nil {
				err = rows.Err()
			}
		}

		if err != nil {
			_ = results.Close()

			return stuckFlagRows{}, errors.NewStorageError("[utxoset][StuckFlags][%s] locking the rows", hash.String(), err)
		}
	}

	if err := results.Close(); err != nil {
		return stuckFlagRows{}, errors.NewStorageError("[utxoset][StuckFlags][%s] locking the rows", hash.String(), err)
	}

	return got, nil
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
