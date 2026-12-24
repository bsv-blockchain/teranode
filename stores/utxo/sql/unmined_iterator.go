package sql

import (
	"context"
	"database/sql"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model/time"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

const errFailedCloseIterator = "failed to close iterator: %v"

// unminedTxIterator implements utxo.UnminedTxIterator for SQL
type unminedTxIterator struct {
	store *Store
	err   error
	done  bool
	rows  *sql.Rows
}

func newUnminedTxIterator(store *Store) (*unminedTxIterator, error) {
	it := &unminedTxIterator{
		store: store,
	}

	q := `
		SELECT
		 t.id
		,t.hash
		,t.fee
		,t.size_in_bytes
		,t.inserted_at
		,t.locked
		,t.coinbase
		,t.unmined_since
		FROM transactions t
		WHERE t.unmined_since IS NOT NULL
		  AND t.conflicting = false
		ORDER BY t.id ASC
	`

	rows, err := store.db.Query(q) //nolint:rowserrcheck // readOne checks it.rows.Err
	if err != nil {
		return nil, err
	}

	it.rows = rows

	return it, nil
}

func (it *unminedTxIterator) Next(ctx context.Context) (_ []*utxo.UnminedTransaction, err error) {
	defer wrapDriverFault(&err)

	if it.done || it.err != nil || it.rows == nil {
		return nil, it.err
	}

	// Read a batch of transactions (up to 16K to match Aerospike iterator batch size)
	const batchSize = 1024
	batch := make([]*utxo.UnminedTransaction, 0, batchSize)

	for i := 0; i < batchSize; i++ {
		tx, err := it.readOne(ctx)
		if err != nil {
			return nil, err
		}
		if tx == nil {
			break
		}
		batch = append(batch, tx)
	}

	if len(batch) == 0 {
		return nil, nil
	}

	return batch, nil
}

func (it *unminedTxIterator) readOne(ctx context.Context) (*utxo.UnminedTransaction, error) {
	if it.done || it.err != nil || it.rows == nil {
		return nil, it.err
	}

	more := it.rows.Next()
	if !more {
		// Next also returns false when the fetch fails; that is a fault, not the end of the rows.
		rowsErr := it.rows.Err()

		if err := it.Close(); err != nil {
			it.store.logger.Warnf(errFailedCloseIterator, err)
		}

		if rowsErr != nil {
			it.err = rowsErr

			return nil, it.err
		}

		return nil, nil
	}

	var (
		id           uint64
		txID         *chainhash.Hash
		fee          uint64
		sizeInBytes  uint64
		insertedAt   time.CustomTime
		locked       bool
		isCoinbase   bool
		unminedSince uint32
	)

	if err := it.rows.Scan(&id, &txID, &fee, &sizeInBytes, &insertedAt, &locked, &isCoinbase, &unminedSince); err != nil {
		if err := it.Close(); err != nil {
			it.store.logger.Warnf(errFailedCloseIterator, err)
		}

		it.err = err

		return nil, it.err
	}

	// Outpoint columns only. Everything this iterator produces from the inputs is
	// subtree.NewTxInpointsFromInputs below, which reads each input's parent hash
	// and vout; the returned UnminedTransaction carries no transaction body. The
	// extended and unlocking columns were being read and discarded once per
	// unmined transaction, on the path block assembly walks at every restart.
	q2 := inputsQuerySQL(inputsQueryOutpoints, "transaction_id = $1")

	rows, err := it.store.db.QueryContext(ctx, q2, id)
	if err != nil {
		if err := it.Close(); err != nil {
			it.store.logger.Warnf(errFailedCloseIterator, err)
		}

		it.err = err

		return nil, it.err
	}

	defer rows.Close()

	if isCoinbase {
		// skip coinbase transactions
		return &utxo.UnminedTransaction{
			Skip: true,
		}, nil
	}

	tx := bt.Tx{}

	// Built once per transaction rather than once per input row: this runs for
	// every input of every unmined transaction at each block assembly restart.
	var scanRow inputScanRow

	scanTargets := scanRow.scanTargets(inputsQueryOutpoints)

	for rows.Next() {
		if err = rows.Scan(scanTargets...); err != nil {
			if closeErr := it.Close(); closeErr != nil {
				it.store.logger.Warnf(errFailedCloseIterator, closeErr)
			}

			it.err = err

			return nil, it.err
		}

		input, inputErr := scanRow.toInput(inputsQueryOutpoints)
		if inputErr != nil {
			if closeErr := it.Close(); closeErr != nil {
				it.store.logger.Warnf(errFailedCloseIterator, closeErr)
			}

			it.err = inputErr

			return nil, it.err
		}

		tx.Inputs = append(tx.Inputs, input)
	}

	// A truncated read here hands block assembly a transaction with fewer parents
	// than it really has, which is a silent wrong answer rather than a failure.
	if err = rows.Err(); err != nil {
		if err2 := it.Close(); err2 != nil {
			it.store.logger.Warnf(errFailedCloseIterator, err2)
		}

		it.err = err

		return nil, it.err
	}

	txInpoints, err := subtree.NewTxInpointsFromInputs(tx.Inputs)
	if err != nil {
		if closeErr := it.Close(); closeErr != nil {
			it.store.logger.Warnf(errFailedCloseIterator, closeErr)
		}

		it.err = errors.NewProcessingError("failed to create tx inpoints from inputs", err)

		return nil, it.err
	}

	blockIds := make([]uint32, 0, 2)

	q3 := `
			SELECT
			    block_id
			FROM block_ids
			WHERE transaction_id = $1
			ORDER BY block_id
		`

	rows2, err := it.store.db.QueryContext(ctx, q3, id)
	if err != nil {
		if err := it.Close(); err != nil {
			it.store.logger.Warnf(errFailedCloseIterator, err)
		}

		it.err = err

		return nil, it.err
	}

	defer rows2.Close()

	for rows2.Next() {
		var blockId uint32

		if err = rows2.Scan(&blockId); err != nil {
			if closeErr := it.Close(); closeErr != nil {
				it.store.logger.Warnf(errFailedCloseIterator, closeErr)
			}

			it.err = err

			return nil, it.err
		}

		blockIds = append(blockIds, blockId)
	}

	if err = rows2.Err(); err != nil {
		if closeErr := it.Close(); closeErr != nil {
			it.store.logger.Warnf(errFailedCloseIterator, closeErr)
		}

		it.err = err

		return nil, it.err
	}

	return &utxo.UnminedTransaction{
		Node: &subtree.Node{
			Hash:        *txID,
			Fee:         fee,
			SizeInBytes: sizeInBytes,
		},
		TxInpoints:   &txInpoints,
		CreatedAt:    int(insertedAt.UnixMilli()),
		Locked:       locked,
		BlockIDs:     blockIds,
		UnminedSince: int(unminedSince),
	}, nil
}

func (it *unminedTxIterator) Err() (err error) {
	defer wrapDriverFault(&err)

	return it.err
}

func (it *unminedTxIterator) Close() error {
	it.done = true

	return it.rows.Close()
}

func (s *Store) GetUnminedTxIterator() (_ utxo.UnminedTxIterator, err error) {
	defer wrapDriverFault(&err)

	return newUnminedTxIterator(s)
}

// ScanUnminedRecords streams every record with an unmined stamp, including conflicting and
// coinbase records. It reads only the hash, stamp, lock and block IDs for an inventory, without
// loading inputs or applying block assembly's eligibility filters.
// Its driver faults are wrapped where they occur, not at the exit, so emit's error reaches the
// caller as emit returned it.
func (s *Store) ScanUnminedRecords(ctx context.Context, emit func(*utxo.UnminedTransaction) error) error {
	rows, err := s.db.QueryContext(ctx, `
		SELECT t.id, t.hash, t.unmined_since, t.locked, b.block_id
		FROM transactions t
		LEFT JOIN block_ids b ON b.transaction_id = t.id
		WHERE t.unmined_since IS NOT NULL
		ORDER BY t.id, b.block_id
	`)
	if err != nil {
		return errors.NewStorageError("failed to query unmined records", err)
	}

	defer rows.Close()

	var lastID uint64
	var record *utxo.UnminedTransaction

	for rows.Next() {
		var (
			id           uint64
			hash         *chainhash.Hash
			unminedSince int
			locked       bool
			blockID      sql.NullInt64
		)

		if err = rows.Scan(&id, &hash, &unminedSince, &locked, &blockID); err != nil {
			return errors.NewStorageError("failed to read an unmined record", err)
		}

		if record == nil || id != lastID {
			if record != nil {
				if err = emit(record); err != nil {
					return err
				}
			}

			record = &utxo.UnminedTransaction{
				Node:         &subtree.Node{Hash: *hash},
				UnminedSince: unminedSince,
				Locked:       locked,
			}
			lastID = id
		}

		if blockID.Valid {
			record.BlockIDs = append(record.BlockIDs, uint32(blockID.Int64))
		}
	}

	if err = rows.Err(); err != nil {
		return errors.NewStorageError("failed to scan unmined records", err)
	}

	if record != nil {
		return emit(record)
	}

	return nil
}

// ScanInconsistentUnminedTxs is a no-op for SQL — the SQL store always uses
// index-based queries, so there's no fullScan inconsistency to fix.
func (s *Store) ScanInconsistentUnminedTxs() (utxo.ConsistencyScanIterator, error) {
	return nil, nil
}

func (s *Store) GetPrunableUnminedTxIterator(cutoffBlockHeight uint32) (_ utxo.UnminedTxIterator, err error) {
	defer wrapDriverFault(&err)

	return newPrunableUnminedTxIterator(s, cutoffBlockHeight)
}

func newPrunableUnminedTxIterator(store *Store, cutoffBlockHeight uint32) (*unminedTxIterator, error) {
	it := &unminedTxIterator{
		store: store,
	}

	q := `
		SELECT
		 t.id
		,t.hash
		,t.fee
		,t.size_in_bytes
		,t.inserted_at
		,t.locked
		,t.coinbase
		,t.unmined_since
		FROM transactions t
		WHERE t.unmined_since IS NOT NULL
		  AND t.unmined_since <= $1
		  AND t.conflicting = false
		ORDER BY t.id ASC
	`

	rows, err := store.db.Query(q, cutoffBlockHeight) //nolint:rowserrcheck // readOne checks it.rows.Err
	if err != nil {
		return nil, err
	}

	it.rows = rows

	return it, nil
}
