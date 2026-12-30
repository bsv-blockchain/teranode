package packedsql

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/jackc/pgx/v5"
)

// SpendAndCreate spends the inputs and writes the record in one database transaction. A refused
// spend or a failed create leaves nothing behind. When the record already exists, the spends stay
// and the call reports ErrTxExists.
func (s *Store) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	options, err := utxo.ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	var spends []*utxo.Spend

	if !options.CreateOnly {
		if options.IgnoreFlags.SkipUTXOHashCheck {
			spends, err = utxo.GetSpendsOutpointOnly(tx)
		} else {
			spends, err = utxo.GetSpends(tx)
		}

		if err != nil {
			return nil, nil, err
		}
	}

	var (
		md           *meta.Data
		existsErr    error
		createFailed bool
	)

	err = s.inTx(ctx, "SpendAndCreate", func(dbTx pgx.Tx) error {
		md, existsErr, createFailed = nil, nil, false

		var spendErr error

		if existsErr, spendErr = s.spendInputs(ctx, dbTx, tx, spends, blockHeight, options); spendErr != nil {
			return spendErr
		}

		if existsErr != nil || options.SpendOnly {
			return nil
		}

		rows, built, createErr := s.buildTxRows(tx, blockHeight, options)
		if createErr == nil {
			createErr = s.insertTxRowsOn(ctx, dbTx, rows)
		}

		if errors.Is(createErr, errors.ErrTxExists) {
			existsErr = createErr
			return nil
		}

		if createErr != nil {
			createFailed = true
			return createErr
		}

		md = built

		return nil
	})

	switch {
	case createFailed:
		return nil, nil, err
	case err != nil:
		return nil, spends, err
	case existsErr != nil:
		return nil, spends, existsErr
	}

	return md, spends, nil
}

// spendInputs spends the inputs. existsErr is set when the record exists and every input that could
// not be spent names a parent with no record: the call then answers ErrTxExists, and the other
// spends stay, as for any record that exists.
func (s *Store) spendInputs(ctx context.Context, dbTx pgx.Tx, tx *bt.Tx, spends []*utxo.Spend, blockHeight uint32, options *utxo.CreateOptions) (existsErr, err error) {
	if len(spends) == 0 {
		return nil, nil
	}

	refused, err := s.spendAll(ctx, dbTx, spends, blockHeight, options.IgnoreFlags)
	if err != nil {
		return nil, err
	}

	if refused == nil {
		return nil, nil
	}

	if options.SpendOnly || !s.onlyMissingParents(spends) {
		return nil, refused
	}

	exists, err := s.recordExists(ctx, dbTx, recordHash(tx, options))
	if err != nil {
		return nil, err
	}

	if !exists {
		return nil, refused
	}

	for _, sp := range spends {
		sp.Err = nil
	}

	return errors.NewTxExistsError("packedsql: transaction %s already exists", recordHash(tx, options)), nil
}

// SpendAndCreateMulti writes each dependency level of the list concurrently through the atomic
// SpendAndCreate, as the shared DefaultSpendAndCreateMulti does for every store without a
// faster implementation.
func (s *Store) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	return utxo.DefaultSpendAndCreateMulti(ctx, s, utxo.SpendAndCreateMultiWidthsFor(s.settings), txs, blockHeight, opts...)
}

// onlyMissingParents reports whether every failed spend failed because its parent has no
// record, and at least one did.
func (s *Store) onlyMissingParents(spends []*utxo.Spend) bool {
	failed := false

	for _, sp := range spends {
		if sp.Err == nil {
			continue
		}

		if !errors.Is(sp.Err, errors.ErrTxNotFound) {
			return false
		}

		failed = true
	}

	return failed
}

// recordExists reports whether the transaction already has a record. It is no proof that the spends
// of the transaction were made: a create-only call writes a record and spends nothing.
func (s *Store) recordExists(ctx context.Context, q pgxQuerier, hash *chainhash.Hash) (bool, error) {
	var exists bool

	if err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM packed_txs WHERE hash = $1)`, hash[:]).Scan(&exists); err != nil {
		return false, errors.NewStorageError("packedsql: failed to look for a record of %s", hash, err)
	}

	return exists, nil
}
