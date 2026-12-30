package packedsql

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

// SpendAndCreate writes the spends and the record in one database transaction, so this store has
// no tentative state: a record is final when it can be read, and it needs no create-first order.
// The answers below are the ones the utxo.Store contract gives for such a store.

// SupportsCreateFirst reports false: the store ignores CreateOptions.Creating.
func (s *Store) SupportsCreateFirst() bool {
	return false
}

// FinalizeTransaction is a no-op: no record is ever tentative.
func (s *Store) FinalizeTransaction(_ context.Context, _ *bt.Tx, _, _ []byte) error {
	return nil
}

// QueryStaleCreatingTxs returns nothing: no record is ever tentative.
func (s *Store) QueryStaleCreatingTxs(_ context.Context, _ uint32, _ int) ([]chainhash.Hash, error) {
	return nil, nil
}

// QueryCreatingTxsInRange returns nothing: no record is ever tentative.
func (s *Store) QueryCreatingTxsInRange(_ context.Context, _, _ uint32) ([]utxo.CreatingTx, error) {
	return nil, nil
}

// BeginCreateFirstRollback reports false and writes nothing: every record is final.
func (s *Store) BeginCreateFirstRollback(_ context.Context, _ *chainhash.Hash, _ []byte) (bool, error) {
	return false, nil
}

// EndCreateFirstRollback is DeleteComplete. BeginCreateFirstRollback never marks a record, so
// nothing calls this for one.
func (s *Store) EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, _ []byte) error {
	return s.DeleteComplete(ctx, hash)
}

// TakeRollbackHold reports false and writes nothing: no record is rolling back.
func (s *Store) TakeRollbackHold(_ context.Context, _ *chainhash.Hash, _ []byte) (bool, error) {
	return false, nil
}

// ReleaseRollbackHold does nothing: no hold is ever taken.
func (s *Store) ReleaseRollbackHold(_ context.Context, _ *chainhash.Hash, _ []byte) error {
	return nil
}

// ClearCreateFirstHold reports false and writes nothing: no hold is ever left.
func (s *Store) ClearCreateFirstHold(_ context.Context, _ *chainhash.Hash, _ bool) (bool, error) {
	return false, nil
}

// TakeSpendLease reports false and writes nothing: no spend needs a lease.
func (s *Store) TakeSpendLease(_ context.Context, _ *chainhash.Hash, _ []byte) ([]byte, bool, error) {
	return nil, false, nil
}

// ReleaseSpendLease does nothing: no spend needs a lease.
func (s *Store) ReleaseSpendLease(_ context.Context, _ *chainhash.Hash, _, _ []byte) error {
	return nil
}

// SpendLeasesLive reports false: no spend needs a lease.
func (s *Store) SpendLeasesLive(_ context.Context, _ *chainhash.Hash, _ []byte) (bool, error) {
	return false, nil
}
