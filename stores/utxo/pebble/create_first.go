package pebble

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

// SupportsCreateFirst reports false: the Pebble store ignores CreateOptions.Creating,
// so SpendAndCreate keeps spend-first order.
func (s *Store) SupportsCreateFirst() bool {
	return false
}

// FinalizeTransaction is a no-op: records are never created in a tentative state.
func (s *Store) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	return nil
}

// QueryStaleCreatingTxs returns nothing: records are never created in a tentative state.
func (s *Store) QueryStaleCreatingTxs(ctx context.Context, unminedSinceBefore uint32, limit int) ([]chainhash.Hash, error) {
	return nil, nil
}

// QueryCreatingTxsInRange returns nothing: records are never created in a tentative state.
func (s *Store) QueryCreatingTxsInRange(ctx context.Context, from, before uint32) ([]utxo.CreatingTx, error) {
	return nil, nil
}

// EndCreateFirstRollback is DeleteComplete here. The store has no tentative state, so
// BeginCreateFirstRollback never marks a record and nothing calls this for one.
func (s *Store) EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	return s.DeleteComplete(ctx, hash)
}

// TakeRollbackHold reports false and writes nothing. The store has no tentative state, so no
// record is rolling back and no hold exists.
func (s *Store) TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}

// ReleaseRollbackHold does nothing. The store has no tentative state, so no hold is taken.
func (s *Store) ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	return nil
}

// ClearCreateFirstHold reports false and writes nothing. The store has no tentative state, so
// it never leaves a hold.
func (s *Store) ClearCreateFirstHold(ctx context.Context, hash *chainhash.Hash, adopt bool) (bool, error) {
	return false, nil
}

// MarkBlockSeen writes nothing and reports nothing missing. This store frees the inputs of a shed
// transaction in a separate step and does not order a delete against a block check.
func (s *Store) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	return make([]bool, len(hashes)), nil
}

// FinishShedRollback does nothing: this store never claims a shed rollback.
func (s *Store) FinishShedRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte, spends []*utxo.Spend) (utxo.ShedRollbackStep, error) {
	return utxo.ShedRollbackBusy, nil
}

// BeginCreateFirstRollback reports false and writes nothing. The store has no tentative
// state, so every record is final and there is nothing to roll back.
func (s *Store) BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}

// TakeSpendLease reports false and writes nothing. The store has no tentative state, so no spend needs a lease.
func (s *Store) TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error) {
	return nil, false, nil
}

// ReleaseSpendLease does nothing. The store has no tentative state, so no spend needs a lease.
func (s *Store) ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error {
	return nil
}

// SpendLeasesLive reports false. The store has no tentative state, so no spend needs a lease.
func (s *Store) SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}
