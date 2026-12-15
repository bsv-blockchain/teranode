package aerospike

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
)

// SpendAndCreate implements utxo.Store. It delegates to the shared sequential
// implementation; an atomic Aerospike-native implementation is a followup.
func (s *Store) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	createFirst := s.SupportsCreateFirst() && s.settings.UtxoStore.UseCreateFirstOrder
	return utxo.SequentialSpendAndCreate(ctx, s.logger, s, tx, blockHeight, createFirst, opts...)
}

// CreateFirstOrder implements utxo.createFirstOrderStore: it reports whether this store's
// combined calls run create-first, so a list knows that a transaction with no parent in it is
// written before its inputs are spent and so carries no copy of its parents' lane positions.
func (s *Store) CreateFirstOrder() bool {
	return s.SupportsCreateFirst() && s.settings != nil && s.settings.UtxoStore.UseCreateFirstOrder
}

// SpendAndCreateMulti implements utxo.Store through the shared
// DefaultSpendAndCreateMulti, writing each dependency level's transactions
// concurrently, as wide as subtree validation writes a level today. A
// WithBelowCheckpoint list goes in two waves, as wide as quick validation's
// create and spend phases were; see utxo.DefaultSpendAndCreateMulti.
func (s *Store) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	return utxo.DefaultSpendAndCreateMulti(ctx, s, utxo.SpendAndCreateMultiWidthsFor(s.settings), txs, blockHeight, opts...)
}

// SpendRollbackTimeout bounds the rollback utxo.SequentialSpendAndCreate runs
// after a failed create: utxostore_spendRollbackTimeout, the bound this store's
// own partial-spend rollback uses. Zero leaves the shared default in force.
func (s *Store) SpendRollbackTimeout() time.Duration {
	if s.settings == nil {
		return 0
	}

	return s.settings.UtxoStore.SpendRollbackTimeout
}

// SpendWaitTimeout is the longest one spend may run, utxostore_spendWaitTimeout. A create-first
// rollback waits that long for the spenders of its attempt. Zero leaves the shared default in force.
func (s *Store) SpendWaitTimeout() time.Duration {
	if s.settings == nil {
		return 0
	}

	return s.settings.UtxoStore.SpendWaitTimeout
}
