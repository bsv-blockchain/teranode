package packedsql

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
)

// createTx stores tx without spending its inputs.
func createTx(ctx context.Context, store *Store, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	md, _, err := store.SpendAndCreate(ctx, tx, blockHeight, append(opts, utxo.WithCreateOnly())...)

	return md, err
}

// spendTx spends the inputs of tx without storing it.
func spendTx(ctx context.Context, store *Store, tx *bt.Tx, blockHeight uint32, ignoreFlags ...utxo.IgnoreFlags) ([]*utxo.Spend, error) {
	opts := []utxo.CreateOption{utxo.WithSpendOnly()}

	for _, ig := range ignoreFlags {
		opts = append(opts, func(o *utxo.CreateOptions) { o.IgnoreFlags = ig })
	}

	_, spends, err := store.SpendAndCreate(ctx, tx, blockHeight, opts...)

	return spends, err
}
