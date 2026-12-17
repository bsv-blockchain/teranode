package tests

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/stretchr/testify/require"
)

// DeleteCompleteAndUnspendContract is the shed unwind's store call on a real store. A created record
// goes with its spends, a spend-only unwind frees its inputs, and a spend-only unwind that finds a
// record it did not create changes nothing. After an unwind the transaction is accepted again.
func DeleteCompleteAndUnspendContract(t *testing.T, db utxostore.Store) {
	ctx := context.Background()

	cases := []struct {
		name      string
		seed      byte
		spendOnly bool
		created   bool
		want      utxostore.UnwindOutcome // zero when the unwind succeeds
	}{
		{name: "created", seed: 0x80, created: true},
		{name: "spend-only", seed: 0x81, spendOnly: true},
		{name: "spend-only with a record it did not create", seed: 0x82, want: utxostore.UnwindUnownedRecord},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := BuildMultiWorkload(t, tc.seed, 1, 1)
			w.StoreRoots(t, db, 900)
			tx := w.Txs[0]

			var opts []utxostore.CreateOption
			if tc.spendOnly {
				opts = append(opts, utxostore.WithSpendOnly())
			}

			_, spends, err := db.SpendAndCreate(ctx, tx, 901, opts...)
			require.NoError(t, err)

			err = db.DeleteCompleteAndUnspend(ctx, tx.TxIDChainHash(), spends, tc.created)

			if tc.want != 0 {
				var unwind *utxostore.UnwindError
				require.True(t, errors.As(err, &unwind), "%v", err)
				require.Equal(t, tc.want, unwind.Outcome)

				_, err = db.Get(ctx, tx.TxIDChainHash(), fields.Fee)
				require.NoError(t, err, "the record stays")

				for _, sp := range spends {
					got, err := db.GetSpend(ctx, sp)
					require.NoError(t, err)
					require.NotNil(t, got.SpendingData, "the input stays spent")
					require.Equal(t, *tx.TxIDChainHash(), *got.SpendingData.TxID, "by the transaction")
				}

				return
			}

			require.NoError(t, err)

			_, err = db.Get(ctx, tx.TxIDChainHash(), fields.Fee)
			require.True(t, errors.Is(err, errors.ErrTxNotFound), "%v", err)

			for _, sp := range spends {
				got, err := db.GetSpend(ctx, sp)
				require.NoError(t, err)
				require.Nil(t, got.SpendingData, "the input is free")
			}

			_, _, err = db.SpendAndCreate(ctx, tx, 902)
			require.NoError(t, err, "the inputs are free and the transaction is accepted again")
		})
	}
}
