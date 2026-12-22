package tests

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/errors"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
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
				unwind, ok := utxostore.AsUnwindError(err)
				require.True(t, ok, "%v", err)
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

// DeleteCompleteAndUnspendSpentOutput unwinds a created transaction after a child has spent one of
// its outputs. At lanes the store refuses and changes nothing; below lanes the record goes.
// pageSize is the outputs one record holds on a store that paginates, and any number otherwise.
func DeleteCompleteAndUnspendSpentOutput(t *testing.T, db utxostore.Store, atLanes bool, pageSize int) {
	ctx := context.Background()

	cases := []struct {
		name    string
		seed    byte
		outputs int
		vout    int // the output the child spends, -1 for none
	}{
		{name: "nothing spent", seed: 0xb0, outputs: 2, vout: -1},
		{name: "one output of two spent", seed: 0xb1, outputs: 2, vout: 0},
		{name: "every output spent", seed: 0xb2, outputs: 1, vout: 0},
		{name: "a later page output spent", seed: 0xb3, outputs: pageSize + 2, vout: pageSize + 1},
		{name: "several pages and nothing spent", seed: 0xb4, outputs: pageSize + 2, vout: -1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seed := tc.seed
			if atLanes {
				seed += 8 // its own transactions, so both steps can share a store
			}

			w := BuildMultiWorkload(t, seed, 0, 1)
			position := lane.Pack(21, uint64(seed))

			_, _, err := db.SpendAndCreate(ctx, w.Roots[0], 900, utxostore.WithCreateOnly(),
				utxostore.WithLanePosition(lane.Pack(20, uint64(seed))))
			require.NoError(t, err)

			parent := bt.NewTx()
			addMultiInput(t, parent, w.Roots[0], 0)

			for range tc.outputs {
				require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 300))
			}

			_, spends, err := db.SpendAndCreate(ctx, parent, 901, utxostore.WithLanePosition(position))
			require.NoError(t, err)

			var childSpends []*utxostore.Spend

			if tc.vout >= 0 {
				child := spendOneOutput(t, parent, uint32(tc.vout)) //nolint:gosec // a small test index

				_, childSpends, err = db.SpendAndCreate(ctx, child, 902,
					utxostore.WithLanePosition(lane.Pack(22, uint64(seed))))
				require.NoError(t, err)
			}

			err = db.DeleteCompleteAndUnspend(ctx, parent.TxIDChainHash(), spends, true)

			if atLanes && tc.vout >= 0 {
				unwind, ok := utxostore.AsUnwindError(err)
				require.True(t, ok, "%v", err)
				require.Equal(t, utxostore.UnwindDeleteFailed, unwind.Outcome)
				require.ErrorContains(t, err, "spent")

				md, err := db.Get(ctx, parent.TxIDChainHash(), fields.LanePosition)
				require.NoError(t, err, "the record stays")
				require.Equal(t, position, md.LanePosition, "with its position")

				for _, sp := range spends {
					got, err := db.GetSpend(ctx, sp)
					require.NoError(t, err)
					require.NotNil(t, got.SpendingData, "the input stays spent")
					require.Equal(t, *parent.TxIDChainHash(), *got.SpendingData.TxID)
				}

				for _, sp := range childSpends {
					got, err := db.GetSpend(ctx, sp)
					require.NoError(t, err)
					require.NotNil(t, got.SpendingData, "the child's spend stays")
				}

				return
			}

			require.NoError(t, err)

			_, err = db.Get(ctx, parent.TxIDChainHash(), fields.Fee)
			require.True(t, errors.Is(err, errors.ErrTxNotFound), "%v", err)

			for _, sp := range spends {
				got, err := db.GetSpend(ctx, sp)
				require.NoError(t, err)
				require.Nil(t, got.SpendingData, "the input is free")
			}
		})
	}
}
