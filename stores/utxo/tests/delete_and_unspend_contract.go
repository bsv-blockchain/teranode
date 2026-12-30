package tests

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/stretchr/testify/require"
)

// UnwindTraits says how a store's DeleteCompleteAndUnspend treats a record the submission created.
type UnwindTraits struct {
	// Refuses: the store leaves a record that is relied on, and answers UnwindRefused.
	Refuses bool
	// LeavesHold: the unwind leaves a hold at the txid in place of the record.
	LeavesHold bool
}

// DeleteCompleteAndUnspendContract is the shed unwind's store call on a real store. A created record
// goes with its spends unless it is relied on, a spend-only unwind frees its inputs, and one that
// finds a record it did not create changes nothing. After an unwind the transaction is accepted again,
// in block context only where the unwind leaves a hold.
func DeleteCompleteAndUnspendContract(t *testing.T, db utxostore.Store, traits UnwindTraits) {
	ctx := context.Background()

	cases := []struct {
		name      string
		seed      byte
		spendOnly bool
		created   bool
		unlocked  bool
		// rely makes something rely on the created record before the unwind.
		rely func(t *testing.T, w *MultiWorkload, tx *bt.Tx)
		want utxostore.UnwindOutcome // zero when the unwind succeeds
		// refusingOnly rows run on the stores that refuse.
		refusingOnly bool
	}{
		{name: "created", seed: 0x80, created: true},
		{name: "spend-only", seed: 0x81, spendOnly: true},
		{name: "spend-only with a record it did not create", seed: 0x82, want: utxostore.UnwindUnownedRecord},
		{name: "marked by a block check", seed: 0x83, created: true, refusingOnly: true, want: utxostore.UnwindRefused,
			rely: func(t *testing.T, _ *MultiWorkload, tx *bt.Tx) {
				missing, err := db.MarkBlockSeen(ctx, []chainhash.Hash{*tx.TxIDChainHash()})
				require.NoError(t, err)
				require.Equal(t, []bool{false}, missing)
			}},
		{name: "output spent by a child", seed: 0x84, created: true, refusingOnly: true, want: utxostore.UnwindRefused,
			rely: func(t *testing.T, w *MultiWorkload, tx *bt.Tx) {
				child := bt.NewTx()
				addMultiInput(t, child, tx, 0)
				require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))

				_, _, err := db.SpendAndCreate(ctx, child, 901, utxostore.WithSpendOnly(), utxostore.WithIgnoreLocked(true))
				require.NoError(t, err)
			}},
		{name: "mined", seed: 0x85, created: true, refusingOnly: true, want: utxostore.UnwindRefused,
			rely: func(t *testing.T, _ *MultiWorkload, tx *bt.Tx) {
				_, err := db.SetMinedMulti(ctx, []*chainhash.Hash{tx.TxIDChainHash()},
					utxostore.MinedBlockInfo{BlockID: 7, BlockHeight: 901, OnLongestChain: true})
				require.NoError(t, err)
			}},
		{name: "conflicting", seed: 0x86, created: true, refusingOnly: true, want: utxostore.UnwindRefused,
			rely: func(t *testing.T, _ *MultiWorkload, tx *bt.Tx) {
				_, _, err := db.SetConflicting(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, true)
				require.NoError(t, err)
			}},
		{name: "not locked", seed: 0x87, created: true, unlocked: true, refusingOnly: true, want: utxostore.UnwindRefused},
	}

	for _, tc := range cases {
		// A store that does not refuse deletes a record that is relied on, so it has no such row.
		if tc.refusingOnly && !traits.Refuses {
			continue
		}

		t.Run(tc.name, func(t *testing.T) {
			w := BuildMultiWorkload(t, tc.seed, 1, 1)
			w.StoreRoots(t, db, 900)
			tx := w.Txs[0]

			var opts []utxostore.CreateOption

			switch {
			case tc.spendOnly:
				opts = append(opts, utxostore.WithSpendOnly())
			case !tc.unlocked:
				// The validator creates locked a transaction it hands to block assembly.
				opts = append(opts, utxostore.WithLocked(true))
			}

			_, spends, err := db.SpendAndCreate(ctx, tx, 901, opts...)
			require.NoError(t, err)

			if tc.rely != nil {
				tc.rely(t, w, tx)
			}

			err = db.DeleteCompleteAndUnspend(ctx, tx.TxIDChainHash(), spends, tc.created)

			if tc.want != 0 {
				unwind, ok := utxostore.AsUnwindError(err)
				require.True(t, ok, "%v", err)
				require.Equal(t, tc.want, unwind.Outcome)

				got := &meta.Data{}
				require.NoError(t, db.GetMeta(ctx, tx.TxIDChainHash(), got), "the record stays")
				require.False(t, got.Creating || got.RollingBack, "as a stored transaction")

				for _, sp := range spends {
					got, err := db.GetSpend(ctx, sp)
					require.NoError(t, err)
					require.NotNil(t, got.SpendingData, "the input stays spent")
					require.Equal(t, *tx.TxIDChainHash(), *got.SpendingData.TxID, "by the transaction")
				}

				return
			}

			require.NoError(t, err)

			requireFree := func() {
				for _, sp := range spends {
					got, err := db.GetSpend(ctx, sp)
					require.NoError(t, err)
					require.Nil(t, got.SpendingData, "the input is free")
				}
			}

			requireFree()

			if traits.LeavesHold && tc.created {
				got := &meta.Data{}
				require.NoError(t, db.GetMeta(ctx, tx.TxIDChainHash(), got))
				require.True(t, got.Hold, "the unwind leaves a hold at the txid")
			} else {
				_, err = db.Get(ctx, tx.TxIDChainHash(), fields.Fee)
				require.True(t, errors.Is(err, errors.ErrTxNotFound), "%v", err)
			}

			var again []utxostore.CreateOption
			if traits.LeavesHold && tc.created {
				// Outside block context the hold refuses a resubmission until it expires.
				_, _, err = db.SpendAndCreate(ctx, tx, 902)
				require.True(t, errors.IsRetryableError(err), "%v", err)
				require.NotErrorIs(t, err, errors.ErrTxExists)
				requireFree()

				held := &meta.Data{}
				require.NoError(t, db.GetMeta(ctx, tx.TxIDChainHash(), held))
				require.True(t, held.Hold, "the hold stands")

				again = []utxostore.CreateOption{utxostore.WithIgnoreLocked(true)}
			}

			_, _, err = db.SpendAndCreate(ctx, tx, 902, again...)
			require.NoError(t, err, "the inputs are free and a resubmission is accepted")

			got := &meta.Data{}
			require.NoError(t, db.GetMeta(ctx, tx.TxIDChainHash(), got))
			require.False(t, got.Creating || got.RollingBack, "as a stored transaction")

			for _, sp := range spends {
				resp, err := db.GetSpend(ctx, sp)
				require.NoError(t, err)
				require.NotNil(t, resp.SpendingData, "the input is spent")
				require.Equal(t, *tx.TxIDChainHash(), *resp.SpendingData.TxID, "by the transaction")
			}
		})
	}
}
