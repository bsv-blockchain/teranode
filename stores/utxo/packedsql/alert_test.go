package packedsql

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
)

func TestFreezeBlocksSpend(t *testing.T) {
	store := newTestStore(t)

	parent := newExtendedTx(t, 2, 700_000)
	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	utxoHash1, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[1], 1)
	require.NoError(t, err)

	frozen := &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 1, UTXOHash: utxoHash1}

	require.NoError(t, store.FreezeUTXOs(context.Background(), []*utxo.Spend{frozen}, store.settings))

	spends, err := spendTx(context.Background(), store, newSpendingTx(t, parent, 1), 101)
	require.Error(t, err)
	require.True(t, errors.Is(spends[0].Err, errors.ErrFrozen), "got %v", spends[0].Err)

	spends, err = spendTx(context.Background(), store, newSpendingTx(t, parent, 0), 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	err = store.FreezeUTXOs(context.Background(), []*utxo.Spend{frozen}, store.settings)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrFrozen))
}

func TestUnfreezeRestoresSpend(t *testing.T) {
	store := newTestStore(t)

	parent := newExtendedTx(t, 1, 710_000)
	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	utxoHash0, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[0], 0)
	require.NoError(t, err)

	sp := &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0, UTXOHash: utxoHash0}

	err = store.UnFreezeUTXOs(context.Background(), []*utxo.Spend{sp}, store.settings)
	require.Error(t, err)

	require.NoError(t, store.FreezeUTXOs(context.Background(), []*utxo.Spend{sp}, store.settings))
	require.NoError(t, store.UnFreezeUTXOs(context.Background(), []*utxo.Spend{sp}, store.settings))

	var flags int16
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT flags FROM packed_txs WHERE hash = $1`, parent.TxIDChainHash()[:]).Scan(&flags))
	require.Zero(t, flags&flagHasOverrides)

	spends, err := spendTx(context.Background(), store, newSpendingTx(t, parent, 0), 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)
}

func TestReassign(t *testing.T) {
	store := newTestStore(t)

	parent := newExtendedTx(t, 1, 720_000)
	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	utxoHash0, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[0], 0)
	require.NoError(t, err)

	oldSpend := &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0, UTXOHash: utxoHash0}

	other := newExtendedTx(t, 1, 721_000)
	newHash, err := util.UTXOHashFromOutput(other.TxIDChainHash(), other.Outputs[0], 0)
	require.NoError(t, err)

	newSpend := &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0, UTXOHash: newHash}

	err = store.ReAssignUTXO(context.Background(), oldSpend, newSpend, store.settings)
	require.Error(t, err)

	require.NoError(t, store.SetBlockHeight(100))
	require.NoError(t, store.FreezeUTXOs(context.Background(), []*utxo.Spend{oldSpend}, store.settings))
	require.NoError(t, store.ReAssignUTXO(context.Background(), oldSpend, newSpend, store.settings))

	spends, err := spendTx(context.Background(), store, newSpendingTx(t, parent, 0), 101)
	require.Error(t, err)
	require.Error(t, spends[0].Err)

	spendableAt := uint32(100 + utxo.ReAssignedUtxoSpendableAfterBlocks)

	spenderTx := newSpendingTx(t, parent, 0)

	spends, err = spendTx(context.Background(), store, spenderTx, spendableAt, utxo.IgnoreFlags{SkipUTXOHashCheck: true})
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)
}

func TestFreezeSpentUTXOWithoutHashReturnsSpentError(t *testing.T) {
	store := newTestStore(t)

	parent := newExtendedTx(t, 1, 710_000)
	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	spends, err := spendTx(context.Background(), store, newSpendingTx(t, parent, 0), 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	require.NotPanics(t, func() {
		err = store.FreezeUTXOs(context.Background(), []*utxo.Spend{{TxID: parent.TxIDChainHash(), Vout: 0}}, store.settings)
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrSpent), "got %v", err)
}

// TestFreezeAndSpendOfOneOutputSerialise holds one side open at the database until the other waits
// for its row lock. The side that commits first wins and the other is refused, whether the slot is
// on the master row or on an overflow page, and whether or not the parent already has an override.
func TestFreezeAndSpendOfOneOutputSerialise(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	cases := []struct {
		name        string
		overflow    bool
		hasOverride bool
	}{
		{name: "page 0"},
		{name: "overflow page", overflow: true},
		{name: "page 0, parent has an override", hasOverride: true},
		{name: "overflow page, parent has an override", overflow: true, hasOverride: true},
	}

	for i, tc := range cases {
		for _, freezeFirst := range []bool{true, false} {
			name := tc.name + ", spend commits first"
			if freezeFirst {
				name = tc.name + ", freeze commits first"
			}

			t.Run(name, func(t *testing.T) {
				seed := 720_000 + uint64(i)*2000 //nolint:gosec
				if freezeFirst {
					seed += 1000
				}

				parent := newExtendedTx(t, int(store.pageSize)+2, seed)

				_, err := createTx(ctx, store, parent, 100)
				require.NoError(t, err)

				freezeOf := func(vout uint32) []*utxo.Spend {
					uh, hashErr := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[vout], vout)
					require.NoError(t, hashErr)

					return []*utxo.Spend{{TxID: parent.TxIDChainHash(), Vout: vout, UTXOHash: uh}}
				}

				vout := uint32(0)
				if tc.overflow {
					vout = store.pageSize + 1
				}

				if tc.hasOverride {
					require.NoError(t, store.FreezeUTXOs(ctx, freezeOf(1), store.settings))
				}

				child := newSpendingTx(t, parent, vout)
				target := freezeOf(vout)

				holder, err := store.pool.Begin(ctx)
				require.NoError(t, err)

				defer func() { _ = holder.Rollback(ctx) }()

				waiter := make(chan error, 1)

				if freezeFirst {
					require.NoError(t, store.freezeIn(ctx, holder, target))

					go func() {
						_, _, spendErr := store.SpendAndCreate(ctx, child, 101)
						waiter <- spendErr
					}()
				} else {
					spends, spendsErr := utxo.GetSpends(child)
					require.NoError(t, spendsErr)
					require.NoError(t, store.spendOnQuerier(ctx, holder, spends, 101, utxo.IgnoreFlags{}))

					go func() { waiter <- store.FreezeUTXOs(ctx, target, store.settings) }()
				}

				waitForLockWait(t, store, "packed_tx")
				require.NoError(t, holder.Commit(ctx))

				resp, wantErr, wantStatus := (*utxo.SpendResponse)(nil), errors.ErrSpent, utxo.Status_SPENT
				if freezeFirst {
					wantErr, wantStatus = errors.ErrFrozen, utxo.Status_FROZEN
				}

				require.ErrorIs(t, awaitErr(t, waiter), wantErr)

				resp, err = store.GetSpend(ctx, target[0])
				require.NoError(t, err)
				require.Equal(t, int(wantStatus), resp.Status)

				if freezeFirst {
					require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, vout), "a frozen output is not spent")
				}
			})
		}
	}
}
