package packedsql

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/stretchr/testify/require"
)

func TestUnspendPageSlot(t *testing.T) {
	store := newTestStore(t)

	parent := newExtendedTx(t, int(store.pageSize)+2, 910_000)
	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	pageVout := store.pageSize + 1

	spends, err := spendTx(context.Background(), store, newSpendingTx(t, parent, pageVout), 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	require.NoError(t, store.Unspend(context.Background(), spends))
	require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, pageVout))

	var pageSpent int
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT spent_count FROM packed_tx_pages WHERE hash = $1 AND page = 1`,
		parent.TxIDChainHash()[:]).Scan(&pageSpent))
	require.Zero(t, pageSpent)
}

func TestUnspendOwnershipFence(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 1, 290_000)

	_, err := createTx(context.Background(), store, parent, 100,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	spenderA := newSpendingTx(t, parent, 0)

	spendsA, err := spendTx(context.Background(), store, spenderA, 101)
	require.NoError(t, err)

	other := newExtendedTx(t, 1, 291_000)
	wrong := spendsA[0].Clone()
	wrong.SpendingData.TxID = other.TxIDChainHash()

	require.NoError(t, store.Unspend(context.Background(), []*utxo.Spend{wrong}))
	require.NotEqual(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0))

	require.NoError(t, store.Unspend(context.Background(), spendsA))
	require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0))

	var spentCount int

	var dah *int64
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT spent_count, delete_at_height FROM packed_txs WHERE hash = $1`,
		parent.TxIDChainHash()[:]).Scan(&spentCount, &dah))
	require.Equal(t, 0, spentCount)
	require.Nil(t, dah)

	spendsB, err := spendTx(context.Background(), store, spenderA, 101)
	require.NoError(t, err)

	require.NoError(t, store.Unspend(context.Background(), spendsB, true))

	var flags int16
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT flags FROM packed_txs WHERE hash = $1`, parent.TxIDChainHash()[:]).Scan(&flags))
	require.NotZero(t, flags&flagLocked)
}

// TestUnspendDeleteAtHeight pins that a parent loses its delete_at_height with its first freed
// output, and that a conflicting parent keeps it: nothing else would ever prune that row.
func TestUnspendDeleteAtHeight(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	for i, tc := range []struct {
		name        string
		conflicting bool
		overflow    bool
	}{
		{name: "page 0"},
		{name: "overflow page", overflow: true},
		{name: "page 0, conflicting", conflicting: true},
		{name: "overflow page, conflicting", conflicting: true, overflow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := newExtendedTx(t, int(store.pageSize)+1, 740_000+uint64(i)*1000) //nolint:gosec

			_, err := createTx(ctx, store, parent, 100,
				utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
			require.NoError(t, err)

			all := make([]uint32, len(parent.Outputs))
			for v := range all {
				all[v] = uint32(v) //nolint:gosec
			}

			spends, err := spendTx(ctx, store, newSpendingTx(t, parent, all...), 101)
			require.NoError(t, err)

			if tc.conflicting {
				_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true)
				require.NoError(t, err)
			}

			_, before := minedStateOf(t, store, parent)
			require.NotNil(t, before)

			freed := spends[:1]
			if tc.overflow {
				freed = spends[store.pageSize:]
			}

			require.NoError(t, store.Unspend(ctx, freed))

			_, after := minedStateOf(t, store, parent)

			if tc.conflicting {
				require.Equal(t, before, after)
				return
			}

			require.Nil(t, after)
		})
	}

	require.ErrorIs(t, store.Unspend(ctx, []*utxo.Spend{{TxID: &chainhash.Hash{1}}}), errors.ErrInvalidArgument,
		"a spend without its spending data cannot name its spender")
}

// TestUnspendOfAMissingOutput pins that an output with no record is reported, and an output that is
// not spent by the caller is not: a caller must learn that its reversal found nothing to reverse.
func TestUnspendOfAMissingOutput(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	parent, absent := newTxWithUnspendableFirstOutput(t, int(store.pageSize)), newExtendedTx(t, 1, 930_000)

	_, err := createTx(ctx, store, parent, 100)
	require.NoError(t, err)

	last := uint32(len(parent.Outputs) - 1) //nolint:gosec

	for _, tc := range []struct {
		name    string
		tx      *bt.Tx
		vout    uint32
		missing bool
	}{
		{"unspent", parent, 1, false},
		{"unspent, overflow page", parent, last, false},
		{"not a UTXO", parent, 0, false},
		{"past the last output", parent, last + 1, true},
		{"past the last page", parent, 10 * store.pageSize, true},
		{"no record", absent, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := store.Unspend(ctx, []*utxo.Spend{nil, {
				TxID: tc.tx.TxIDChainHash(), Vout: tc.vout, SpendingData: spendpkg.NewSpendingData(&chainhash.Hash{1}, 0),
			}})

			if tc.missing {
				require.ErrorIs(t, err, errors.ErrNotFound)
				return
			}

			require.NoError(t, err)
		})
	}
}
