package packedsql

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/stretchr/testify/require"
)

func TestSpendAndCreateHappyPath(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 2, 300_000)

	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	child := newSpendingTx(t, parent, 0, 1)

	md, spends, err := store.SpendAndCreate(context.Background(), child, 101)
	require.NoError(t, err)
	require.NotNil(t, md)
	require.Len(t, spends, 2)

	for _, sp := range spends {
		require.NoError(t, sp.Err)
		require.NotNil(t, sp.SpendingData)
	}

	var n int
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM packed_txs WHERE hash = $1`, child.TxIDChainHash()[:]).Scan(&n))
	require.Equal(t, 1, n)

	require.NotEqual(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0))
}

func TestSpendAndCreateAtomicOnSpendFailure(t *testing.T) {
	store := newTestStore(t)

	existing := newExtendedTx(t, 1, 310_000)
	_, err := createTx(context.Background(), store, existing, 100)
	require.NoError(t, err)

	missing := newExtendedTx(t, 1, 311_000)

	child := bt.NewTx()
	require.NoError(t, child.FromUTXOs(&bt.UTXO{
		TxIDHash:      existing.TxIDChainHash(),
		Vout:          0,
		LockingScript: existing.Outputs[0].LockingScript,
		Satoshis:      existing.Outputs[0].Satoshis,
	}))
	require.NoError(t, child.FromUTXOs(&bt.UTXO{
		TxIDHash:      missing.TxIDChainHash(),
		Vout:          0,
		LockingScript: missing.Outputs[0].LockingScript,
		Satoshis:      missing.Outputs[0].Satoshis,
	}))

	for i := range child.Inputs {
		child.Inputs[i].UnlockingScript = bscript.NewFromBytes([]byte{0x51})
	}

	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 999))

	_, spends, err := store.SpendAndCreate(context.Background(), child, 101)
	require.Error(t, err)
	require.NotNil(t, spends)

	require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, existing, 0))

	var n int
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM packed_txs WHERE hash = $1`, child.TxIDChainHash()[:]).Scan(&n))
	require.Equal(t, 0, n)
}

func TestSpendAndCreateTxExistsLeavesSpends(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 1, 320_000)

	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	child := newSpendingTx(t, parent, 0)

	_, err = createTx(context.Background(), store, child, 100)
	require.NoError(t, err)

	_, spends, err := store.SpendAndCreate(context.Background(), child, 101)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrTxExists))
	require.NotNil(t, spends)

	require.NotEqual(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0))
}

func TestSpendAndCreateCreateOnly(t *testing.T) {
	store := newTestStore(t)
	tx := newExtendedTx(t, 1, 330_000)

	md, spends, err := store.SpendAndCreate(context.Background(), tx, 100, utxo.WithCreateOnly())
	require.NoError(t, err)
	require.NotNil(t, md)
	require.Nil(t, spends)
}

func TestSpendAndCreateSpendOnly(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 1, 340_000)

	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	child := newSpendingTx(t, parent, 0)

	md, spends, err := store.SpendAndCreate(context.Background(), child, 101, utxo.WithSpendOnly())
	require.NoError(t, err)
	require.Nil(t, md)
	require.Len(t, spends, 1)

	var n int
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM packed_txs WHERE hash = $1`, child.TxIDChainHash()[:]).Scan(&n))
	require.Equal(t, 0, n)
}

func TestSpendAndCreateDoubleSpendReportsPerInputErrors(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 1, 350_000)

	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	childA := newSpendingTx(t, parent, 0)

	_, _, err = store.SpendAndCreate(context.Background(), childA, 101)
	require.NoError(t, err)

	childB := bt.NewTx()
	require.NoError(t, childB.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          0,
		LockingScript: parent.Outputs[0].LockingScript,
		Satoshis:      parent.Outputs[0].Satoshis,
	}))
	childB.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x52})
	require.NoError(t, childB.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 998))

	_, spends, err := store.SpendAndCreate(context.Background(), childB, 101)
	require.Error(t, err)
	require.Len(t, spends, 1)
	require.True(t, errors.Is(spends[0].Err, errors.ErrSpent))

	var n int
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM packed_txs WHERE hash = $1`, childB.TxIDChainHash()[:]).Scan(&n))
	require.Equal(t, 0, n)
}

// TestSpendAndCreateExistingRecordWithAPrunedParent pins that a call for a record that exists keeps
// the spend of the parent that is still there, as ErrTxExists promises. A record written create-only
// is no proof that an earlier call made it.
func TestSpendAndCreateExistingRecordWithAPrunedParent(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	pruned, live := newExtendedTx(t, 1, 910_000), newExtendedTx(t, 1, 911_000)

	_, err := createTx(ctx, store, live, 100)
	require.NoError(t, err)

	child := newSpendingTx(t, pruned, 0)
	child.Inputs = append(child.Inputs, newSpendingTx(t, live, 0).Inputs...)

	_, err = createTx(ctx, store, child, 100)
	require.NoError(t, err)

	_, _, err = store.SpendAndCreate(ctx, child, 101)
	require.ErrorIs(t, err, errors.ErrTxExists)
	require.NotEqual(t, make([]byte, slotSpendSize), slotSpend(t, store, live, 0))
}

// TestSpendAndCreateRetriesADeadlockAfterARefusal makes the call the deadlock's victim after it has
// found a parent missing. It must run again and answer with the missing parent, not with the
// aborted transaction.
func TestSpendAndCreateRetriesADeadlockAfterARefusal(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	parents := []*bt.Tx{newExtendedTx(t, 1, 920_000), newExtendedTx(t, 1, 921_000), newExtendedTx(t, 1, 922_000)}
	slices.SortFunc(parents, func(a, b *bt.Tx) int { return bytes.Compare(a.TxIDChainHash()[:], b.TxIDChainHash()[:]) })

	child := newSpendingTx(t, parents[0], 0)

	for _, parent := range parents[1:] {
		_, err := createTx(ctx, store, parent, 100)
		require.NoError(t, err)

		child.Inputs = append(child.Inputs, newSpendingTx(t, parent, 0).Inputs...)
	}

	holder, err := store.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = holder.Rollback(ctx) }()

	_, err = holder.Exec(ctx, `SET LOCAL deadlock_timeout = '1h'`)
	require.NoError(t, err)
	require.NoError(t, lockMasters(ctx, holder, [][]byte{parents[2].TxIDChainHash()[:]}))

	done := make(chan error, 1)

	go func() {
		_, _, spendErr := store.SpendAndCreate(ctx, child, 101)
		done <- spendErr
	}()

	waitForLockWait(t, store, "packed_txs")
	require.NoError(t, lockMasters(ctx, holder, [][]byte{parents[1].TxIDChainHash()[:]}))
	require.NoError(t, holder.Commit(ctx))
	require.ErrorIs(t, awaitErr(t, done), errors.ErrTxNotFound)
}
