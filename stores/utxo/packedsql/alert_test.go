package packedsql

import (
	"context"
	"sync"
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

func TestFreezeRacingSpendNeverLeavesFrozenOverSpender(t *testing.T) {
	store := newTestStore(t)

	for i := 0; i < 8; i++ {
		parent := newExtendedTx(t, 1, 720_000+uint64(i)*1000)
		_, err := createTx(context.Background(), store, parent, 100)
		require.NoError(t, err)

		uh, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[0], 0)
		require.NoError(t, err)

		var wg sync.WaitGroup

		var spendErr, freezeErr error

		wg.Add(2)

		go func() {
			defer wg.Done()

			spends, err := spendTx(context.Background(), store, newSpendingTx(t, parent, 0), 101)
			if err != nil {
				spendErr = err
				return
			}

			spendErr = spends[0].Err
		}()

		go func() {
			defer wg.Done()

			freezeErr = store.FreezeUTXOs(context.Background(),
				[]*utxo.Spend{{TxID: parent.TxIDChainHash(), Vout: 0, UTXOHash: uh}}, store.settings)
		}()

		wg.Wait()

		require.True(t, (spendErr == nil) != (freezeErr == nil),
			"exactly one of spend and freeze must win: spend=%v freeze=%v", spendErr, freezeErr)

		resp, err := store.GetSpend(context.Background(), &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0, UTXOHash: uh})
		require.NoError(t, err)

		if spendErr == nil {
			require.Equal(t, int(utxo.Status_SPENT), resp.Status)
		} else {
			require.Equal(t, int(utxo.Status_FROZEN), resp.Status)
		}
	}
}
