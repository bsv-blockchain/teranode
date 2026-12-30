package packedsql

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/stretchr/testify/require"
)

// createTx stores tx without spending its inputs.
func createTx(ctx context.Context, store *Store, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	md, _, err := store.SpendAndCreate(ctx, tx, blockHeight, append(opts, utxo.WithCreateOnly())...)

	return md, err
}

// spendTx spends the inputs of tx without storing it.
func spendTx(ctx context.Context, store *Store, tx *bt.Tx, blockHeight uint32, ignoreFlags ...utxo.IgnoreFlags) ([]*utxo.Spend, error) {
	opts := make([]utxo.CreateOption, 0, 1+len(ignoreFlags))
	opts = append(opts, utxo.WithSpendOnly())

	for _, ig := range ignoreFlags {
		opts = append(opts, func(o *utxo.CreateOptions) { o.IgnoreFlags = ig })
	}

	_, spends, err := store.SpendAndCreate(ctx, tx, blockHeight, opts...)

	return spends, err
}

// waitForLockWait waits until a statement that contains fragment waits for a row lock.
func waitForLockWait(t *testing.T, store *Store, fragment string) {
	t.Helper()

	require.Eventually(t, func() bool {
		var waiting bool

		require.NoError(t, store.pool.QueryRow(context.Background(),
			`SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			  WHERE datname = current_database() AND wait_event_type = 'Lock' AND strpos(query, $1) > 0)`,
			fragment).Scan(&waiting))

		return waiting
	}, 20*time.Second, 5*time.Millisecond, "no statement with %q waits for a lock", fragment)
}

// awaitErr returns what a goroutine sent, and fails the test when it hangs.
func awaitErr(t *testing.T, ch <-chan error) error {
	t.Helper()

	select {
	case err := <-ch:
		return err
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the store call did not return")
		return nil
	}
}

// unspendableScript is OP_FALSE OP_RETURN, provably unspendable in every era, so
// ShouldStoreOutputAsUTXO keeps it out of the UTXO set and its packed slot stays zeroed.
func unspendableScript() *bscript.Script {
	return bscript.NewFromBytes([]byte{bscript.OpFALSE, bscript.OpRETURN, 0x01, 0x02})
}

// newTxWithUnspendableFirstOutput builds a transaction whose vout 0 is not a UTXO and
// whose remaining outputs are. The unspendable output at index 0 shifts every later vout
// away from its "spendable index", which is what makes slot addressing bugs observable.
func newTxWithUnspendableFirstOutput(t testing.TB, spendableOutputs int) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.FromUTXOs(&bt.UTXO{
		TxIDHash:      tests.Tx.TxIDChainHash(),
		Vout:          0,
		LockingScript: tests.Tx.Outputs[0].LockingScript,
		Satoshis:      tests.Tx.Outputs[0].Satoshis,
	}))

	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00, 0x48, 0x30, 0x45})

	tx.AddOutput(&bt.Output{Satoshis: 0, LockingScript: unspendableScript()})

	for i := 0; i < spendableOutputs; i++ {
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", uint64(2000+i)))
	}

	return tx
}
