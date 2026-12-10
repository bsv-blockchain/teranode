package utxoset

import (
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/stretchr/testify/require"
)

// TestCreateHonoursStateFlags: each create option sets its bit on the row the spend reads (the
// identity row for a mempool create's lock, the coins otherwise), and the spend is refused with
// that flag's own error. A dropped option once gave conflicting creates spendable outputs.
func TestCreateHonoursStateFlags(t *testing.T) {
	parallelOnOwnDatabase(t)

	const height = 800

	for _, tc := range []struct {
		name    string
		opts    []utxo.CreateOption
		table   string
		bit     int16
		refusal error
	}{
		{"conflicting", []utxo.CreateOption{utxo.WithConflicting(true)}, "utxo", FlagConflicting, errors.ErrTxConflicting},
		{"frozen", []utxo.CreateOption{utxo.WithFrozen(true)}, "utxo", FlagFrozen, errors.ErrFrozen},
		{"locked", []utxo.CreateOption{utxo.WithLocked(true)}, "tx_ident", FlagLocked, errors.ErrTxLocked},
		{"locked on the block path", []utxo.CreateOption{utxo.WithLocked(true),
			utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: height})}, "utxo", FlagLocked, errors.ErrTxLocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newTestStore(t)
			require.NoError(t, s.SetBlockHeight(height))

			tx := mkTx(t, 2, 4_000)
			_, err := s.Create(ctx, tx, height, tc.opts...)
			require.NoError(t, err)

			txid := tx.TxIDChainHash()

			var flags int16

			require.NoError(t, s.pool.QueryRow(ctx,
				`SELECT flags FROM `+tc.table+` WHERE txid = $1`, txid[:]).Scan(&flags))

			require.NotZero(t, flags&tc.bit,
				"the %s option must reach the row, or every guard that reads it passes silently", tc.name)

			_, err = spendOnly(ctx, s, spendParentTx(t, tx, nil, 1_000, 0), height+1)
			require.ErrorIs(t, err, tc.refusal)
		})
	}
}
