package utxoset

import (
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/stretchr/testify/require"
)

// TestCreateHonoursStateFlags closes a SILENT wrong answer, which is a worse class of
// bug than the unimplemented methods around it.
//
// createIn took its options as `_` and discarded them. CreateOptions carries Frozen,
// Conflicting and Locked; schema.go defines FlagFrozen, FlagConflicting and FlagLocked;
// and the spend checks all three when deciding whether a spend may proceed. Every
// piece was present except the wire from the option to the row, so a transaction created
// as conflicting got ordinary spendable outputs and every downstream guard passed
// quietly, because the bits it inspects were zero.
//
// An unimplemented method stops the node and gets noticed. This answered wrongly and
// carried on, which is how consensus bugs start. The store-agnostic conformance suite
// caught it; nothing else did.
//
// Each row names the table the spend reads the bit from. A mempool create keeps its lock on
// the identity row, and a block-path create, which has no identity row, keeps it on its coins.
// Each row then spends the output and must be refused with the flag's own error.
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
