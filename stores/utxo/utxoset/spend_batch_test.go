package utxoset

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/stretchr/testify/require"
)

// TestSpendGivesEachFailedInputAnErrorOfItsOwn is a transaction with one spent input and one
// frozen input. The validator joins its input errors into one chain, so if the store handed
// out the package-level error values, that join would chain ErrFrozen onto the global ErrSpent
// and every later double spend in the process would also read as frozen.
func TestSpendGivesEachFailedInputAnErrorOfItsOwn(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(100))

	parent := mkTx(t, 3, 8_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	_, _, err = s.SpendAndCreate(ctx, spendParentTx(t, parent, nil, 1_000, 0), 100)
	require.NoError(t, err)

	require.NoError(t, s.FreezeUTXOs(ctx, []*utxo.Spend{{TxID: parent.TxIDChainHash(), Vout: 1}}, settings.NewSettings()))

	_, spends, err := s.SpendAndCreate(ctx, spendParentTx(t, parent, nil, 2_000, 0, 1), 100)
	require.Error(t, err)
	require.Len(t, spends, 2)
	require.True(t, errors.Is(spends[0].Err, errors.ErrSpent), "got %v", spends[0].Err)
	require.True(t, errors.Is(spends[1].Err, errors.ErrFrozen), "got %v", spends[1].Err)
	require.NotSame(t, errors.ErrSpent, spends[0].Err)
	require.NotSame(t, errors.ErrFrozen, spends[1].Err)

	// What the validator does with them.
	_ = errors.JoinCapped(10, spends[0].Err, spends[1].Err)

	require.False(t, errors.Is(errors.ErrSpent, errors.ErrFrozen), "the join reached the global ErrSpent")

	_, spends, err = s.SpendAndCreate(ctx, spendParentTx(t, parent, nil, 3_000, 0), 100)
	require.Error(t, err)
	require.True(t, errors.Is(spends[0].Err, errors.ErrSpent), "got %v", spends[0].Err)
	require.False(t, errors.Is(spends[0].Err, errors.ErrFrozen), "a later double spend reads as frozen: %v", spends[0].Err)
}

// TestSpendGivesAConflictingAndALockedInputEachAnErrorOfItsOwn is the same rule for the other two
// refusals the classifier hands out: a transaction with one input from a conflicting parent and
// one from a locked parent. Handing out the package-level ErrTxConflicting and ErrTxLocked would
// let the validator's join chain ErrTxLocked onto the global ErrTxConflicting, and every later
// conflicting spend in the process would also read as locked.
func TestSpendGivesAConflictingAndALockedInputEachAnErrorOfItsOwn(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(100))

	conflicting := mkTx(t, 2, 8_000)
	_, err := s.Create(ctx, conflicting, 100)
	require.NoError(t, err)

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*conflicting.TxIDChainHash()}, true)
	require.NoError(t, err)

	locked := mkTx(t, 2, 9_000)
	_, err = s.Create(ctx, locked, 100, utxo.WithLocked(true))
	require.NoError(t, err)

	child := bt.NewTx()

	for _, parent := range []*bt.Tx{conflicting, locked} {
		require.NoError(t, child.FromUTXOs(&bt.UTXO{
			TxIDHash:      parent.TxIDChainHash(),
			Vout:          0,
			LockingScript: parent.Outputs[0].LockingScript,
			Satoshis:      parent.Outputs[0].Satoshis,
		}))
		child.Inputs[len(child.Inputs)-1].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
	}

	child.AddOutput(&bt.Output{Satoshis: 1_000, LockingScript: conflicting.Outputs[1].LockingScript})

	_, spends, err := s.SpendAndCreate(ctx, child, 100)
	require.Error(t, err)
	require.Len(t, spends, 2)
	require.True(t, errors.Is(spends[0].Err, errors.ErrTxConflicting), "got %v", spends[0].Err)
	require.True(t, errors.Is(spends[1].Err, errors.ErrTxLocked), "got %v", spends[1].Err)
	require.NotSame(t, errors.ErrTxConflicting, spends[0].Err)
	require.NotSame(t, errors.ErrTxLocked, spends[1].Err)

	// What the validator does with them.
	_ = errors.JoinCapped(10, spends[0].Err, spends[1].Err)

	require.False(t, errors.Is(errors.ErrTxConflicting, errors.ErrTxLocked), "the join reached the global ErrTxConflicting")

	_, spends, err = s.SpendAndCreate(ctx, spendParentTx(t, conflicting, nil, 2_000, 1), 100)
	require.Error(t, err)
	require.True(t, errors.Is(spends[0].Err, errors.ErrTxConflicting), "got %v", spends[0].Err)
	require.False(t, errors.Is(spends[0].Err, errors.ErrTxLocked), "a later conflicting spend reads as locked: %v", spends[0].Err)
}

// TestSpendWritesItsJournalByCopy pins that a spend writes its journal rows by COPY, one WAL record
// per page instead of one heap insert per spent output, with and without the journal's lane column.
func TestSpendWritesItsJournalByCopy(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(t *testing.T) (*Store, context.Context)
	}{
		{"no lane columns", newTestStore},
		{"every lane column", newLaneCopyStore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := tc.open(t)
			require.NoError(t, s.SetBlockHeight(100))

			parent := mkTx(t, 64, 8_000)
			_, err := s.Create(ctx, parent, 100)
			require.NoError(t, err)

			vouts := make([]uint32, 64)
			for i := range vouts {
				vouts[i] = uint32(i) //nolint:gosec // a small test index
			}

			got := heapInserts(t, s, ctx, func() {
				_, _, err = s.SpendAndCreate(ctx, spendParentTx(t, parent, nil, 1_000, vouts...), 100)
				require.NoError(t, err)
			}, "spend_journal")

			require.Zero(t, got["spend_journal"].row, "journal rows were written one record per row")
			require.Positive(t, got["spend_journal"].multi, "journal rows were not written by multi-insert")
			require.Equal(t, 64, countRows(t, s, ctx, "spend_journal"))
		})
	}
}

// TestSpendJournalFailureLeavesTheUTXOsLive fails the journal write after the DELETE has taken the
// UTXOs, on every attempt. The two are no longer one statement, so the database transaction is what
// keeps them together: every UTXO must still be live, with no journal row and no child, however
// often the spend is retried, and the spend must go through once the fault is gone.
func TestSpendJournalFailureLeavesTheUTXOsLive(t *testing.T) {
	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(100))

	parent := mkTx(t, 3, 8_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	child := spendParentTx(t, parent, nil, 1_000, 0, 1, 2)

	s.beforeJournalCopy = func() error { return errors.NewProcessingError("injected journal failure") }

	for attempt := range 2 {
		_, _, err = s.SpendAndCreate(ctx, child, 100)
		require.Error(t, err, "attempt %d", attempt)

		var live int
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, hashBytes(parent)).Scan(&live))
		require.Equal(t, 3, live, "attempt %d: the UTXOs the DELETE took must be back", attempt)
		require.Zero(t, countRows(t, s, ctx, "spend_journal"), "attempt %d", attempt)
		require.False(t, identExists(t, s, ctx, child), "attempt %d: no child without its spends", attempt)
	}

	s.beforeJournalCopy = nil

	_, _, err = s.SpendAndCreate(ctx, child, 100)
	require.NoError(t, err)
	require.Equal(t, 3, countRows(t, s, ctx, "spend_journal"))
}
