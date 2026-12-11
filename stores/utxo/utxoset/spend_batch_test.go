package utxoset

import (
	"context"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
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

// TestSpendJournalRowsCarryEachSpendsOwnFields spends four transactions at four heights in one plan,
// one of them a miss, and checks every journal row field against the UTXO row it replaced and the
// spend that took it, so a row built from another plan row or a reused scan target fails.
func TestSpendJournalRowsCarryEachSpendsOwnFields(t *testing.T) {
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

			var positionA, positionB []utxo.CreateOption
			if s.laneCoinColumn {
				positionA = []utxo.CreateOption{utxo.WithLanePosition(lane.Pack(7, 1))}
				positionB = []utxo.CreateOption{utxo.WithLanePosition(lane.Pack(9, 2))}
			}

			parentA := mkTx(t, 3, 5_000)
			_, err := s.Create(ctx, parentA, 100, positionA...)
			require.NoError(t, err)

			parentB := mkTx(t, 2, 6_000)
			_, err = s.Create(ctx, parentB, 150, append(positionB, minedAt(150, 7))...)
			require.NoError(t, err)

			missing := chainhash.Hash{31: 1}
			ghost := bt.NewTx()
			require.NoError(t, ghost.FromUTXOs(&bt.UTXO{TxIDHash: &missing, Vout: 0,
				LockingScript: parentA.Outputs[0].LockingScript, Satoshis: 5_000}))
			ghost.AddOutput(&bt.Output{Satoshis: 1_000, LockingScript: parentA.Outputs[0].LockingScript})

			items := []*spendItem{
				{tx: spendParentTx(t, parentA, nil, 1_000, 2, 0), blockHeight: 200},
				{tx: spendParentTx(t, parentB, nil, 1_000, 1, 0), blockHeight: 210},
				{tx: ghost, blockHeight: 215},
				{tx: spendParentTx(t, parentA, nil, 1_000, 1), blockHeight: 220},
			}

			// What each journal row must carry beside its UTXO row: the spender, its input and height.
			var txids, spenders [][]byte

			var ukeys [][16]byte

			var vins, heights []int32

			for _, it := range items[:2:2] {
				for vin, in := range it.tx.Inputs {
					parent := in.PreviousTxIDChainHash()
					txids = append(txids, parent[:])
					ukeys = append(ukeys, Pack(parent[:], in.PreviousTxOutIndex))
					spenders = append(spenders, it.tx.TxIDChainHash()[:])
					vins = append(vins, int32(vin))                  //nolint:gosec // a small test index
					heights = append(heights, int32(it.blockHeight)) //nolint:gosec // a small test height
				}
			}

			last := items[3]
			lastParent := last.tx.Inputs[0].PreviousTxIDChainHash()
			txids = append(txids, lastParent[:])
			ukeys = append(ukeys, Pack(lastParent[:], last.tx.Inputs[0].PreviousTxOutIndex))
			spenders = append(spenders, last.tx.TxIDChainHash()[:])
			vins = append(vins, 0)
			heights = append(heights, int32(last.blockHeight)) //nolint:gosec // a small test height

			lane := ""
			if s.laneCoinColumn {
				lane = ", lane_position"
			}

			_, err = s.pool.Exec(ctx, `CREATE TABLE utxo_before AS SELECT * FROM utxo`)
			require.NoError(t, err)

			for _, it := range items {
				require.NoError(t, s.ensureSpendJournalPartition(ctx, it.blockHeight))
			}

			plan := planSpends(items)

			dbTx, err := s.pool.Begin(ctx)
			require.NoError(t, err)
			require.NoError(t, s.runSpendPlan(ctx, dbTx, plan))
			require.NoError(t, dbTx.Commit(ctx))
			require.Error(t, plan.perItem[2][0].Err, "the missing outpoint must miss")

			cols := `spent_height, spending_vin, satoshis, created_height, spendable_from, flags, mined_height,
			         block_id, ukey, txid, spending_txid, script, hash_override` + lane

			var expected, got, missingRows, extraRows int
			require.NoError(t, s.pool.QueryRow(ctx, `
				WITH e AS (SELECT * FROM unnest($1::bytea[], $2::uuid[], $3::bytea[], $4::int[], $5::int[])
				                 AS e(txid, ukey, spending_txid, spending_vin, spent_height)),
				expect AS (SELECT e.spent_height, e.spending_vin, b.satoshis, b.created_height, b.spendable_from,
				                  b.flags, b.mined_height, b.block_id, b.ukey, b.txid, e.spending_txid, b.script,
				                  b.hash_override`+strings.ReplaceAll(lane, " ", " b.")+`
				             FROM utxo_before b JOIN e ON b.txid = e.txid AND b.ukey = e.ukey),
				got AS (SELECT `+cols+` FROM spend_journal)
				SELECT (SELECT count(*) FROM expect), (SELECT count(*) FROM got),
				       (SELECT count(*) FROM (SELECT * FROM expect EXCEPT ALL SELECT * FROM got) m),
				       (SELECT count(*) FROM (SELECT * FROM got EXCEPT ALL SELECT * FROM expect) x)`,
				txids, ukeys, spenders, vins, heights).Scan(&expected, &got, &missingRows, &extraRows))

			require.Equal(t, 5, expected, "five outputs spent")
			require.Equal(t, 5, got, "one journal row per spent output")
			require.Zero(t, missingRows, "a journal row differs from its UTXO row and spend")
			require.Zero(t, extraRows, "a journal row matches no spent UTXO")

			var minedRows int
			require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM spend_journal WHERE block_id = 7`).Scan(&minedRows))
			require.Equal(t, 2, minedRows, "the mined parent's block must reach its journal rows")

			if s.laneCoinColumn {
				var positioned int
				require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM spend_journal WHERE lane_position IS NOT NULL`).Scan(&positioned))
				require.Equal(t, 5, positioned, "each spent output's lane position must reach its journal row")
			}
		})
	}
}

// TestSpendJournalFailureLeavesTheUTXOsLive fails the journal write after the DELETE, on every
// attempt. The rollback must leave every UTXO live with no journal row and no child, and the spend
// must go through once the fault is gone.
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
