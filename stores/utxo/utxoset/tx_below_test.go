package utxoset

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// createRoute is one of the store's public create routes.
type createRoute struct {
	name string
	// batch is utxostore_storeBatcherSize: 1 writes each call on its own.
	batch int
	// netted is true for the list route, which takes no coinbase and writes tx_below below the
	// checkpoint.
	netted bool
	// spends is true for a route that spends before it creates.
	spends bool
	create func(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx, height uint32, opts ...utxo.CreateOption) error
}

func createRoutes() []createRoute {
	create := func(_ *testing.T, s *Store, ctx context.Context, tx *bt.Tx, height uint32, opts ...utxo.CreateOption) error {
		_, err := s.Create(ctx, tx, height, opts...)
		return err
	}
	spendAndCreate := func(_ *testing.T, s *Store, ctx context.Context, tx *bt.Tx, height uint32, opts ...utxo.CreateOption) error {
		_, _, err := s.SpendAndCreate(ctx, tx, height, opts...)
		return err
	}
	multi := func(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx, height uint32, opts ...utxo.CreateOption) error {
		results, err := s.SpendAndCreateMulti(ctx, []*bt.Tx{tx}, height, opts...)
		if err != nil {
			return err
		}

		require.Len(t, results, 1)

		if results[0].Status == utxo.MultiTxExisted {
			return errors.NewTxExistsError("the list found the transaction stored")
		}

		return results[0].Err
	}

	return []createRoute{
		{"Create", 1, false, false, create},
		{"Create batched", 64, false, false, create},
		{"SpendAndCreate", 1, false, true, spendAndCreate},
		{"SpendAndCreate batched", 64, false, true, spendAndCreate},
		{"SpendAndCreateMulti", 64, true, false, multi},
	}
}

func newBelowRouteStore(t *testing.T, route createRoute) (*Store, context.Context) {
	t.Helper()

	s, ctx, _ := newBelowStore(t, 1_000, func(ts *settings.Settings) {
		ts.UtxoStore.StoreBatcherSize = route.batch
		ts.UtxoStore.StoreBatcherDurationMillis = 1
	})

	return s, ctx
}

// getPlaced is Get of tx with its block fields and its lane position.
func getPlaced(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx) *meta.Data {
	t.Helper()

	data, err := s.Get(ctx, tx.TxIDChainHash(), fields.LanePosition, fields.BlockIDs, fields.BlockHeights, fields.UnminedSince)
	require.NoError(t, err)

	return data
}

// requireNoMined asserts that no tx_mined row and no tx_mined partition exist.
func requireNoMined(t *testing.T, s *Store, ctx context.Context) {
	t.Helper()

	windows, err := s.listTxMinedWindows(ctx)
	require.NoError(t, err)
	require.Empty(t, windows, "tx_mined partitions")
	require.Zero(t, countRows(t, s, ctx, "tx_mined"))
}

// At lanes a create that carries a block writes an identity row with no block and coins with none,
// on every route, and a second create of it answers exists with the position on record.
func TestLanesCreatesRecordNoBlock(t *testing.T) {
	for _, route := range createRoutes() {
		t.Run(route.name, func(t *testing.T) {
			s, ctx := newBelowRouteStore(t, route)
			sats := uint64(10_000)

			for _, height := range []uint32{900, 1_000_000} {
				sats++
				root := mkTx(t, 1, sats)
				_, err := s.Create(ctx, root, 500)
				require.NoError(t, err)

				opts := belowOptions(height, 1)
				txs := []*bt.Tx{childOf(t, root, 0)}

				if !route.netted {
					txs = append(txs, mkCoinbase(t, sats))
				}

				for _, tx := range txs {
					require.NoError(t, route.create(t, s, ctx, tx, height, opts...), "height %d", height)

					data := getPlaced(t, s, ctx, tx)
					require.NotZero(t, data.LanePosition)
					require.Empty(t, data.BlockIDs)
					require.Empty(t, data.BlockHeights)
					require.Zero(t, data.UnminedSince)

					// A list below the checkpoint records in tx_below, every other create in tx_ident.
					record := `SELECT count(*) FROM tx_ident WHERE txid = $1 AND off_chain_since IS NULL AND lane_position = $2`
					if route.netted && height == 900 {
						record = `SELECT count(*) FROM tx_below WHERE txid = $1 AND lane_position = $2`
					}

					var records, placed int
					require.NoError(t, s.pool.QueryRow(ctx, record,
						tx.TxIDChainHash()[:], lane.ToSigned(data.LanePosition)).Scan(&records))
					require.Equal(t, 1, records, "record at height %d", height)
					require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", tx)+rowCount(t, s, ctx, "tx_below", tx), "one record")
					require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM utxo
						 WHERE txid = $1 AND mined_height = 0 AND block_id = 0 AND lane_position = $2`,
						tx.TxIDChainHash()[:], lane.ToSigned(data.LanePosition)).Scan(&placed))
					require.Equal(t, rowCount(t, s, ctx, "utxo", tx), placed, "coins with no block")
					require.Positive(t, placed)

					// The list's repeat is a retry, so it carries a new attempt token.
					require.ErrorIs(t, route.create(t, s, ctx, tx, height, belowOptions(height, 2)...), errors.ErrTxExists)

					again := getPlaced(t, s, ctx, tx)
					require.Equal(t, data.LanePosition, again.LanePosition)
				}

				if !route.netted {
					spend := childOf(t, txs[1], 0)
					maturity := uint32(s.settings.ChainCfgParams.CoinbaseMaturity)
					_, _, err = s.SpendAndCreate(ctx, spend, height+maturity-1)
					require.ErrorIs(t, err, errors.ErrTxCoinbaseImmature)
					_, _, err = s.SpendAndCreate(ctx, spend, height+maturity)
					require.NoError(t, err)
				}
			}

			requireNoMined(t, s, ctx)
		})
	}
}

// A transaction the netted write recorded in tx_below, with every output spent, is found by every
// create route: it answers exists and nothing of it is written again.
func TestLanesCreateFindsATransactionInTxBelow(t *testing.T) {
	const height = 900

	for _, route := range createRoutes() {
		t.Run(route.name, func(t *testing.T) {
			s, ctx := newBelowRouteStore(t, route)

			root := mkTx(t, 1, 20_000)
			_, err := s.Create(ctx, root, 500)
			require.NoError(t, err)

			parent := childOf(t, root, 0)
			txs := []*bt.Tx{parent, childOf(t, parent, 0)}
			_, err = s.SpendAndCreateMulti(ctx, outpointOnly(txs), height, belowOptions(height, 1)...)
			require.NoError(t, err)

			records := requireNetBelow(t, s, ctx, []*bt.Tx{root}, txs, height)
			require.Zero(t, rowCount(t, s, ctx, "utxo", parent))

			for name, opts := range map[string][]utxo.CreateOption{"with its block": belowOptions(height, 2), "with none": nil} {
				if route.spends {
					// Its spends are gone, so the call would answer spent before its create ran.
					opts = append(opts, utxo.WithCreateOnly())
				}

				err = route.create(t, s, ctx, parent, height, opts...)
				require.ErrorIs(t, err, errors.ErrTxExists, "%s: %v", name, err)
				require.Zero(t, rowCount(t, s, ctx, "utxo", parent), name)
				require.Zero(t, rowCount(t, s, ctx, "tx_ident", parent), name)
			}

			data := getPlaced(t, s, ctx, parent)
			require.Equal(t, records[0][0], data.LanePosition)
			require.Equal(t, []uint64{records[0][0]}, belowRecords(t, s, ctx, []*bt.Tx{parent})[0])
		})
	}
}

// A transaction the netted write recorded in tx_below is read, spent against, unlocked, deleted and
// restored through it, with no block.
func TestLanesReadsAndWritesATransactionInTxBelow(t *testing.T) {
	const (
		height = 900
		later  = 945_100
	)

	// netted writes [parent, child] below the checkpoint: every output of parent is spent by the list
	// and child keeps its two.
	netted := func(t *testing.T) (*Store, context.Context, *bt.Tx, *bt.Tx, *bt.Tx) {
		t.Helper()

		s, ctx, _ := newBelowStore(t, 1_000)

		root := mkTx(t, 1, 30_000)
		_, err := s.Create(ctx, root, 500)
		require.NoError(t, err)

		parent := childOf(t, root, 0)
		child := childOf(t, parent, 0)
		child.AddOutput(&bt.Output{Satoshis: 1, LockingScript: child.Outputs[0].LockingScript})

		_, err = s.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{parent, child}), height, belowOptions(height, 1)...)
		require.NoError(t, err)

		return s, ctx, root, parent, child
	}

	t.Run("BatchDecorate answers with no block", func(t *testing.T) {
		s, ctx, _, parent, child := netted(t)

		items := []*utxo.UnresolvedMetaData{{Hash: *parent.TxIDChainHash()}, {Hash: *child.TxIDChainHash(), Idx: 1}}
		require.NoError(t, s.BatchDecorate(ctx, items, fields.Fee, fields.BlockIDs, fields.LanePosition, fields.UnminedSince))

		for _, item := range items {
			require.NoError(t, item.Err)
			require.NotNil(t, item.Data)
			require.NotZero(t, item.Data.LanePosition)
			require.Empty(t, item.Data.BlockIDs)
			require.Zero(t, item.Data.UnminedSince)
		}
	})

	t.Run("a second spend of its output answers spent, not missing", func(t *testing.T) {
		s, ctx, _, parent, _ := netted(t)

		other := childOf(t, parent, 0)
		other.Outputs[0].Satoshis--

		_, spends, err := s.SpendAndCreate(ctx, other, later)
		require.Error(t, err)
		require.ErrorIs(t, spends[0].Err, errors.ErrSpent, "%v", spends[0].Err)
	})

	t.Run("an unspend takes the lock from it", func(t *testing.T) {
		s, ctx, _, _, child := netted(t)
		spender := childOf(t, child, 0)

		_, spends, err := s.SpendAndCreate(ctx, spender, later)
		require.NoError(t, err)

		for _, locked := range []bool{true, false} {
			require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash()}, locked))
			require.NoError(t, s.Unspend(ctx, spends))

			var flags int16
			require.NoError(t, s.pool.QueryRow(ctx, `SELECT flags FROM utxo WHERE txid = $1 AND ukey = $2`,
				child.TxIDChainHash()[:], Pack(child.TxIDChainHash()[:], 0)).Scan(&flags))
			require.Equal(t, locked, flags&FlagLocked != 0, "restored coin locked=%t", locked)

			spends, err = spendOnly(ctx, s, spender, later)
			if locked {
				require.Error(t, err)
				require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash()}, false))
				spends, err = spendOnly(ctx, s, spender, later)
			}

			require.NoError(t, err)
		}
	})

	t.Run("an unspend takes no block from a containment row", func(t *testing.T) {
		s, ctx, _, _, _ := netted(t)

		root := mkTx(t, 1, 31_000)
		_, err := s.Create(ctx, root, later)
		require.NoError(t, err)

		spender := childOf(t, root, 0)
		_, spends, err := s.SpendAndCreate(ctx, spender, later)
		require.NoError(t, err)

		// A row from before the switch, below the stamp fence.
		require.NoError(t, s.ensureTxMinedWindowPartition(ctx, 0))
		_, err = s.pool.Exec(ctx, `INSERT INTO tx_mined (txid, mined_height, block_id, subtree_idx, created_height)
			VALUES ($1, 100, 7, 0, 100)`, root.TxIDChainHash()[:])
		require.NoError(t, err)
		_, err = s.pool.Exec(ctx, `UPDATE tx_mined_floor SET stamp_complete_floor = 288, stamp_fence = 288 WHERE id = 0`)
		require.NoError(t, err)

		require.NoError(t, s.Unspend(ctx, spends))

		var stamped int
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM utxo WHERE txid = $1 AND mined_height = 0 AND block_id = 0`,
			root.TxIDChainHash()[:]).Scan(&stamped))
		require.Equal(t, 1, stamped)
	})

	t.Run("a lock left on it alone is read and cleared", func(t *testing.T) {
		s, ctx, _, parent, _ := netted(t)
		h := *parent.TxIDChainHash()
		require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{h}, true))

		state, err := s.ReadStuckFlags(ctx, h)
		require.NoError(t, err)
		require.True(t, state.Records[0].Locked)

		_, cleared, err := s.ClearStuckFlags(ctx, h, func(context.Context, *utxo.StuckFlagState) error { return nil })
		require.NoError(t, err)
		require.Len(t, cleared, 1)

		data := getPlaced(t, s, ctx, parent)
		require.False(t, data.Locked)
	})

	t.Run("Delete removes it", func(t *testing.T) {
		s, ctx, _, _, child := netted(t)

		require.NoError(t, s.Delete(ctx, child.TxIDChainHash()))
		require.Zero(t, rowCount(t, s, ctx, "tx_below", child))
		require.Zero(t, rowCount(t, s, ctx, "utxo", child))

		_, err := s.Get(ctx, child.TxIDChainHash())
		require.ErrorIs(t, err, errors.ErrTxNotFound)
	})

	t.Run("a spend-only unwind finds it held", func(t *testing.T) {
		s, ctx, root, parent, _ := netted(t)

		spent := []*utxo.Spend{{TxID: root.TxIDChainHash(), Vout: 0, SpendingData: spend.NewSpendingData(parent.TxIDChainHash(), 0)}}
		err := s.DeleteCompleteAndUnspend(ctx, parent.TxIDChainHash(), spent, false)
		unwindErr, ok := utxo.AsUnwindError(err)
		require.True(t, ok, "the unwind is refused, got %v", err)
		require.Equal(t, utxo.UnwindUnownedRecord, unwindErr.Outcome)
	})

	t.Run("a conflicting mark reaches it", func(t *testing.T) {
		s, ctx, _, parent, _ := netted(t)
		named := []chainhash.Hash{*parent.TxIDChainHash()}

		require.NoError(t, s.ensureSpendJournalPartition(ctx, later))

		tx, err := s.pool.Begin(ctx)
		require.NoError(t, err)

		defer func() { _ = tx.Rollback(context.Background()) }()

		// SetConflicting reads a transaction's inputs first and finds none for this record, so
		// its write is driven here.
		_, _, err = s.runConflictingPlan(ctx, tx, s.planConflicting(named, nil), true)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))

		data := getPlaced(t, s, ctx, parent)
		require.True(t, data.Conflicting)
	})
}

// sqlRecorder keeps the text of every statement a pool sends while on, numbers replaced, since a
// floor or a partition is written into the text.
type sqlRecorder struct {
	mu    sync.Mutex
	on    bool
	texts []string
}

var sqlNumber = regexp.MustCompile(`[0-9]+`)

func (r *sqlRecorder) record(sql string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.on {
		r.texts = append(r.texts, sqlNumber.ReplaceAllString(sql, "N"))
	}
}

func (r *sqlRecorder) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	r.record(data.SQL)

	return ctx
}

func (r *sqlRecorder) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (r *sqlRecorder) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

func (r *sqlRecorder) TraceBatchQuery(_ context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	r.record(data.SQL)
}

func (r *sqlRecorder) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// recorded is the distinct statements the pool sends while fn runs, sorted.
func (r *sqlRecorder) recorded(fn func()) []string {
	r.mu.Lock()
	r.on, r.texts = true, nil
	r.mu.Unlock()

	fn()

	r.mu.Lock()
	defer r.mu.Unlock()

	r.on = false
	slices.Sort(r.texts)

	return slices.Compact(r.texts)
}

// A database written below lanes keeps its tx_mined rows readable and guarded after the switch, and
// once the prune pass drops their partitions the store runs the statements of one that had none.
func TestLanesReadsRecordsFromBeforeTheSwitch(t *testing.T) {
	const (
		height = 900
		half   = 950
		later  = 945_100
		tip    = 1_000_000
	)

	recorder := &sqlRecorder{}
	poolTracer = recorder

	t.Cleanup(func() { poolTracer = nil })

	// sent is the statements of a list write and of the reads and flag writes of its transaction.
	sent := func(s *Store, token byte) []string {
		ctx := context.Background()
		root := mkTx(t, 1, 40_000+uint64(token))
		_, err := s.Create(ctx, root, tip)
		require.NoError(t, err)

		tx := childOf(t, root, 0)

		at := height + uint32(token)

		return recorder.recorded(func() {
			_, err := s.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{tx}), at, belowOptions(at, token)...)
			require.NoError(t, err)

			_ = getPlaced(t, s, ctx, tx)
			_, err = s.ReadLaneWindow(ctx, utxo.LaneWindow{FromHeight: 1}, func([]utxo.LaneWindowRecord) error { return nil })
			require.NoError(t, err)
			require.NoError(t, s.BatchDecorate(ctx, []*utxo.UnresolvedMetaData{{Hash: *tx.TxIDChainHash()}}, fields.Fee))
			require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, true))
			require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, false))

			unmined, err := s.GetUnminedTxIterator()
			require.NoError(t, err)
			_, err = unmined.Next(ctx)
			require.NoError(t, err)
			require.NoError(t, unmined.Close())

			conflicting, err := s.GetConflictingTxIterator()
			require.NoError(t, err)
			_, err = conflicting.Next(ctx)
			require.NoError(t, err)
			require.NoError(t, conflicting.Close())

			scan, err := s.ScanInconsistentUnminedTxs()
			require.NoError(t, err)
			_, err = scan.Next(ctx)
			require.NoError(t, err)
			require.NoError(t, scan.Close())
		})
	}

	shadow, ctx := newTestStoreWith(t, func(ts *settings.Settings) {
		ts.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		ts.UtxoStore.NettedBelowWorkers = 1
	})
	require.NoError(t, shadow.PrepareLaneSchema(ctx))

	source := &belowSource{lane: 5}

	open := func(from *Store, step settings.LaneMigration) *Store {
		ts := *from.settings
		ts.UtxoStore.LaneMigration = step

		dsn := storeDSN(t, from)
		u, err := url.Parse(dsn)
		require.NoError(t, err)

		s, err := New(ctx, ulogger.TestLogger{}, &ts, u)
		require.NoError(t, err)
		closeOnCleanup(t, s)
		rememberDSN(t, s, dsn)
		s.SetLanePositionSource(source)

		return s
	}

	// Opened again, as a process is after the schema was prepared, so coins keep their position.
	shadow = open(shadow, settings.LaneMigrationShadow)

	roots := []*bt.Tx{mkTx(t, 1, 30_000), mkTx(t, 1, 31_000), mkTx(t, 1, 32_000)}
	for _, root := range roots {
		_, err := shadow.Create(ctx, root, 500)
		require.NoError(t, err)
	}

	// A whole block below the checkpoint, its child's output left unspent.
	parent := childOf(t, roots[0], 0)
	child := childOf(t, parent, 0)
	_, err := shadow.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{parent, child}), height, belowOptions(height, 1)...)
	require.NoError(t, err)

	// A block the node stopped in the middle of: the first transaction is written, the second is not.
	written := childOf(t, roots[1], 0)
	unwritten := childOf(t, written, 0)

	withNettedBelowChunkTxs(t, 1)
	nettedBelowFault = func(chunk []int) error {
		if chunk[0] == 1 {
			return errors.NewProcessingError("stopped")
		}

		return nil
	}

	t.Cleanup(func() { nettedBelowFault = nil })

	_, err = shadow.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{written, unwritten}), half, belowOptions(half, 1)...)
	require.Error(t, err)
	require.Equal(t, 1, rowCount(t, shadow, ctx, "tx_mined", written))

	nettedBelowFault = nil

	above := childOf(t, roots[2], 0)
	// A create outside a list takes the position its caller gives.
	_, err = shadow.Create(ctx, above, later, minedAt(later, 9), utxo.WithLanePosition(lane.Pack(6, 1)))
	require.NoError(t, err)
	require.NoError(t, shadow.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash(), *above.TxIDChainHash()}, true))

	// Stored unmined, locked, then mined: it has an identity row and a tx_mined row.
	pending := mkTx(t, 1, 33_000)
	_, err = shadow.Create(ctx, pending, 500)
	require.NoError(t, err)
	_, err = shadow.SetMinedMulti(ctx, []*chainhash.Hash{pending.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 11, BlockHeight: later, OnLongestChain: true})
	require.NoError(t, err)
	require.NoError(t, shadow.SetLocked(ctx, []chainhash.Hash{*pending.TxIDChainHash()}, true))

	stored := []*bt.Tx{parent, child, written, above}
	positions := make([]int64, len(stored))

	for i, tx := range stored[:3] {
		require.NoError(t, shadow.pool.QueryRow(ctx, `SELECT lane_position FROM tx_mined WHERE txid = $1`,
			tx.TxIDChainHash()[:]).Scan(&positions[i]))
	}

	s := open(shadow, settings.LaneMigrationLanes)
	s.SetLaneFloorSource(&belowFloorSource{})
	require.True(t, s.oldMined.Load())

	for i, tx := range stored[:3] {
		data := getPlaced(t, s, ctx, tx)
		require.NotEmpty(t, data.BlockIDs, "transaction %d keeps its block", i)
		require.Equal(t, lane.FromSigned(positions[i]), data.LanePosition, "transaction %d", i)
	}

	// The half-written block offered again, then the whole one: nothing is written twice.
	_, err = s.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{written, unwritten}), half, belowOptions(half, 2)...)
	require.NoError(t, err)
	_, err = s.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{parent, child}), height, belowOptions(height, 2)...)
	require.NoError(t, err)

	for i, tx := range []*bt.Tx{parent, child, written} {
		require.Equal(t, 1, rowCount(t, s, ctx, "tx_mined", tx), "transaction %d", i)
		require.Zero(t, rowCount(t, s, ctx, "tx_below", tx), "transaction %d", i)
	}

	require.Equal(t, 1, rowCount(t, s, ctx, "tx_below", unwritten))
	require.Zero(t, rowCount(t, s, ctx, "utxo", written))
	require.Equal(t, 1, rowCount(t, s, ctx, "utxo", child))
	require.Equal(t, 1, rowCount(t, s, ctx, "utxo", unwritten))

	// A stored txid cannot be created again, by any route.
	for _, route := range createRoutes() {
		var opts []utxo.CreateOption
		if route.spends {
			opts = append(opts, utxo.WithCreateOnly())
		}

		require.ErrorIs(t, route.create(t, s, ctx, written, later, opts...), errors.ErrTxExists, route.name)
	}

	for i, tx := range stored {
		_, err = s.Create(ctx, tx, later)
		require.ErrorIs(t, err, errors.ErrTxExists, "transaction %d", i)
		_, err = s.Create(ctx, tx, later, minedAt(later, 10))
		require.ErrorIs(t, err, errors.ErrTxExists, "transaction %d with a block", i)
	}

	require.True(t, getPlaced(t, s, ctx, child).Locked)
	require.True(t, getPlaced(t, s, ctx, above).Locked)
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash(), *above.TxIDChainHash()}, false))
	require.False(t, getPlaced(t, s, ctx, child).Locked)
	require.False(t, getPlaced(t, s, ctx, above).Locked)
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*above.TxIDChainHash()}, true))

	items := []*utxo.UnresolvedMetaData{{Hash: *parent.TxIDChainHash()}, {Hash: *written.TxIDChainHash(), Idx: 1}}
	require.NoError(t, s.BatchDecorate(ctx, items, fields.Fee, fields.BlockIDs))

	for _, item := range items {
		require.NoError(t, item.Err)
		require.NotEmpty(t, item.Data.BlockIDs)
	}

	// A spend-only unwind finds the old record held.
	err = s.DeleteCompleteAndUnspend(ctx, parent.TxIDChainHash(), []*utxo.Spend{{
		TxID: roots[0].TxIDChainHash(), Vout: 0, SpendingData: spend.NewSpendingData(parent.TxIDChainHash(), 0),
	}}, false)
	unwindErr, ok := utxo.AsUnwindError(err)
	require.True(t, ok, "the unwind is refused, got %v", err)
	require.Equal(t, utxo.UnwindUnownedRecord, unwindErr.Outcome)

	// An unspend takes the lock from the old record.
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*above.TxIDChainHash()}, false))
	_, spends, err := s.SpendAndCreate(ctx, childOf(t, above, 0), later)
	require.NoError(t, err)
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*above.TxIDChainHash()}, true))
	require.NoError(t, s.Unspend(ctx, spends))

	var flags int16
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT flags FROM utxo WHERE txid = $1`, above.TxIDChainHash()[:]).Scan(&flags))
	require.NotZero(t, flags&FlagLocked, "the restored coin is locked")

	// A lock left on a record with no coin is read and cleared.
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*written.TxIDChainHash()}, true))
	state, err := s.ReadStuckFlags(ctx, *written.TxIDChainHash())
	require.NoError(t, err)
	require.True(t, state.Records[0].Locked)
	_, cleared, err := s.ClearStuckFlags(ctx, *written.TxIDChainHash(),
		func(context.Context, *utxo.StuckFlagState) error { return nil })
	require.NoError(t, err)
	require.Len(t, cleared, 1)
	require.False(t, getPlaced(t, s, ctx, written).Locked)

	// Mark-on releases a lock that covers an identity row and an old record.
	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*pending.TxIDChainHash()}, true))

	var locked int
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1 AND flags & $2 <> 0`,
		pending.TxIDChainHash()[:], FlagLocked).Scan(&locked))
	require.Zero(t, locked)

	require.NoError(t, s.Delete(ctx, child.TxIDChainHash()))
	require.Zero(t, rowCount(t, s, ctx, "tx_mined", child))

	beforeDrop := sent(s, 2)

	for range 3 {
		pruneAt(t, s, ctx, tip, tip)
	}

	require.False(t, s.oldMined.Load())

	// A block whose tx_mined partition dropped is refused, as below lanes.
	_, err = s.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{written, unwritten}), half, belowOptions(half, 7)...)
	require.ErrorContains(t, err, "is in a dropped partition")
	require.Equal(t, 1, rowCount(t, s, ctx, "utxo", unwritten))
	require.Zero(t, rowCount(t, s, ctx, "utxo", written))

	// The same writes and reads on this store and on one that was never below lanes.
	clean, _, _ := newBelowStore(t, 1_000)
	clean.SetLanePositionSource(source)
	require.False(t, clean.oldMined.Load())

	// The first call of each makes the partitions it needs, so the second is compared.
	_, _ = sent(clean, 3), sent(s, 4)
	want := sent(clean, 5)
	got := sent(s, 6)
	require.Equal(t, want, got)

	// The statements only an old record needs are sent while there are some, and not after.
	for name, stmt := range map[string]string{
		"SetLocked": inline(setLockedMinedSQL, lit{4, 0}), "Get": inline(minedByTxidLaneSQL, lit{2, 0}, litBool(3, false)),
		"unmined iterator": unminedLaneSQL, "conflicting iterator": conflictingSQL, "consistency scan": inconsistentUnminedSQL,
		"lane window": laneWindowBlockIDsSQL,
	} {
		text := sqlNumber.ReplaceAllString(stmt, "N")
		require.Contains(t, beforeDrop, text, name)
		require.NotContains(t, got, text, name)
	}

}

// A lanes store whose width is not recorded yet gives up when another holds the schema's lock or the
// width's row, rather than waiting for it for ever.
func TestLanesOpenBoundsItsSchemaLockWait(t *testing.T) {
	for name, hold := range map[string]string{
		"the schema's lock held":         fmt.Sprintf(`SELECT pg_advisory_xact_lock(%d, %d)`, partitionLockKey1, partitionLockKey2("tx_below")),
		"the width's row being inserted": `INSERT INTO tx_below_state (id, width) VALUES (0, 8)`,
	} {
		t.Run(name, func(t *testing.T) {
			s, ctx, _ := newBelowStore(t, 8)

			_, err := s.pool.Exec(ctx, `DELETE FROM tx_below_state`)
			require.NoError(t, err)

			holder, err := s.pool.Begin(ctx)
			require.NoError(t, err)

			defer func() { _ = holder.Rollback(ctx) }()

			_, err = holder.Exec(ctx, hold)
			require.NoError(t, err)

			bounded, cancel := context.WithTimeout(ctx, widthsLockTimeout+15*time.Second)
			defer cancel()

			require.ErrorContains(t, s.openBelow(bounded), "SQLSTATE 55P03")
		})
	}
}

// Once its schema and width are there a lanes store opens with no DDL and no insert, so a running
// pass or write does not hold it up.
func TestLanesReopenWaitsOnNothing(t *testing.T) {
	for name, hold := range map[string]string{
		"an update of the state row": `UPDATE tx_below_state SET refused_height = refused_height`,
		"a block's row being written": `INSERT INTO applied_block (height, block_hash, chunk_size, chunk_count)
			VALUES (1, sha256('open'::bytea), 0, 0)`,
	} {
		t.Run(name, func(t *testing.T) {
			s, ctx, _ := newBelowStore(t, 8)
			holder, err := s.pool.Begin(ctx)
			require.NoError(t, err)

			defer func() { _ = holder.Rollback(ctx) }()

			_, err = holder.Exec(ctx, hold)
			require.NoError(t, err)

			bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()

			require.NoError(t, s.openBelow(bounded))
			require.Equal(t, belowWidthFor(s.settings.GetUtxoStoreBlockHeightRetention()), s.belowWidth, "the recorded width")
		})
	}
}
