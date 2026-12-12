package utxoset

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// runCreateBatch drives the batch callback directly, so the assertions are about what one
// flush does rather than about when the batcher decides to flush.
func runCreateBatch(t *testing.T, s *Store, height uint32, txs ...*bt.Tx) []createResult {
	t.Helper()

	items := make([]*createItem, 0, len(txs))

	for _, tx := range txs {
		items = append(items, &createItem{
			tx:          tx,
			blockHeight: height,
			options:     &utxo.CreateOptions{},
			done:        make(chan createResult, 1),
		})
	}

	s.sendCreateBatch(items)

	out := make([]createResult, 0, len(items))
	for _, it := range items {
		out = append(out, <-it.done)
	}

	return out
}

// countRows is the row count of one table, read straight from the pool.
func countRows(t *testing.T, s *Store, ctx context.Context, table string) int {
	t.Helper()

	var n int
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM `+table).Scan(&n))

	return n
}

// TestCreateBatchClaimsARepeatedTransactionOnce covers the case a batch built around array
// parameters can silently get wrong: the same transaction offered twice in ONE flush.
//
// Only the first offer may store anything. The second must come back as ErrTxExists, exactly
// as it would had the two arrived in separate batches, and it must not write a second body
// row or a second set of UTXOs.
func TestCreateBatchClaimsARepeatedTransactionOnce(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	first := mkTx(t, 2, 5000)
	second := mkTx(t, 3, 6000)

	res := runCreateBatch(t, s, 100, first, second, first)

	require.NoError(t, res[0].err, "the first offer stores the transaction")
	require.NoError(t, res[1].err, "an unrelated transaction in the same batch is unaffected")
	require.True(t, errors.Is(res[2].err, errors.ErrTxExists),
		"the repeat must report ErrTxExists, got %v", res[2].err)

	require.Equal(t, 2, countRows(t, s, ctx, "tx_ident"))
	require.Equal(t, 2, countRows(t, s, ctx, "tx_body"))
	require.Equal(t, 5, countRows(t, s, ctx, "utxo"), "2 outputs plus 3, each stored once")
}

// TestCreateBatchReportsATransactionTheStoreAlreadyHolds is the same rule across flushes:
// one item already stored must not spoil the rest of its batch, and must not duplicate its
// own UTXOs.
func TestCreateBatchReportsATransactionTheStoreAlreadyHolds(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	held := mkTx(t, 2, 5000)
	fresh := mkTx(t, 4, 7000)

	_, err := s.Create(ctx, held, 100)
	require.NoError(t, err)

	res := runCreateBatch(t, s, 100, held, fresh)

	require.True(t, errors.Is(res[0].err, errors.ErrTxExists),
		"the held transaction must report ErrTxExists, got %v", res[0].err)
	require.NoError(t, res[1].err, "the fresh transaction in the same batch must still store")

	require.Equal(t, 2, countRows(t, s, ctx, "tx_ident"))
	require.Equal(t, 2, countRows(t, s, ctx, "tx_body"))
	require.Equal(t, 6, countRows(t, s, ctx, "utxo"), "2 outputs plus 4, each stored once")
}

// TestCreateBatchWritesItsNewRowsByCopy pins why the create path uses COPY: a heap insert record per
// row is what capped the store's WAL, and COPY writes one per page. On each schema a batch's new
// rows must reach the WAL as multi-inserts, even beside a transaction the store already holds.
func TestCreateBatchWritesItsNewRowsByCopy(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(t *testing.T) (*Store, context.Context)
	}{
		{"no lane columns", newTestStore},
		{"lane identity columns", newLaneStore},
		{"lane identity and parent columns", func(t *testing.T) (*Store, context.Context) {
			s, ctx := newLaneCopyStore(t)
			s.laneCoinColumn = false

			return s, ctx
		}},
		{"lane identity and coin columns", func(t *testing.T) (*Store, context.Context) {
			s, ctx := newLaneCopyStore(t)
			s.laneParentColumn = false

			return s, ctx
		}},
		{"every lane column", newLaneCopyStore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := tc.open(t)

			known := mkTx(t, 2, 9_999)
			for _, r := range runCreateBatch(t, s, 100, known) {
				require.NoError(t, r.err)
			}

			txs := make([]*bt.Tx, 0, 65)
			for i := range 64 {
				txs = append(txs, mkTx(t, 2, uint64(10_000+i))) //nolint:gosec // a small test index
			}

			txs = append(txs, known)

			var res []createResult

			got := heapInserts(t, s, ctx, func() { res = runCreateBatch(t, s, 100, txs...) },
				"tx_ident", "tx_body", "utxo")

			for _, r := range res[:64] {
				require.NoError(t, r.err)
			}

			require.True(t, errors.Is(res[64].err, errors.ErrTxExists), "the stored transaction, got %v", res[64].err)

			for table, n := range got {
				require.Zero(t, n.row, "%s rows were written one record per row", table)
				require.Positive(t, n.multi, "%s rows were not written by multi-insert", table)
			}

			require.Equal(t, 65, countRows(t, s, ctx, "tx_ident"))
			require.Equal(t, 65, countRows(t, s, ctx, "tx_body"))
			require.Equal(t, 130, countRows(t, s, ctx, "utxo"))
		})
	}
}

// plantIdentity writes tx's identity row straight from the pool, without the advisory lock every
// create takes: the writer the claim's COPY fallback exists for.
func plantIdentity(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx) {
	t.Helper()

	txid := hashBytes(tx)

	_, err := s.pool.Exec(ctx, `INSERT INTO tx_ident (leaf, txid, created_height, off_chain_since, size_in_bytes, flags)
	                            VALUES ($1, $2, 7, 7, 1, 0)`, LeafFor(txid), txid)
	require.NoError(t, err)
}

// TestCreateClaimFallsBackWhenItsCopyCollides plants an identity row between the claim's probe and
// its COPY. The claim must rerun on ON CONFLICT DO NOTHING and answer ErrTxExists for that
// transaction alone, keeping the rest of the batch and the spends in its database transaction.
func TestCreateClaimFallsBackWhenItsCopyCollides(t *testing.T) {
	stores := []struct {
		name string
		open func(*testing.T) (*Store, context.Context)
	}{
		{"plain", newTestStore},
		{"every lane column", newLaneCopyStore},
	}

	for _, store := range stores {
		for _, path := range []string{"create batch", "spend and create"} {
			t.Run(store.name+"/"+path, func(t *testing.T) {
				s, ctx := store.open(t)

				parent := mkTx(t, 1, 5_000)
				_, err := s.Create(ctx, parent, 100)
				require.NoError(t, err)

				target := childOf(t, parent, 0)
				other := mkTx(t, 2, 6_000)

				s.beforeClaimCopy = func() { plantIdentity(t, s, ctx, target) }
				fallbacksBefore := testutil.ToFloat64(copyFallbacks.WithLabelValues("tx_ident"))

				var targetErr error

				if path == "create batch" {
					res := runCreateBatch(t, s, 200, target, other)
					targetErr = res[0].err
					require.NoError(t, res[1].err, "the other transaction in the batch must still store")
					require.True(t, identExists(t, s, ctx, other), "the other transaction's identity must be stored")

					var outputs int
					require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, hashBytes(other)).Scan(&outputs))
					require.Equal(t, 2, outputs, "the other transaction's outputs must be stored")

					var bodies int
					require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_body WHERE txid = $1`, hashBytes(other)).Scan(&bodies))
					require.Equal(t, 1, bodies, "the other transaction's body must be stored")
				} else {
					var spends []*utxo.Spend

					_, spends, targetErr = s.SpendAndCreate(ctx, target, 200)
					require.Len(t, spends, 1, "the spend stays in the transaction the claim rolled back inside")
					var live int
					require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, hashBytes(parent)).Scan(&live))
					require.Zero(t, live, "the parent output must be spent")
				}

				require.True(t, errors.Is(targetErr, errors.ErrTxExists), "want ErrTxExists, got %v", targetErr)
				require.Equal(t, int64(1), s.claimCopyFallbacks.Swap(0), "the collision must take the fallback once")
				require.Equal(t, fallbacksBefore+1, testutil.ToFloat64(copyFallbacks.WithLabelValues("tx_ident")), "the fallback metric must count it")

				var size int32
				require.NoError(t, s.pool.QueryRow(ctx, `SELECT size_in_bytes FROM tx_ident WHERE txid = $1`,
					hashBytes(target)).Scan(&size))
				require.Equal(t, int32(1), size, "the planted row must be the one left")
				var bodies int
				require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_body WHERE txid = $1`, hashBytes(target)).Scan(&bodies))
				require.Zero(t, bodies, "no body for a transaction the claim did not take")
			})
		}
	}
}

// TestIdentityRowIsTheSameByCopyAndByClaim writes one plan's identity row by the claim statement,
// then, after deleting it, by the COPY. The rows must match column for column, so the row built in
// Go and the row built in SQL cannot drift apart.
func TestIdentityRowIsTheSameByCopyAndByClaim(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(t *testing.T) (*Store, context.Context)
	}{
		{"no lane columns", newTestStore},
		{"lane identity columns", newLaneStore},
		{"every lane column", newLaneCopyStore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := tc.open(t)

			parent := mkTx(t, 1, 62_000)
			tx := childOf(t, parent, 0)

			p := s.planCreates([]*createItem{{tx: tx, blockHeight: 300, options: &utxo.CreateOptions{
				LanePosition: lane.Pack(11, 3), ParentLanePositions: []uint64{lane.Pack(11, 1)},
			}}})

			row := func() string {
				var out string
				require.NoError(t, s.pool.QueryRow(ctx, `SELECT row_to_json(i)::text FROM tx_ident i WHERE txid = $1`, hashBytes(tx)).Scan(&out))

				return out
			}

			claimTx, err := s.pool.Begin(ctx)
			require.NoError(t, err)

			_, err = claimTx.Exec(ctx, "SAVEPOINT "+claimSavepoint)
			require.NoError(t, err)

			_, claim := s.identClaimForms()
			claimed, err := s.claimOnConflict(ctx, claimTx, claim, s.identClaimArgs(p))
			require.NoError(t, err)
			require.Len(t, claimed, 1)
			require.NoError(t, claimTx.Commit(ctx))

			byClaim := row()

			_, err = s.pool.Exec(ctx, `DELETE FROM tx_ident WHERE txid = $1`, hashBytes(tx))
			require.NoError(t, err)

			copyTx, err := s.pool.Begin(ctx)
			require.NoError(t, err)

			_, err = copyTx.CopyFrom(ctx, pgx.Identifier{"tx_ident"}, s.identCopyColumns(), pgx.CopyFromRows(s.identCopyRows(p, claimed)))
			require.NoError(t, err)
			require.NoError(t, copyTx.Commit(ctx))

			require.Equal(t, byClaim, row())
		})
	}
}

// TestCreateClaimReleasesItsSavepoint checks the claim releases its savepoint on both of its paths,
// so a database transaction carries no open subtransaction past the claim.
func TestCreateClaimReleasesItsSavepoint(t *testing.T) {
	for _, path := range []string{"copy", "fallback"} {
		t.Run(path, func(t *testing.T) {
			s, ctx := newTestStore(t)

			tx := mkTx(t, 1, 7_000)
			if path == "fallback" {
				s.beforeClaimCopy = func() { plantIdentity(t, s, ctx, tx) }
			}

			require.NoError(t, s.ensureTxBodyPartition(ctx, 200))

			plan := s.planCreates([]*createItem{{tx: tx, blockHeight: 200, options: &utxo.CreateOptions{}}})

			dbTx, err := s.pool.Begin(ctx)
			require.NoError(t, err)

			defer func() { _ = dbTx.Rollback(ctx) }()

			require.NoError(t, s.lockTxids(ctx, dbTx, plan.txids))
			require.NoError(t, s.runCreatePlan(ctx, dbTx, plan))

			_, err = dbTx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+claimSavepoint)
			require.ErrorContains(t, err, "3B001", "the claim must have released its savepoint")

			if path == "fallback" {
				require.Equal(t, int64(1), s.claimCopyFallbacks.Swap(0), "the collision must take the fallback")
			}
		})
	}
}

// TestConcurrentCreateBatchesClaimEachTransactionOnce races eight batches of the same transactions.
// The advisory lock makes the claim's probe exact, so each transaction is stored once, every other
// offer answers ErrTxExists, and no COPY collides (the store's cleanup checks the fallback count).
func TestConcurrentCreateBatchesClaimEachTransactionOnce(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	txs := make([]*bt.Tx, 0, 32)
	for i := range 32 {
		txs = append(txs, mkTx(t, 2, uint64(20_000+i))) //nolint:gosec // a small test index
	}

	const racers = 8

	results := make([][]createResult, racers)

	var wg sync.WaitGroup

	for r := range racers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			// Each racer offers the batch in its own order, so the batches meet in every order.
			order := slices.Clone(txs)
			rand.New(rand.NewPCG(uint64(r), 1)).Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] }) //nolint:gosec // test ordering

			res := runCreateBatch(t, s, 100, order...)

			byTx := make([]createResult, len(txs))
			for i, tx := range order {
				byTx[slices.Index(txs, tx)] = res[i]
			}

			results[r] = byTx
		}()
	}

	wg.Wait()

	for i := range txs {
		stored := 0

		for r := range racers {
			switch err := results[r][i].err; {
			case err == nil:
				stored++
			default:
				require.True(t, errors.Is(err, errors.ErrTxExists), "racer %d, tx %d: %v", r, i, err)
			}
		}

		require.Equal(t, 1, stored, "tx %d must be stored by exactly one racer", i)
	}

	require.Equal(t, 32, countRows(t, s, ctx, "tx_ident"))
	require.Equal(t, 32, countRows(t, s, ctx, "tx_body"))
	require.Equal(t, 64, countRows(t, s, ctx, "utxo"))
}

// TestUTXOCopySourceEncodesLikeTheArraysItReplaced pins that the UTXO COPY's rows are the plan's
// outputs field for field, and that pgx encodes them with no more allocations than binding the
// plan's arrays to the INSERT did.
func TestUTXOCopySourceEncodesLikeTheArraysItReplaced(t *testing.T) {
	const outputs = 256

	p := &createPlan{}
	lanes := map[string]any{}

	for c := range outputs {
		id := []byte{byte(c), byte(c >> 8)}
		lanes[string(id)] = int64(c + 1)
		p.utxoTxids = append(p.utxoTxids, id)
		p.utxoSats = append(p.utxoSats, int64(100_000+c))
		p.utxoHeights = append(p.utxoHeights, int32(900_000+c))     //nolint:gosec // a small test index
		p.utxoSpendable = append(p.utxoSpendable, int32(900_100+c)) //nolint:gosec // a small test index
		p.utxoLeaves = append(p.utxoLeaves, int16(c%64))            //nolint:gosec // a small test index
		p.utxoFlags = append(p.utxoFlags, int16(c%2))               //nolint:gosec // a small test index
		p.utxoUkeys = append(p.utxoUkeys, [16]byte{byte(c), 1})
		p.utxoScripts = append(p.utxoScripts, []byte{0x51, byte(c)})
	}

	oids := []uint32{pgtype.Int8OID, pgtype.Int4OID, pgtype.Int4OID, pgtype.Int4OID, pgtype.Int4OID,
		pgtype.Int2OID, pgtype.Int2OID, pgtype.UUIDOID, pgtype.ByteaOID, pgtype.ByteaOID, pgtype.Int8OID}
	m := pgtype.NewMap()
	buf := make([]byte, 0, 1<<20)

	arrayAllocs := testing.AllocsPerRun(4, func() {
		buf = buf[:0]
		for i, arr := range []any{p.utxoSats, p.utxoHeights, p.utxoSpendable, p.utxoLeaves, p.utxoFlags,
			p.utxoUkeys, p.utxoTxids, p.utxoScripts} {
			buf, _ = m.Encode([]uint32{pgtype.Int8ArrayOID, pgtype.Int4ArrayOID, pgtype.Int4ArrayOID,
				pgtype.Int2ArrayOID, pgtype.Int2ArrayOID, pgtype.UUIDArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaArrayOID}[i],
				pgx.BinaryFormatCode, arr, buf)
		}
	})

	for _, withLane := range []bool{false, true} {
		src := newUTXOCopySource(p, lanes, withLane)

		for c := 0; src.Next(); c++ {
			vals, err := src.Values()
			require.NoError(t, err)
			want := []any{p.utxoSats[c], p.utxoHeights[c], p.utxoSpendable[c], int32(0), int32(0),
				p.utxoLeaves[c], p.utxoFlags[c], p.utxoUkeys[c], p.utxoTxids[c], p.utxoScripts[c]}
			if withLane {
				want = append(want, int64(c+1))
			}
			require.Equal(t, want, vals, "lane=%v: output %d", withLane, c)
		}

		copyAllocs := testing.AllocsPerRun(4, func() {
			buf = buf[:0]
			src.next = 0
			for src.Next() {
				vals, _ := src.Values()
				for j, v := range vals {
					buf, _ = m.Encode(oids[j], pgx.BinaryFormatCode, v, buf)
				}
			}
		})

		require.LessOrEqual(t, copyAllocs, arrayAllocs*1.1+16,
			"lane=%v: encoding the COPY rows allocated more than binding the arrays", withLane)
	}
}

// TestCreateWaitsForAnInFlightDeleteOfTheSameTransaction recreates a spent-out transaction while
// a delete of it has not committed. Delete takes no transaction lock, so the claim must wait for it
// as ON CONFLICT DO NOTHING did: created again if the delete commits, a repeat if it rolls back.
func TestCreateWaitsForAnInFlightDeleteOfTheSameTransaction(t *testing.T) {
	for _, withBlock := range []bool{false, true} {
		for _, commit := range []bool{true, false} {
			name := map[bool]string{true: "delete commits", false: "delete rolls back"}[commit]
			if withBlock {
				name = "with a block/" + name
			}

			t.Run(name, func(t *testing.T) {
				s, ctx := newTestStore(t)
				require.NoError(t, s.SetBlockHeight(100))

				parent := mkTx(t, 2, 8_000)
				_, err := s.Create(ctx, parent, 100)
				require.NoError(t, err)

				_, _, err = s.SpendAndCreate(ctx, spendParentTx(t, parent, nil, 1_000, 0, 1), 100)
				require.NoError(t, err)

				coins := func() int {
					var n int
					require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM utxo WHERE txid = $1`, hashBytes(parent)).Scan(&n))

					return n
				}
				require.Zero(t, coins(), "the parent must be spent out, so only its identity row stops the claim")

				var opts []utxo.CreateOption
				if withBlock {
					opts = append(opts, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1_000_001}))
				}

				err = besideHeldDelete(t, s, ctx, func(held pgx.Tx) {
					require.NoError(t, s.deleteIn(ctx, held, []chainhash.Hash{*parent.TxIDChainHash()}))
				}, commit, func() error {
					_, err := s.Create(ctx, parent, 100, opts...)
					return err
				})

				if commit {
					require.NoError(t, err, "the delete committed, so the create must store the transaction")
					require.Equal(t, 2, coins())
				} else {
					require.True(t, errors.Is(err, errors.ErrTxExists), "got %v", err)
					require.Zero(t, coins())
				}

				require.True(t, identExists(t, s, ctx, parent))
				require.Zero(t, s.claimCopyFallbacks.Load(), "a skipped claim is not a COPY collision")
			})
		}
	}
}

// TestCreateBesideAMineOfItsTransactionsDoesNotDeadlock holds one transaction's identity row, as a
// mine's lock release does, and then records the block on the other, which the create also records.
// The create must not hold that containment row while it waits for the identity row.
func TestCreateBesideAMineOfItsTransactionsDoesNotDeadlock(t *testing.T) {
	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(100))

	spentOut := mkTx(t, 2, 8_100)
	_, err := s.Create(ctx, spentOut, 100)
	require.NoError(t, err)

	_, _, err = s.SpendAndCreate(ctx, spendParentTx(t, spentOut, nil, 1_000, 0, 1), 100)
	require.NoError(t, err)

	known := mkTx(t, 1, 8_200)
	_, err = s.Create(ctx, known, 100)
	require.NoError(t, err)

	block := utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1_000_001}

	held, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = held.Rollback(ctx) }()

	_, err = held.Exec(ctx, `UPDATE tx_ident SET flags = flags WHERE txid = $1`, hashBytes(spentOut))
	require.NoError(t, err)

	items := []*createItem{
		{tx: spentOut, blockHeight: 100, options: &utxo.CreateOptions{}, done: make(chan createResult, 1)},
		{tx: known, blockHeight: 100, options: &utxo.CreateOptions{MinedBlockInfos: []utxo.MinedBlockInfo{block}}, done: make(chan createResult, 1)},
	}

	batchDone := make(chan struct{})

	go func() {
		s.sendCreateBatch(items)
		close(batchDone)
	}()

	waitForALockWait(t, s, ctx)

	group := leafGroups([][]byte{hashBytes(known)})[0]

	_, err = held.Exec(ctx, s.recordMinedForm(), group.leaf, [][]byte{hashBytes(known)},
		int32(block.BlockHeight), int32(block.BlockID), int32(0), s.lookupFloor(), FlagLocked)
	require.NoError(t, err, "the mine's containment row must not deadlock against the create")
	require.NoError(t, held.Commit(ctx))

	<-batchDone

	spentOutErr, knownErr := (<-items[0].done).err, (<-items[1].done).err
	require.True(t, errors.Is(spentOutErr, errors.ErrTxExists), "the spent-out transaction is still held by its identity row, got %v", spentOutErr)
	require.True(t, errors.Is(knownErr, errors.ErrTxExists), "the known transaction is already stored, got %v", knownErr)
	require.Equal(t, 1, countWhere(t, s, ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1 AND block_id = 77`, hashBytes(known)))
}

// TestIsUniqueViolationOnMatchesOnlyTheTableAndItsPartitions pins which unique violations a COPY
// fallback absorbs: its own table's and its partitions', not a table that shares its prefix.
func TestIsUniqueViolationOnMatchesOnlyTheTableAndItsPartitions(t *testing.T) {
	for _, tc := range []struct {
		code, relation, table string
		want                  bool
	}{
		{"23505", "tx_mined", "tx_mined", true},
		{"23505", "tx_mined_w42", "tx_mined", true},
		{"23505", "tx_ident_l3", "tx_ident", true},
		{"23505", "tx_mined_floor", "tx_mined", false},
		{"23505", "tx_mined_stamped", "tx_mined", false},
		{"23505", "tx_mined_w", "tx_mined", false},
		{"23505", "tx_mined_42", "tx_mined", false},
		{"23505", "tx_ident_l3", "tx_mined", false},
		{"23503", "tx_mined_w42", "tx_mined", false},
	} {
		err := &pgconn.PgError{Code: tc.code, TableName: tc.relation}
		require.Equal(t, tc.want, isUniqueViolationOn(err, tc.table), "%s on %s, asking about %s", tc.code, tc.relation, tc.table)
	}
}
