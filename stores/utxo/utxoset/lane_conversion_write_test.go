package utxoset

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// laneConversionPool opens the conversion's pool on a test store's database.
func laneConversionPool(t *testing.T, ctx context.Context, s *Store) *pgxpool.Pool {
	t.Helper()

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	storeURL, err := url.Parse(dsn.(string))
	require.NoError(t, err)

	pool, err := OpenLaneConversionPool(ctx, storeURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return pool
}

// testCoinPositions is a CoinSource's positions by txid.
type testCoinPositions map[chainhash.Hash]uint64

func (p testCoinPositions) Position(txid chainhash.Hash) (uint64, bool) {
	position, ok := p[txid]
	return position, ok
}

func (p testCoinPositions) Len() int { return len(p) }

// source gives the positions of the transactions in a partition, as the conversion's source does.
func (p testCoinPositions) source(_ context.Context, leaf int16) (CoinPositions, error) {
	out := testCoinPositions{}

	for txid, position := range p {
		if LeafFor(txid[:]) == leaf {
			out[txid] = position
		}
	}

	return out, nil
}

// countingPositions counts the lookups made of each txid, as the source's callers may make them at once.
type countingPositions struct {
	CoinPositions
	mu      *sync.Mutex
	lookups map[chainhash.Hash]int
}

func (c countingPositions) Position(txid chainhash.Hash) (uint64, bool) {
	c.mu.Lock()
	c.lookups[txid]++
	c.mu.Unlock()

	return c.CoinPositions.Position(txid)
}

// positionsOf is every lane position a table holds for a transaction, NULL as lane.None.
func positionsOf(t *testing.T, ctx context.Context, s *Store, table string, tx *bt.Tx) []uint64 {
	t.Helper()

	rows, err := s.pool.Query(ctx, `SELECT lane_position FROM `+table+` WHERE txid = $1`, tx.TxIDChainHash()[:])
	require.NoError(t, err)

	defer rows.Close()

	var out []uint64

	for rows.Next() {
		var p *int64
		require.NoError(t, rows.Scan(&p))

		if p == nil {
			out = append(out, lane.None)
		} else {
			out = append(out, lane.FromSigned(*p))
		}
	}

	require.NoError(t, rows.Err())

	return out
}

// copyOf is a record table's parent copy for a transaction; nil when it holds none.
func copyOf(t *testing.T, ctx context.Context, s *Store, table string, tx *bt.Tx) []uint64 {
	t.Helper()

	var b []byte
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT parent_lane_positions FROM `+table+` WHERE txid = $1`, tx.TxIDChainHash()[:]).Scan(&b))

	if b == nil {
		return nil
	}

	positions, _, err := lane.ReadPositions(b, len(b)/lane.PositionSize)
	require.NoError(t, err)

	return positions
}

// The conversion gives each record and journal row without a position the source's for its
// transaction, never over a held one, leaves the unspent outputs and counts a txid the source lacks.
// A run again writes nothing, and a flush of one or two txids gives the same result.
func TestWriteLaneRecordPositionsUtxoset(t *testing.T) {
	// Sequential: it sets LaneConversionBatch and the flush limit, which parallel tests read.
	t.Cleanup(func() { LaneConversionBatch, laneRecordFlushLimit = 5_000, 16_000_000 })

	for _, limit := range []int{16_000_000, 1, 2} {
		t.Run(fmt.Sprintf("flush limit %d", limit), func(t *testing.T) {
			LaneConversionBatch, laneRecordFlushLimit = 2, limit

			s, ctx := newLaneCopyStore(t)
			pool := laneConversionPool(t, ctx, s)

			mined := utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true}
			parent, minedTx, kept := mkTx(t, 2, 5_000), mkTx(t, 1, 6_000), mkTx(t, 1, 7_000)

			_, err := s.Create(ctx, parent, 100)
			require.NoError(t, err)
			_, err = s.Create(ctx, minedTx, 100, utxo.WithMinedBlockInfo(mined))
			require.NoError(t, err)
			_, err = s.Create(ctx, kept, 100, utxo.WithLanePosition(lane.Pack(3, 5)))
			require.NoError(t, err)

			// Spending the parent's first output moves it to the spend journal; the child is no source's.
			child := childOf(t, parent, 0)
			_, _, err = s.SpendAndCreate(ctx, child, 101)
			require.NoError(t, err)

			// A transaction whose identity row has none but whose journal row holds one keeps that one.
			split := mkTx(t, 2, 8_000)
			_, err = s.Create(ctx, split, 100)
			require.NoError(t, err)
			_, _, err = s.SpendAndCreate(ctx, childOf(t, split, 0), 101)
			require.NoError(t, err)

			tag, err := s.pool.Exec(ctx, `UPDATE spend_journal SET lane_position = $1 WHERE txid = $2`, lane.ToSigned(lane.Pack(3, 8)), split.TxIDChainHash()[:])
			require.NoError(t, err)
			require.Equal(t, int64(1), tag.RowsAffected())

			// And one whose identity row holds a position but whose journal row holds none: the journal row
			// is read, and the identity row keeps its own.
			held := mkTx(t, 2, 9_000)
			_, err = s.Create(ctx, held, 100, utxo.WithLanePosition(lane.Pack(3, 6)))
			require.NoError(t, err)
			_, _, err = s.SpendAndCreate(ctx, childOf(t, held, 0), 101)
			require.NoError(t, err)

			tag, err = s.pool.Exec(ctx, `UPDATE spend_journal SET lane_position = NULL WHERE txid = $1`, held.TxIDChainHash()[:])
			require.NoError(t, err)
			require.Equal(t, int64(1), tag.RowsAffected())

			source := testCoinPositions{
				*parent.TxIDChainHash():  lane.Pack(lane.BackfillLane, 2),
				*minedTx.TxIDChainHash(): lane.Pack(lane.BackfillLane, 3),
				*split.TxIDChainHash():   lane.Pack(lane.BackfillLane, 20),
				*held.TxIDChainHash():    lane.Pack(lane.BackfillLane, 30),
			}

			var (
				mu      sync.Mutex
				lookups = map[chainhash.Hash]int{}
			)

			counted := func(ctx context.Context, leaf int16) (CoinPositions, error) {
				positions, sErr := source.source(ctx, leaf)
				return countingPositions{CoinPositions: positions, mu: &mu, lookups: lookups}, sErr
			}

			counts, missing, err := WriteLaneRecordPositions(ctx, pool, counted, io.Discard)
			require.NoError(t, err)
			require.Equal(t, LaneWriteCounts{"tx_ident": 2, "tx_mined": 1, "preserved_parent": 0, "spend_journal": 2}, counts)

			if limit > 2 {
				// The parent's identity and journal rows are read in one flush, which asks for it once.
				require.Equal(t, 1, lookups[*parent.TxIDChainHash()], "a txid read twice is looked up once")
			}
			require.Equal(t, int64(3), missing, "the children's identity rows have no position in the source, and a row holding one is not read")
			require.Equal(t, []uint64{lane.Pack(3, 6)}, positionsOf(t, ctx, s, "tx_ident", held), "a held position stays")
			require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 30)}, positionsOf(t, ctx, s, "spend_journal", held))
			require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 20)}, positionsOf(t, ctx, s, "tx_ident", split))
			require.Equal(t, []uint64{lane.Pack(3, 8)}, positionsOf(t, ctx, s, "spend_journal", split), "a held position stays")

			require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 2)}, positionsOf(t, ctx, s, "tx_ident", parent))
			require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 2)}, positionsOf(t, ctx, s, "spend_journal", parent))
			require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "utxo", parent), "the unspent outputs are left")
			require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 3)}, positionsOf(t, ctx, s, "tx_mined", minedTx))
			require.Equal(t, []uint64{lane.Pack(3, 5)}, positionsOf(t, ctx, s, "tx_ident", kept), "a held position stays")
			require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "tx_ident", child), "a transaction the source lacks is left")

			counts, missing, err = WriteLaneRecordPositions(ctx, pool, source.source, io.Discard)
			require.NoError(t, err)
			require.Equal(t, LaneWriteCounts{"tx_ident": 0, "tx_mined": 0, "preserved_parent": 0, "spend_journal": 0}, counts, "a second run writes nothing")
			require.Equal(t, int64(3), missing)

			// Sixteen transactions over eight leaves: each takes its own position, not its leaf group's first.
			byTx := map[*bt.Tx]uint64{}

			for i := 0; i < 16; i++ {
				tx := mkTx(t, 1, uint64(10_000+i))
				_, err = s.Create(ctx, tx, 100)
				require.NoError(t, err)

				byTx[tx] = lane.Pack(lane.BackfillLane, uint64(10+i))
				source[*tx.TxIDChainHash()] = byTx[tx]
			}

			counts, _, err = WriteLaneRecordPositions(ctx, pool, source.source, io.Discard)
			require.NoError(t, err)
			require.Equal(t, int64(16), counts["tx_ident"])

			for tx, pos := range byTx {
				require.Equal(t, []uint64{pos}, positionsOf(t, ctx, s, "tx_ident", tx))
			}
		})
	}
}

// A position that is not valid, a pool of one connection and a missing source or out are refused,
// and the rows it names keep none.
func TestWriteLaneRecordPositionsRefusesAnInvalidPosition(t *testing.T) {
	s, ctx := newLaneCopyStore(t)
	pool := laneConversionPool(t, ctx, s)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 100)
	require.NoError(t, err)

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	oneCfg, err := pgxpool.ParseConfig(dsn.(string))
	require.NoError(t, err)
	oneCfg.MaxConns = 1
	onePool, err := pgxpool.NewWithConfig(ctx, oneCfg)
	require.NoError(t, err)
	t.Cleanup(onePool.Close)

	held := testCoinPositions{*tx.TxIDChainHash(): lane.Pack(lane.BackfillLane, 2)}.source

	for name, refused := range map[string]struct {
		pool   *pgxpool.Pool
		source CoinSource
		out    io.Writer
		want   string
	}{
		"one connection": {onePool, held, io.Discard, "needs its own connection and one more"},
		"no source":      {pool, nil, io.Discard, "needs a source and out"},
		"no out":         {pool, held, nil, "needs a source and out"},
	} {
		// A refusal comes at once, so a deadline turns a hang into a failure.
		runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		_, _, err = WriteLaneRecordPositions(runCtx, refused.pool, refused.source, refused.out)
		cancel()
		require.ErrorContains(t, err, refused.want, name)
	}

	_, _, err = WriteLaneRecordPositions(ctx, pool, testCoinPositions{*tx.TxIDChainHash(): lane.Pack(3, 0)}.source, io.Discard)
	require.Error(t, err, "a value that is not a position is refused")
	require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "tx_ident", tx), "and nothing was written")
}

// The conversion writes a record's parent copy from its inpoints when every parent has rows holding
// one position, and leaves a row without inpoints, a coinbase and a row whose parent has none or two.
func TestFillLaneParentCopiesUtxoset(t *testing.T) {
	// Sequential: it sets LaneConversionBatch, which parallel tests read.
	s, ctx := newLaneCopyStore(t)
	pool := laneConversionPool(t, ctx, s)

	parent, split, absent := mkTx(t, 3, 5_000), mkTx(t, 1, 6_000), mkTx(t, 1, 7_000)

	_, err := s.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(3, 5)))
	require.NoError(t, err)
	// split's identity row and its unspent output hold different positions.
	_, err = s.Create(ctx, split, 100, utxo.WithLanePosition(lane.Pack(3, 6)))
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE utxo SET lane_position = $1 WHERE txid = $2`, lane.ToSigned(lane.Pack(3, 7)), split.TxIDChainHash()[:])
	require.NoError(t, err)

	child, belowCheckpoint, ofSplit, ofAbsent := childOf(t, parent, 0), childOf(t, parent, 1), childOf(t, split, 0), childOf(t, absent, 0)
	for _, tx := range []*bt.Tx{child, belowCheckpoint, ofSplit, ofAbsent} {
		_, err = s.Create(ctx, tx, 101)
		require.NoError(t, err)
	}

	// child is mined in two blocks; its block 12 containment row lost its inpoints, as a block-path
	// row has none, and its block 11 row keeps them.
	for _, id := range []uint32{11, 12} {
		_, err = s.SetMinedMulti(ctx, hashes(child), utxo.MinedBlockInfo{BlockID: id, BlockHeight: 90 + id, OnLongestChain: true})
		require.NoError(t, err)
	}

	_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET parent_lane_positions = NULL WHERE txid = $1`, child.TxIDChainHash()[:])
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET tx_inpoints = NULL WHERE txid = $1 AND block_id = 12`, child.TxIDChainHash()[:])
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET tx_inpoints = NULL, parent_lane_positions = NULL WHERE txid = $1`, belowCheckpoint.TxIDChainHash()[:])
	require.NoError(t, err)

	// A seeded row (block ID 0, inpoints that list no parent) of the same transaction beside its real
	// rows, as a plain seed leaves when a node mines the transaction again.
	emptyInpoints := subtree.NewTxInpoints()
	noParents, err := emptyInpoints.Serialize()
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `INSERT INTO tx_mined (txid, mined_height, block_id, subtree_idx, created_height, size_in_bytes, fee, tx_inpoints, locktime, created_at, flags)
		SELECT txid, mined_height, 0, subtree_idx, created_height, size_in_bytes, fee, $2, locktime, created_at, flags FROM tx_mined WHERE txid = $1 AND block_id = 11`,
		child.TxIDChainHash()[:], noParents)
	require.NoError(t, err)

	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = NULL WHERE txid = ANY($1)`,
		[][]byte{child.TxIDChainHash()[:], ofSplit.TxIDChainHash()[:], ofAbsent.TxIDChainHash()[:]})
	require.NoError(t, err)

	coinbase := mkCoinbase(t, 12_000)
	_, err = s.Create(ctx, coinbase, 100)
	require.NoError(t, err)

	// One row a page, so child's seeded row, if read, would end a page and the next page would
	// start past child and miss its real rows.
	LaneConversionBatch = 1
	t.Cleanup(func() { LaneConversionBatch = 5_000 })

	// A copy that needs the marker is refused without a writer for its genesis row.
	_, err = FillLaneParentCopies(ctx, pool, nil)
	require.ErrorContains(t, err, "no writer for its genesis row")
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", ofAbsent))

	// The refused fill may have written another leaf's copy first; clear it so the count below is
	// the whole fill's.
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = NULL WHERE txid = ANY($1)`,
		[][]byte{child.TxIDChainHash()[:], ofSplit.TxIDChainHash()[:], ofAbsent.TxIDChainHash()[:]})
	require.NoError(t, err)

	sentinelRows := 0
	sentinel := func(context.Context) error {
		sentinelRows++
		return nil
	}

	fill, err := FillLaneParentCopies(ctx, pool, sentinel)
	require.NoError(t, err)
	// Parents with no rows get the marker: ofAbsent's, and those of parent and split themselves,
	// which the store never held.
	require.Equal(t, ParentCopyFill{Written: 5, Marked: 3, ParentsDiffer: 1}, fill)
	require.Equal(t, 1, sentinelRows, "the genesis row is written once, before the first marked copy")

	marker := lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)
	require.Equal(t, []uint64{marker}, copyOf(t, ctx, s, "tx_ident", ofAbsent))
	require.Equal(t, []uint64{lane.Pack(3, 5)}, copyOf(t, ctx, s, "tx_ident", child))

	var withInpoints, without []byte
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT (SELECT parent_lane_positions FROM tx_mined WHERE txid = $1 AND block_id = 11),
		(SELECT parent_lane_positions FROM tx_mined WHERE txid = $1 AND block_id = 12)`, child.TxIDChainHash()[:]).Scan(&withInpoints, &without))
	require.Equal(t, lane.AppendPosition(nil, lane.Pack(3, 5)), withInpoints)
	require.Nil(t, without, "a row without inpoints is left, beside its transaction's row with them")

	var seededCopy []byte
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT parent_lane_positions FROM tx_mined WHERE txid = $1 AND block_id = 0`, child.TxIDChainHash()[:]).Scan(&seededCopy))
	require.Nil(t, seededCopy, "a seeded row takes no copy from its transaction's real row")
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", belowCheckpoint))
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", ofSplit))
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", coinbase), "a coinbase needs no copy")

	fill, err = FillLaneParentCopies(ctx, pool, sentinel)
	require.NoError(t, err)
	require.Equal(t, ParentCopyFill{ParentsDiffer: 1}, fill, "a second run writes nothing")
	require.Equal(t, 1, sentinelRows)

	// Sixteen children over eight leaves, each of a parent with its own position: each takes its own
	// parent's copy, not its leaf group's first.
	LaneConversionBatch = 5_000
	want := map[*bt.Tx]uint64{}

	for i := 0; i < 16; i++ {
		p := mkTx(t, 1, uint64(20_000+i))
		_, err = s.Create(ctx, p, 100, utxo.WithLanePosition(lane.Pack(3, uint64(100+i))))
		require.NoError(t, err)

		c := childOf(t, p, 0)
		_, err = s.Create(ctx, c, 101)
		require.NoError(t, err)
		_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = NULL WHERE txid = $1`, c.TxIDChainHash()[:])
		require.NoError(t, err)

		want[c] = lane.Pack(3, uint64(100+i))
	}

	fill, err = FillLaneParentCopies(ctx, pool, sentinel)
	require.NoError(t, err)
	// The sixteen parents' own copies take the marker, since their inputs name no stored transaction.
	require.Equal(t, int64(32), fill.Written)
	require.Equal(t, int64(16), fill.Marked)

	for c, pos := range want {
		require.Equal(t, []uint64{pos}, copyOf(t, ctx, s, "tx_ident", c))
	}

	// Inpoints that do not decode give no copy, and neither does a parent whose rows exist but hold
	// no position: the marker is only for a parent with no rows.
	faulty := childOf(t, mkTx(t, 1, 30_000), 0)
	_, err = s.Create(ctx, faulty, 101)
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET tx_inpoints = '\x05'::bytea, parent_lane_positions = NULL WHERE txid = $1`, faulty.TxIDChainHash()[:])
	require.NoError(t, err)

	unnumbered := mkTx(t, 1, 31_000)
	_, err = s.Create(ctx, unnumbered, 100)
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = $2 WHERE txid = $1`, unnumbered.TxIDChainHash()[:], lane.AppendPosition(nil, marker))
	require.NoError(t, err)

	ofUnnumbered := childOf(t, unnumbered, 0)
	_, err = s.Create(ctx, ofUnnumbered, 101)
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = NULL WHERE txid = $1`, ofUnnumbered.TxIDChainHash()[:])
	require.NoError(t, err)

	fill, err = FillLaneParentCopies(ctx, pool, sentinel)
	require.NoError(t, err)
	require.Equal(t, int64(1), fill.InpointsFaulty)
	require.Equal(t, int64(1), fill.ParentNoPosition)
	require.Zero(t, fill.Written)
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", faulty))
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", ofUnnumbered))
}

// parentCopyKinds is how many record rows of each kind seedParentCopyScenario writes.
const parentCopyKinds = 12

// seedParentCopyScenario writes six kinds of child, parentCopyKinds of each, with their parents: a
// numbered parent, a parent with no rows, one whose rows hold two positions, one with none, inpoints
// that do not decode, and a mined child with a containment row. Every child has no copy.
func seedParentCopyScenario(t *testing.T, ctx context.Context, s *Store) {
	t.Helper()

	var children, mined []*bt.Tx

	create := func(tx *bt.Tx, opts ...utxo.CreateOption) {
		_, err := s.Create(ctx, tx, 100, opts...)
		require.NoError(t, err)
	}

	for i := 0; i < parentCopyKinds; i++ {
		sats := uint64(100_000 + i*10)

		numbered := mkTx(t, 1, sats+1)
		create(numbered, utxo.WithLanePosition(lane.Pack(3, uint64(10+i))))

		absent := mkTx(t, 1, sats+2)

		split := mkTx(t, 1, sats+3)
		create(split, utxo.WithLanePosition(lane.Pack(3, uint64(300+i))))
		_, err := s.pool.Exec(ctx, `UPDATE utxo SET lane_position = $1 WHERE txid = $2`, lane.ToSigned(lane.Pack(3, uint64(600+i))), split.TxIDChainHash()[:])
		require.NoError(t, err)

		unnumbered := mkTx(t, 1, sats+4)
		create(unnumbered)

		faultyParent := mkTx(t, 1, sats+5)

		minedParent := mkTx(t, 1, sats+6)
		create(minedParent, utxo.WithLanePosition(lane.Pack(3, uint64(900+i))))

		for _, parent := range []*bt.Tx{numbered, absent, split, unnumbered, faultyParent, minedParent} {
			child := childOf(t, parent, 0)
			create(child)

			children = append(children, child)

			if parent == faultyParent {
				_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET tx_inpoints = '\x05'::bytea WHERE txid = $1`, child.TxIDChainHash()[:])
				require.NoError(t, err)
			}

			if parent == minedParent {
				mined = append(mined, child)
			}
		}
	}

	for _, child := range mined {
		_, err := s.SetMinedMulti(ctx, hashes(child), utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 101, OnLongestChain: true})
		require.NoError(t, err)
	}

	ids := make([][]byte, len(children))
	for i, child := range children {
		ids[i] = child.TxIDChainHash()[:]
	}

	_, err := s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = NULL WHERE txid = ANY($1)`, ids)
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET parent_lane_positions = NULL`)
	require.NoError(t, err)
}

// parentCopySnapshot lists every record row's parent copy, in key order.
func parentCopySnapshot(t *testing.T, ctx context.Context, s *Store) string {
	t.Helper()

	var out strings.Builder

	for _, q := range []struct{ table, order string }{{"tx_ident", "txid"}, {"tx_mined", "txid, block_id"}, {"preserved_parent", "txid"}} {
		rows, err := s.pool.Query(ctx, `SELECT txid, parent_lane_positions FROM `+q.table+` ORDER BY `+q.order)
		require.NoError(t, err)

		for rows.Next() {
			var txid, held []byte
			require.NoError(t, rows.Scan(&txid, &held))
			fmt.Fprintf(&out, "%s %x %x\n", q.table, txid, held)
		}

		require.NoError(t, rows.Err())
		rows.Close()
	}

	return out.String()
}

// markerCopies counts the record rows whose copy holds lane 255 position 1.
func markerCopies(ctx context.Context, s *Store) (int64, error) {
	marker := lane.AppendPosition(nil, lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel))

	var n int64

	err := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM tx_ident WHERE position($1::bytea in parent_lane_positions) > 0)
		+ (SELECT count(*) FROM tx_mined WHERE position($1::bytea in parent_lane_positions) > 0)
		+ (SELECT count(*) FROM preserved_parent WHERE position($1::bytea in parent_lane_positions) > 0)`, marker).Scan(&n)

	return n, err
}

// parentCopyWorkersFor sets the page size and worker count for the test and puts both back after.
func parentCopyWorkersFor(t *testing.T, batch, workers int) {
	t.Helper()

	t.Cleanup(func() { LaneConversionBatch, parentCopyWorkers = 5_000, 8 })

	LaneConversionBatch, parentCopyWorkers = batch, workers
}

// Many pages handled at once give the rows, copies and counts a run with one worker gives, and the
// genesis row is written once, before any copy that holds the marker is written by any worker.
func TestFillLaneParentCopiesPagesAtOnce(t *testing.T) {
	// Sequential: it sets LaneConversionBatch and parentCopyWorkers, which parallel tests read.
	type result struct {
		fill     ParentCopyFill
		snapshot string
	}

	run := func(t *testing.T, workers int) result {
		s, ctx := newLaneCopyStore(t)
		pool := laneConversionPool(t, ctx, s)

		seedParentCopyScenario(t, ctx, s)
		parentCopyWorkersFor(t, 3, workers)

		var waiting int64
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_ident WHERE parent_lane_positions IS NULL AND tx_inpoints IS NOT NULL`).Scan(&waiting))
		require.GreaterOrEqual(t, waiting/3, int64(20), "at least 20 pages")

		var (
			calls  atomic.Int32
			before atomic.Int64
			after  atomic.Int64
		)

		// The row is slow to write, so the workers that need it wait while it runs.
		sentinel := func(ctx context.Context) error {
			calls.Add(1)

			n, err := markerCopies(ctx, s)
			if err != nil {
				return err
			}

			before.Add(n)
			time.Sleep(200 * time.Millisecond)

			n, err = markerCopies(ctx, s)
			if err != nil {
				return err
			}

			after.Add(n)

			return nil
		}

		fill, err := FillLaneParentCopies(ctx, pool, sentinel)
		require.NoError(t, err)
		require.Equal(t, int32(1), calls.Load(), "the genesis row is written once")
		require.Zero(t, before.Load(), "no copy held the marker when the genesis row was written")
		require.Zero(t, after.Load(), "and none was written while it was being written")

		held, err := markerCopies(ctx, s)
		require.NoError(t, err)
		require.Equal(t, fill.Marked, held)

		// Every leaf has rows that took a copy, and the rows left without one are those that cannot get one.
		var leaves, unfilled int64
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(DISTINCT leaf) FILTER (WHERE parent_lane_positions IS NOT NULL),
			count(*) FILTER (WHERE parent_lane_positions IS NULL) FROM tx_ident`).Scan(&leaves, &unfilled))
		require.Equal(t, int64(NumLeaves), leaves)
		require.Equal(t, int64(3*parentCopyKinds), unfilled)

		again, err := FillLaneParentCopies(ctx, pool, sentinel)
		require.NoError(t, err)
		require.Equal(t, ParentCopyFill{ParentsDiffer: parentCopyKinds, ParentNoPosition: parentCopyKinds, InpointsFaulty: parentCopyKinds}, again, "a second run writes nothing")

		return result{fill: fill, snapshot: parentCopySnapshot(t, ctx, s)}
	}

	one, many := run(t, 1), run(t, 8)

	require.Equal(t, parentCopyKinds, int(many.fill.ParentsDiffer))
	require.Equal(t, parentCopyKinds, int(many.fill.ParentNoPosition))
	require.Equal(t, parentCopyKinds, int(many.fill.InpointsFaulty))
	require.Positive(t, many.fill.Marked)
	require.Equal(t, one.fill, many.fill)
	require.Equal(t, one.snapshot, many.snapshot)
	require.Contains(t, many.snapshot, "tx_mined ")
}

// A genesis row that cannot be written stops the step with its own error, once, and no copy holds
// the marker afterwards.
func TestFillLaneParentCopiesStopsWhenTheGenesisRowFails(t *testing.T) {
	s, ctx := newLaneCopyStore(t)
	pool := laneConversionPool(t, ctx, s)

	seedParentCopyScenario(t, ctx, s)
	parentCopyWorkersFor(t, 3, 8)

	var calls atomic.Int32

	fill, err := FillLaneParentCopies(ctx, pool, func(context.Context) error {
		calls.Add(1)
		time.Sleep(100 * time.Millisecond)

		return errors.NewProcessingError("genesis row refused")
	})
	require.ErrorContains(t, err, "genesis row refused")
	require.Equal(t, int32(1), calls.Load(), "a failed writer is not run again by another worker")
	require.Zero(t, fill.Marked)

	held, err := markerCopies(ctx, s)
	require.NoError(t, err)
	require.Zero(t, held, "no copy holds the marker")
}

// A pool of one connection finishes: no worker holds a connection while it asks for another.
func TestFillLaneParentCopiesFinishesOnOneConnection(t *testing.T) {
	s, ctx := newLaneCopyStore(t)

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	storeURL, err := url.Parse(dsn.(string))
	require.NoError(t, err)

	cfg, _, err := poolConfig(storeURL)
	require.NoError(t, err)

	cfg.MaxConns = 1
	cfg.ConnConfig.RuntimeParams["plan_cache_mode"] = "force_custom_plan"

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	seedParentCopyScenario(t, ctx, s)
	parentCopyWorkersFor(t, 3, 8)

	runCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	fill, err := FillLaneParentCopies(runCtx, pool, func(context.Context) error { return nil })
	require.NoError(t, err)
	require.Equal(t, int64(parentCopyKinds), fill.ParentsDiffer)
	require.Positive(t, fill.Written)
}

// An error in one page stops the step and is returned, with the counts of what was written. A second
// run finishes the rest, to what a clean run gives, and a third writes nothing.
func TestFillLaneParentCopiesStopsOnAPageError(t *testing.T) {
	// A request cancelled while its statement runs may still commit, so with several workers the
	// counts are a lower bound; with one they are exact.
	for _, workers := range []int{1, 8} {
		t.Run(fmt.Sprintf("%d workers", workers), func(t *testing.T) {
			// A store's tables are emptied when the next one opens, so the clean run's results are read first.
			clean, cleanCtx := newLaneCopyStore(t)
			seedParentCopyScenario(t, cleanCtx, clean)
			parentCopyWorkersFor(t, 3, workers)

			cleanFill, err := FillLaneParentCopies(cleanCtx, laneConversionPool(t, cleanCtx, clean), func(context.Context) error { return nil })
			require.NoError(t, err)

			cleanSnapshot := parentCopySnapshot(t, cleanCtx, clean)

			// The write of one row that the clean run wrote is refused: one in the middle of the pages (read leaf by leaf) that
			// also hold a row with inpoints that do not decode and a copy with the marker, so the page's own counts are at stake.
			var (
				refused    []byte
				wantFaulty int64
			)

			require.NoError(t, clean.pool.QueryRow(cleanCtx, `WITH r AS (
				SELECT leaf, txid, tx_inpoints = '\x05'::bytea AS faulty, parent_lane_positions IS NOT NULL AS written,
				       position($2::bytea in parent_lane_positions) > 0 AS marked,
				       (row_number() OVER (PARTITION BY leaf ORDER BY txid) - 1) / $1::int AS page
				  FROM tx_ident WHERE tx_inpoints IS NOT NULL),
			p AS (SELECT leaf, page FROM r GROUP BY leaf, page HAVING bool_or(faulty) AND bool_or(written) AND bool_or(marked)),
			chosen AS (SELECT leaf, page FROM p ORDER BY leaf, page OFFSET (SELECT count(*) / 2 FROM p) LIMIT 1)
			SELECT (SELECT txid FROM r WHERE written AND (leaf, page) = (SELECT leaf, page FROM chosen) LIMIT 1),
			       (SELECT count(*) FROM r WHERE faulty AND (leaf, page) <= (SELECT leaf, page FROM chosen))`, LaneConversionBatch, lane.AppendPosition(nil, lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel))).Scan(&refused, &wantFaulty))
			require.NotNil(t, refused, "the scenario has a page with a faulty row, a written row and a marked copy")

			s, ctx := newLaneCopyStore(t)
			pool := laneConversionPool(t, ctx, s)

			seedParentCopyScenario(t, ctx, s)

			for _, q := range []string{
				`CREATE FUNCTION refuse_copy() RETURNS trigger AS 'BEGIN RAISE EXCEPTION ''copy refused''; END' LANGUAGE plpgsql`,
				fmt.Sprintf(`CREATE TRIGGER refuse_copy BEFORE UPDATE ON tx_ident FOR EACH ROW WHEN (NEW.txid = '\x%x'::bytea) EXECUTE FUNCTION refuse_copy()`, refused),
			} {
				_, err = s.pool.Exec(ctx, q)
				require.NoError(t, err)
			}

			held := func() int64 {
				var n int64
				require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_ident WHERE parent_lane_positions IS NOT NULL`).Scan(&n))

				return n
			}

			sentinel := func(context.Context) error { return nil }
			heldBefore := held()

			fill, err := FillLaneParentCopies(ctx, pool, sentinel)
			require.ErrorContains(t, err, "copy refused")
			require.NotContains(t, err.Error(), "context canceled", "the first error is returned, not the cancellation it caused")
			require.Less(t, fill.Written, cleanFill.Written, "the step stopped")

			markers, err := markerCopies(ctx, s)
			require.NoError(t, err)

			if workers == 1 {
				require.Equal(t, held()-heldBefore, fill.Written, "the counts are of what was written")
				require.Equal(t, wantFaulty, fill.InpointsFaulty, "and of what was read, the failing page included")
				require.Equal(t, markers, fill.Marked, "the marked copies are those whose write succeeded")
			} else {
				require.LessOrEqual(t, fill.Written, held()-heldBefore)
				require.LessOrEqual(t, fill.Marked, markers)
			}

			_, err = s.pool.Exec(ctx, `DROP TRIGGER refuse_copy ON tx_ident`)
			require.NoError(t, err)

			rest, err := FillLaneParentCopies(ctx, pool, sentinel)
			require.NoError(t, err)

			if workers == 1 {
				require.Equal(t, cleanFill.Written, fill.Written+rest.Written)
			}

			require.Equal(t, cleanSnapshot, parentCopySnapshot(t, ctx, s))

			third, err := FillLaneParentCopies(ctx, pool, sentinel)
			require.NoError(t, err)
			require.Zero(t, third.Written)
		})
	}
}

// The genesis row's writer runs once and its result is kept. A caller waiting for a run in progress
// stops when its context is cancelled, and the run goes on.
func TestParentCopySentinelRunsOnceAndWaitersStopWhenCancelled(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})

	var calls atomic.Int32

	sentinel := newParentCopySentinel(func(context.Context) error {
		calls.Add(1)
		close(started)
		<-release

		return errors.NewProcessingError("refused")
	})

	first := make(chan error, 1)

	go func() { first <- sentinel.ensure(context.Background()) }()

	<-started

	waiterCtx, cancel := context.WithCancel(context.Background())
	waiter := make(chan error, 1)

	go func() { waiter <- sentinel.ensure(waiterCtx) }()

	cancel()

	select {
	case err := <-waiter:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("a waiter did not stop when its context was cancelled")
	}

	close(release)
	require.ErrorContains(t, <-first, "refused")
	require.ErrorContains(t, sentinel.ensure(context.Background()), "refused", "a failed run is not run again")
	require.Equal(t, int32(1), calls.Load())
}

// The coin step gives each unspent output of a source's transaction its position, never over one it
// holds, and writes nothing run again. It stops before a partition when free disk is below its
// limit, and puts max_wal_size back after every run, also one an earlier killed run left lowered.
func TestWriteLaneCoinPositionsUtxoset(t *testing.T) {
	// Sequential: it swaps the max_wal_size statements, which parallel tests run.
	s, ctx := newLaneCopyStore(t)
	pool := laneConversionPool(t, ctx, s)

	numbered, kept := mkTx(t, 4, 5_000), mkTx(t, 2, 6_000)
	_, err := s.Create(ctx, numbered, 100)
	require.NoError(t, err)
	_, err = s.Create(ctx, kept, 100, utxo.WithLanePosition(lane.Pack(3, 5)))
	require.NoError(t, err)

	positions := testCoinPositions{
		*numbered.TxIDChainHash(): lane.Pack(lane.BackfillLane, 2),
		*kept.TxIDChainHash():     lane.Pack(lane.BackfillLane, 3),
	}
	source := positions.source

	// Above the step's 16GB, set with ALTER SYSTEM as an operator might, so the step lowers it and sets
	// it back rather than resetting it.
	setWal := func(q string) {
		t.Helper()
		_, err := pool.Exec(ctx, q)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `SELECT pg_reload_conf()`)
		require.NoError(t, err)
	}

	setWal(`ALTER SYSTEM SET max_wal_size = '32GB'`)
	t.Cleanup(func() { setWal(`ALTER SYSTEM RESET max_wal_size`) })

	walSize := func() string {
		var v string
		require.NoError(t, pool.QueryRow(ctx, `SHOW max_wal_size`).Scan(&v))

		return v
	}
	require.Eventually(t, func() bool {
		var v string
		require.NoError(t, pool.QueryRow(ctx, `SHOW max_wal_size`).Scan(&v))

		return v == "32GB"
	}, 10*time.Second, 50*time.Millisecond)

	original := walSize()

	walBack := func() {
		t.Helper()
		require.Eventually(t, func() bool { return walSize() == original }, 10*time.Second, 50*time.Millisecond, "max_wal_size is put back")

		var recorded bool
		require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass('lane_conversion_wal_setting') IS NOT NULL`).Scan(&recorded))
		require.False(t, recorded, "and its record forgotten")
	}

	free := uint64(100 << 30)
	var out bytes.Buffer
	opts := CoinWriteOptions{MinFree: 20 << 30, Out: &out, FreeDisk: func(context.Context) (uint64, string, error) { return free, "/data", nil }}

	// Low disk: stopped before the first partition, nothing written.
	free = 19 << 30
	n, err := WriteLaneCoinPositions(ctx, pool, source, opts)
	require.ErrorContains(t, err, "stopped before partition 0: free disk 19 GiB at /data is below 20 GiB")
	require.Zero(t, n)
	require.Equal(t, []uint64{lane.None, lane.None, lane.None, lane.None}, positionsOf(t, ctx, s, "utxo", numbered))
	walBack()

	// A free disk it cannot read, and a value that is not a position, stop the step with nothing written.
	free = 100 << 30
	broken := opts
	broken.FreeDisk = func(context.Context) (uint64, string, error) { return 0, "", errors.NewStorageError("disk unreadable") }
	_, err = WriteLaneCoinPositions(ctx, pool, source, broken)
	require.ErrorContains(t, err, "disk unreadable")
	walBack()

	positions[*numbered.TxIDChainHash()] = lane.Pack(3, 0)
	_, err = WriteLaneCoinPositions(ctx, pool, source, opts)
	require.ErrorContains(t, err, "position of "+numbered.TxIDChainHash().String())
	require.Equal(t, []uint64{lane.None, lane.None, lane.None, lane.None}, positionsOf(t, ctx, s, "utxo", numbered))
	walBack()

	positions[*numbered.TxIDChainHash()] = lane.Pack(lane.BackfillLane, 2)
	free = 100 << 30
	out.Reset()
	n, err = WriteLaneCoinPositions(ctx, pool, source, opts)
	require.NoError(t, err, out.String())
	require.Equal(t, int64(4), n)
	require.Contains(t, out.String(), "coins: partition 0: free disk 100 GiB at /data")
	require.Contains(t, out.String(), "max_wal_size lowered from 32GB to 16GB")
	require.Contains(t, out.String(), "a run killed outright leaves it lowered, and the next run of this command puts it back")
	require.Contains(t, out.String(), "ALTER SYSTEM SET max_wal_size = '32GB', then SELECT pg_reload_conf()")
	require.Equal(t, "ALTER SYSTEM RESET max_wal_size", walPutBackSQL("1GB", false), "a value that did not come from ALTER SYSTEM is reset")
	require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 2), lane.Pack(lane.BackfillLane, 2), lane.Pack(lane.BackfillLane, 2), lane.Pack(lane.BackfillLane, 2)}, positionsOf(t, ctx, s, "utxo", numbered))
	require.Equal(t, []uint64{lane.Pack(3, 5), lane.Pack(3, 5)}, positionsOf(t, ctx, s, "utxo", kept), "a held position stays")
	walBack()

	// An earlier run killed while max_wal_size was lowered left its record: this run puts that back.
	_, err = pool.Exec(ctx, `CREATE TABLE lane_conversion_wal_setting (id int PRIMARY KEY, setting text NOT NULL, from_alter_system bool NOT NULL)`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO lane_conversion_wal_setting VALUES (1, $1, true)`, original)
	require.NoError(t, err)
	setWal(`ALTER SYSTEM SET max_wal_size = '16GB'`)

	out.Reset()
	n, err = WriteLaneCoinPositions(ctx, pool, source, opts)
	require.NoError(t, err, out.String())
	require.Zero(t, n, "a second run writes nothing")
	require.Contains(t, out.String(), "an earlier run left max_wal_size lowered")
	walBack()

	// The coin step gives its connections back with the pool's settings.
	func() {
		conns := make([]*pgxpool.Conn, 0, pool.Config().MaxConns)

		defer func() {
			for _, conn := range conns {
				conn.Release()
			}
		}()

		for range pool.Config().MaxConns {
			conn, aErr := pool.Acquire(ctx)
			require.NoError(t, aErr)

			conns = append(conns, conn)

			var lockTimeout, seqScan, nestLoop, mergeJoin, planCache, statementTimeout string

			var parallelDefault bool

			var prepared int
			require.NoError(t, conn.QueryRow(ctx, `SELECT current_setting('lock_timeout'), current_setting('enable_seqscan'), current_setting('enable_nestloop'), current_setting('enable_mergejoin'), current_setting('plan_cache_mode'),
  current_setting('statement_timeout'), current_setting('max_parallel_workers_per_gather') = (SELECT boot_val FROM pg_settings WHERE name = 'max_parallel_workers_per_gather'),
  (SELECT count(*) FROM pg_prepared_statements WHERE name LIKE 'lane_coin_%')`).Scan(&lockTimeout, &seqScan, &nestLoop, &mergeJoin, &planCache, &statementTimeout, &parallelDefault, &prepared))
			require.Equal(t, "10s", lockTimeout)
			require.Equal(t, "on", seqScan)
			require.Equal(t, "on", nestLoop)
			require.Equal(t, "on", mergeJoin)
			require.Equal(t, "force_custom_plan", planCache)
			require.Equal(t, "0", statementTimeout)
			require.True(t, parallelDefault)
			require.Zero(t, prepared)
		}
	}()

	// A run with no coin to write drops a coin positions table and puts back what a killed run left,
	// and with neither changes nothing.
	_, err = pool.Exec(ctx, `CREATE TABLE lane_conversion_coin_positions (txid bytea PRIMARY KEY, pos bigint NOT NULL)`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `CREATE TABLE lane_conversion_wal_setting (id int PRIMARY KEY, setting text NOT NULL, from_alter_system bool NOT NULL)`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO lane_conversion_wal_setting VALUES (1, $1, true)`, original)
	require.NoError(t, err)
	setWal(`ALTER SYSTEM SET max_wal_size = '16GB'`)

	out.Reset()
	require.NoError(t, RecoverLaneCoinStep(ctx, pool, &out))
	require.Contains(t, out.String(), "max_wal_size put back to "+original)
	walBack()

	var left bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass('lane_conversion_coin_positions') IS NOT NULL`).Scan(&left))
	require.False(t, left, "the coin positions table is dropped")

	// A put-back run again, after its reply was lost, finds the record already dropped.
	again, err := pool.Acquire(ctx)
	require.NoError(t, err)
	err = putBackWalSize(ctx, again, original, true, &out)
	again.Release()
	require.NoError(t, err)
	walBack()

	out.Reset()
	require.NoError(t, RecoverLaneCoinStep(ctx, pool, &out))
	require.Empty(t, out.String())
	walBack()

	// A record created but never written, by a run killed before it lowered anything, is dropped.
	_, err = pool.Exec(ctx, `CREATE TABLE lane_conversion_wal_setting (id int PRIMARY KEY, setting text NOT NULL, from_alter_system bool NOT NULL)`)
	require.NoError(t, err)
	require.NoError(t, RecoverLaneCoinStep(ctx, pool, &out))
	walBack()

	// A user missing any one of the three grants (seeing where max_wal_size was set, changing it,
	// reloading) is refused before anything changes; given all three, it puts back the operator's
	// ALTER SYSTEM value.
	none := testCoinPositions{}.source

	for missing := range laneWalGrants {
		rolePool := laneConversionRolePool(t, ctx, s, pool)
		rolePool.grant(t, ctx, pool, missing)

		_, err = WriteLaneCoinPositions(ctx, rolePool.pool, none, opts)
		require.ErrorContains(t, err, "nothing was changed", "without %s", laneWalGrants[missing])
		require.Equal(t, "32GB", walSize(), "without %s", laneWalGrants[missing])
		walBack()
	}

	// A reload that fails after ALTER SYSTEM puts the operator's value back in the file at once.
	laneWalReloadSQL = "SELECT pg_reload_conf_missing()"
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	laneWalReloadSQL = "SELECT pg_reload_conf()"
	require.ErrorContains(t, err, "reload the configuration")

	var inFile string
	require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
	require.Equal(t, "32GB", inFile, "the lowered value is not left for a later reload")
	walBack()

	// So does a reload that returns false, as it does when the server could not be signalled.
	laneWalReloadSQL = "SELECT false"
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	laneWalReloadSQL = "SELECT pg_reload_conf()"
	require.ErrorContains(t, err, "returned false")
	require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
	require.Equal(t, "32GB", inFile)
	walBack()

	// A put-back whose reload returns false keeps the record, so the next run puts the value back.
	lanePutBackReloadSQL = "SELECT false"
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	lanePutBackReloadSQL = "SELECT pg_reload_conf()"
	require.ErrorContains(t, err, "returned false")

	var recordKept bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass('lane_conversion_wal_setting') IS NOT NULL`).Scan(&recordKept))
	require.True(t, recordKept, "the recorded max_wal_size is kept for the next run")

	out.Reset()
	require.NoError(t, RecoverLaneCoinStep(ctx, pool, &out))
	require.Contains(t, out.String(), "max_wal_size put back to 32GB")
	walBack()

	// An ALTER SYSTEM that wrote the lowered value but returned an error, as a lost reply leaves it,
	// is undone too.
	_, err = pool.Exec(ctx, `ALTER SYSTEM SET max_wal_size = '16GB'`) // written, not reloaded
	require.NoError(t, err)
	laneWalLowerSQL = "SELECT pg_alter_missing()"
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	laneWalLowerSQL = "ALTER SYSTEM SET max_wal_size = '" + laneCoinWalSize + "'"
	require.ErrorContains(t, err, "lower max_wal_size")
	require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
	require.Equal(t, "32GB", inFile)
	walBack()

	// The undo runs even when the context is cancelled by the time the lowering fails: the statement
	// waits to be cancelled, with the lowered value written beforehand, and the value is put back.
	_, err = pool.Exec(ctx, `ALTER SYSTEM SET max_wal_size = '16GB'`) // written, not reloaded
	require.NoError(t, err)

	cancelled, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	laneWalLowerSQL = "SELECT pg_sleep(30)"
	cancelDone := make(chan error, 1)

	go func() {
		var found int64
		for i := 0; i < 200 && found == 0; i++ {
			time.Sleep(25 * time.Millisecond)
			if qErr := pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity WHERE query = 'SELECT pg_sleep(30)' AND pid <> pg_backend_pid()`).Scan(&found); qErr != nil {
				cancelDone <- qErr
				return
			}
		}

		cancelRun()
		cancelDone <- nil
	}()

	out.Reset()
	_, err = WriteLaneCoinPositions(cancelled, pool, none, opts)
	laneWalLowerSQL = "ALTER SYSTEM SET max_wal_size = '" + laneCoinWalSize + "'"
	require.NoError(t, <-cancelDone)
	require.ErrorContains(t, err, "lower max_wal_size")
	require.NotContains(t, err.Error(), "then put max_wal_size back")
	require.Contains(t, out.String(), "max_wal_size put back to 32GB")
	require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
	require.Equal(t, "32GB", inFile)
	walBack()

	// So is one whose connection closes during the put-back, on a fresh connection.
	laneWalReloadSQL = "SELECT pg_reload_conf_missing()"
	lanePutBackStarting = func(c *pgxpool.Conn) {
		pid := c.Conn().PgConn().PID()
		_, tErr := pool.Exec(context.Background(), `SELECT pg_terminate_backend($1, 5000)`, int32(pid))
		require.NoError(t, tErr)
	}
	out.Reset()
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	laneWalReloadSQL, lanePutBackStarting = "SELECT pg_reload_conf()", func(*pgxpool.Conn) {}
	require.ErrorContains(t, err, "reload the configuration")
	require.Contains(t, out.String(), "max_wal_size put back to 32GB")
	require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
	require.Equal(t, "32GB", inFile)
	walBack()

	// A pool of one connection is refused before max_wal_size is touched: the step's own connection
	// and the free disk read's would wait for each other.
	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	oneCfg, err := pgxpool.ParseConfig(dsn.(string))
	require.NoError(t, err)
	oneCfg.MaxConns = 1
	onePool, err := pgxpool.NewWithConfig(ctx, oneCfg)
	require.NoError(t, err)
	t.Cleanup(onePool.Close)

	_, err = WriteLaneCoinPositions(ctx, onePool, none, opts)
	require.ErrorContains(t, err, "needs its own connection and one more")
	require.Equal(t, "32GB", walSize(), "max_wal_size was not touched")
	walBack()

	// Options without a free disk read or a place to report are refused the same way.
	for _, missing := range []CoinWriteOptions{{MinFree: 1, Out: io.Discard}, {MinFree: 1, FreeDisk: opts.FreeDisk}} {
		_, err = WriteLaneCoinPositions(ctx, pool, none, missing)
		require.ErrorContains(t, err, "needs opts.FreeDisk and opts.Out")
		require.Equal(t, "32GB", walSize(), "max_wal_size was not touched")
		walBack()
	}

	// A reload whose connection closes under it, as a cancel can close it, is undone on a fresh
	// connection, also from a pool of two connections.
	twoCfg := oneCfg.Copy()
	twoCfg.MaxConns = 2
	twoPool, err := pgxpool.NewWithConfig(ctx, twoCfg)
	require.NoError(t, err)
	t.Cleanup(twoPool.Close)

	for _, p := range []*pgxpool.Pool{pool, twoPool} {
		laneWalReloadSQL = "SELECT pg_sleep(30)"
		killed := make(chan error, 1)
		go func() {
			var n int64
			for i := 0; i < 200 && n == 0; i++ {
				time.Sleep(25 * time.Millisecond)
				if err := pool.QueryRow(context.Background(), `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE query = 'SELECT pg_sleep(30)' AND pid <> pg_backend_pid()`).Scan(&n); err != nil {
					killed <- err
					return
				}
			}
			killed <- nil
		}()
		out.Reset()
		_, err = WriteLaneCoinPositions(ctx, p, none, opts)
		laneWalReloadSQL = "SELECT pg_reload_conf()"
		require.NoError(t, <-killed)
		require.ErrorContains(t, err, "reload the configuration")
		require.Contains(t, out.String(), "max_wal_size put back to 32GB", "max conns %d", p.Config().MaxConns)
		require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
		require.Equal(t, "32GB", inFile)
		walBack()
	}

	rolePool := laneConversionRolePool(t, ctx, s, pool)

	// Reading the free disk reads data_directory, which a role without pg_read_all_settings may not.
	_, _, err = DatabaseFreeDisk(rolePool.pool)(ctx)
	require.ErrorContains(t, err, "data_directory")

	rolePool.grant(t, ctx, pool, -1)

	// The test database may run in a container, whose directories this host does not have.
	if _, _, err = DatabaseFreeDisk(rolePool.pool)(ctx); err != nil {
		require.ErrorContains(t, err, "run the conversion on the database's host")
	}

	out.Reset()
	_, err = WriteLaneCoinPositions(ctx, rolePool.pool, none, opts)
	require.NoError(t, err, out.String())
	require.Contains(t, out.String(), "max_wal_size lowered from 32GB to 16GB")
	walBack()

	// At or below 16GB, the step leaves it.
	setWal(`ALTER SYSTEM SET max_wal_size = '16GB'`)
	require.Eventually(t, func() bool { return walSize() == "16GB" }, 10*time.Second, 50*time.Millisecond)

	out.Reset()
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	require.NoError(t, err, out.String())
	require.Contains(t, out.String(), "max_wal_size is 16GB, no higher than 16GB, so it is left")

	// The step over partition 0 of many page ranges and bands, with several writers, from the same
	// server settings as above.
	setWal(`ALTER SYSTEM SET max_wal_size = '32GB'`)
	walBack()

	bandOpts := CoinWriteOptions{MinFree: 1, Out: &out, FreeDisk: func(context.Context) (uint64, string, error) { return 100 << 30, "/data", nil }}
	seed := func(txs, outputs int) (map[int64]chainhash.Hash, testCoinPositions) {
		t.Helper()

		_, sErr := pool.Exec(ctx, `TRUNCATE utxo`)
		require.NoError(t, sErr)

		txids := seedCoinRows(t, ctx, pool, txs, outputs)

		return txids, coinSeedPositions(txids)
	}

	// Each output takes its transaction's position and a held one stays. An output no source names
	// is the step's error once the rest of its partition is written, naming the count and a
	// transaction, and a second run writes nothing and fails the same way. Once the source names
	// every transaction the step finishes, and a second run writes nothing. A pool of two connections
	// writes the same.
	t.Run("many ranges, bands and writers", func(t *testing.T) {
		const txs, outputs = 300, 12

		txids, all := seed(txs, outputs)
		positions := withoutEveryFifth(all, txids)

		var pages int64
		require.NoError(t, pool.QueryRow(ctx, `SELECT pg_relation_size('utxo_p0') / 8192`).Scan(&pages))
		require.Greater(t, pages, int64(40), "a partition of several ranges")

		var expected, without int64

		for i := int64(1); i <= txs; i++ {
			switch {
			case i%7 == 0: // holds a position
			case i%5 == 0:
				without += outputs
			default:
				expected += outputs
			}
		}

		bands := atomic.Int64{}
		tune := coinTuning{pageSpan: 4, rotation: 4, writers: coinWriters, afterBand: func(context.Context) error { bands.Add(1); return nil }}

		out.Reset()
		n, wErr := writeLaneCoinPositions(ctx, pool, positions.source, bandOpts, tune)
		require.ErrorContains(t, wErr, fmt.Sprintf("%d unspent outputs of partition 0 hold no position and are in no position file", without), out.String())
		require.ErrorContains(t, wErr, "everything else of the partition was written")
		require.ErrorContains(t, wErr, "the conversion is not complete")
		require.Equal(t, expected, n)

		var example string

		for i, txid := range txids {
			if i%5 == 0 && i%7 != 0 && strings.Contains(wErr.Error(), txid.String()) {
				example = txid.String()
			}
		}

		require.NotEmpty(t, example, "the error names a transaction that has outputs without a position")
		require.Greater(t, bands.Load(), 3*(pages/4), "each page took several bands")
		require.Contains(t, out.String(), fmt.Sprintf("%d transactions, %d outputs written, %d outputs without a position", len(positions), expected, without))
		require.Equal(t, without, int64(checkCoinSeed(t, ctx, pool, positions, txids, true)))
		walBack()

		n, wErr = writeLaneCoinPositions(ctx, pool, positions.source, bandOpts, tune)
		require.ErrorContains(t, wErr, fmt.Sprintf("%d unspent outputs of partition 0 hold no position", without))
		require.Zero(t, n, "a second run writes nothing")

		n, wErr = writeLaneCoinPositions(ctx, pool, all.source, bandOpts, tune)
		require.NoError(t, wErr)
		require.Equal(t, without, n, "the outputs the source now names")
		require.Zero(t, checkCoinSeed(t, ctx, pool, all, txids, true))

		n, wErr = writeLaneCoinPositions(ctx, pool, all.source, bandOpts, tune)
		require.NoError(t, wErr)
		require.Zero(t, n, "a second run writes nothing")

		_, wErr = pool.Exec(ctx, `UPDATE utxo_p0 SET lane_position = NULL WHERE satoshis % 7 <> 0`)
		require.NoError(t, wErr)

		n, wErr = writeLaneCoinPositions(ctx, twoPool, all.source, bandOpts, tune)
		require.NoError(t, wErr)
		require.Equal(t, expected+without, n, "a pool of two connections")
		checkCoinSeed(t, ctx, pool, all, txids, true)
		walBack()
	})

	// An output with no position stops the step: the partition's other outputs are written and no
	// later partition is.
	t.Run("a missing position leaves a later partition unwritten", func(t *testing.T) {
		const outputs = 6

		txids, positions := seed(60, outputs)

		var later *bt.Tx

		for sats := uint64(10_000); later == nil; sats++ {
			if tx := mkTx(t, 1, sats); LeafFor(tx.TxIDChainHash()[:]) == 1 {
				later = tx
			}
		}

		_, err := s.Create(ctx, later, 100)
		require.NoError(t, err)

		positions[*later.TxIDChainHash()] = lane.Pack(lane.BackfillLane, 5)
		delete(positions, txids[2])

		tune := coinTuning{pageSpan: 4, rotation: 4, writers: coinWriters}

		n, wErr := writeLaneCoinPositions(ctx, pool, positions.source, bandOpts, tune)
		require.ErrorContains(t, wErr, fmt.Sprintf("%d unspent outputs of partition 0 hold no position", outputs))
		require.ErrorContains(t, wErr, txids[2].String())
		require.Positive(t, n)
		require.Equal(t, outputs, checkCoinSeed(t, ctx, pool, positions, txids, true), "every other output of partition 0 was written")
		require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "utxo", later), "the later partition is not written")
		walBack()

		positions[txids[2]] = lane.Pack(lane.BackfillLane, 6)

		_, wErr = writeLaneCoinPositions(ctx, pool, positions.source, bandOpts, tune)
		require.NoError(t, wErr)
		require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 5)}, positionsOf(t, ctx, s, "utxo", later))
		walBack()
	})

	// A partition the source names transactions of but whose table holds no coin, as no page or as one
	// emptied page, with statistics that count no row, is passed, and the later partitions are written.
	t.Run("a partition with no coin is passed", func(t *testing.T) {
		for i, tc := range []struct {
			name      string
			emptyPage bool
		}{{"no page", false}, {"one empty page", true}} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := pool.Exec(ctx, `TRUNCATE utxo`)
				require.NoError(t, err)

				if tc.emptyPage {
					seedCoinRows(t, ctx, pool, 1, 1)

					_, err = pool.Exec(ctx, `DELETE FROM utxo_p0`)
					require.NoError(t, err)
				}

				for _, q := range []string{`VACUUM (TRUNCATE false) utxo_p0`, `ANALYZE utxo_p0`} {
					_, err = pool.Exec(ctx, q)
					require.NoError(t, err)
				}

				var pages int64

				var reltuples float32

				require.NoError(t, pool.QueryRow(ctx, `SELECT pg_relation_size('utxo_p0') / 8192, reltuples FROM pg_class WHERE oid = 'utxo_p0'::regclass`).Scan(&pages, &reltuples))
				require.Equal(t, map[bool]int64{false: 0, true: 1}[tc.emptyPage], pages)

				require.Zero(t, reltuples, "the statistics count no row")

				var later *bt.Tx

				for sats := uint64(20_000 + 10_000*i); later == nil; sats++ {
					if tx := mkTx(t, 1, sats); LeafFor(tx.TxIDChainHash()[:]) == 1 {
						later = tx
					}
				}

				_, err = s.Create(ctx, later, 100)
				require.NoError(t, err)

				positions := testCoinPositions{{}: lane.Pack(lane.BackfillLane, 9), *later.TxIDChainHash(): lane.Pack(lane.BackfillLane, 5)}
				tune := coinTuning{pageSpan: 4, rotation: 4, writers: coinWriters}

				out.Reset()
				n, wErr := writeLaneCoinPositions(ctx, pool, positions.source, bandOpts, tune)
				require.NoError(t, wErr, out.String())
				require.Equal(t, int64(1), n)
				require.Equal(t, !tc.emptyPage, strings.Contains(out.String(), "coins: partition 0: the partition holds no page"), "a partition of no page is passed with a line saying so")
				require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 5)}, positionsOf(t, ctx, s, "utxo", later), "the later partition is written")
				walBack()
			})
		}
	})

	// A run stopped part way has written whole bands only; the next run writes the rest, and
	// max_wal_size is back after each.
	t.Run("killed part way", func(t *testing.T) {
		txids, positions := seed(300, 12)

		var owed int64
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM utxo_p0 WHERE satoshis % 7 <> 0`).Scan(&owed))

		killed, kill := context.WithCancel(ctx)
		defer kill()

		bands := atomic.Int64{}
		tune := coinTuning{pageSpan: 4, rotation: 4, writers: coinWriters, afterBand: func(context.Context) error {
			if bands.Add(1) == 20 {
				kill()
			}

			return nil
		}}

		n, wErr := writeLaneCoinPositions(killed, pool, positions.source, bandOpts, tune)
		require.Error(t, wErr)
		require.Positive(t, n)
		walBack()

		var left int64
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM utxo_p0 WHERE lane_position IS NULL AND satoshis % 7 <> 0`).Scan(&left))
		require.Positive(t, left, "some outputs are still to write")
		require.Less(t, left, owed, "and some were written")
		checkCoinSeed(t, ctx, pool, positions, txids, false)

		tune.afterBand = nil
		n, wErr = writeLaneCoinPositions(ctx, pool, positions.source, bandOpts, tune)
		require.NoError(t, wErr)
		require.Equal(t, left, n)
		checkCoinSeed(t, ctx, pool, positions, txids, true)
		walBack()
	})

	// A writer stopped by its context still cleans its connection: it goes back to the pool open, with
	// no prepared statement and the planner settings at their defaults.
	t.Run("a stopped writer cleans its connection", func(t *testing.T) {
		_, positions := seed(300, 12)

		cfg := oneCfg.Copy()
		cfg.MaxConns = 2
		small, pErr := pgxpool.NewWithConfig(ctx, cfg)
		require.NoError(t, pErr)
		t.Cleanup(small.Close)

		killed, kill := context.WithCancel(ctx)
		defer kill()

		bands := atomic.Int64{}
		tune := coinTuning{pageSpan: 4, rotation: 4, writers: 1, afterBand: func(context.Context) error {
			if bands.Add(1) == 3 {
				kill()
			}

			return nil
		}}

		_, wErr := writeLaneCoinPositions(killed, small, positions.source, bandOpts, tune)
		require.Error(t, wErr)
		walBack()

		require.Equal(t, int32(2), small.Stat().TotalConns(), "the writer's connection was cleaned, not closed")

		for range 2 {
			c, aErr := small.Acquire(ctx)
			require.NoError(t, aErr)
			t.Cleanup(c.Release)

			var prepared int
			var seqScan string
			require.NoError(t, c.QueryRow(ctx, `SELECT (SELECT count(*) FROM pg_prepared_statements WHERE name IN ($1, $2)), current_setting('enable_seqscan')`, laneCoinReadName, laneCoinWriteName).Scan(&prepared, &seqScan))
			require.Zero(t, prepared)
			require.Equal(t, "on", seqScan)
		}
	})

	// The free disk is read every coinDiskCheckEvery while a partition is written. A low reading, or one
	// that fails, stops the partition part way with its reason; max_wal_size is back, what was written
	// stays, and a run with room finishes the rest.
	t.Run("free disk read while a partition is written", func(t *testing.T) {
		coinDiskCheckEvery = 5 * time.Millisecond
		t.Cleanup(func() { coinDiskCheckEvery = 5 * time.Second })

		for _, tc := range []struct {
			name    string
			trouble func() (uint64, string, error)
			want    []string
		}{
			{"low", func() (uint64, string, error) { return 19 << 30, "/data", nil },
				[]string{"stopped partway through partition 0", "free disk 19 GiB at /data is below 20 GiB", "what was written stays"}},
			{"unreadable", func() (uint64, string, error) { return 0, "", errors.NewStorageError("disk unreadable") },
				[]string{"stopped partway through partition 0", "could not be read", "disk unreadable"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				txids, positions := seed(300, 12)

				var owed int64
				require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM utxo_p0 WHERE satoshis % 7 <> 0`).Scan(&owed))

				var (
					troubled atomic.Bool
					calls    atomic.Int64
					bands    atomic.Int64
				)

				opts := CoinWriteOptions{MinFree: 20 << 30, Out: io.Discard, FreeDisk: func(context.Context) (uint64, string, error) {
					calls.Add(1)

					if troubled.Load() {
						return tc.trouble()
					}

					return 100 << 30, "/data", nil
				}}

				// After 20 bands every writer waits for the stop the free disk reading brings.
				tune := coinTuning{pageSpan: 4, rotation: 4, writers: coinWriters, afterBand: func(ctx context.Context) error {
					if bands.Add(1) < 20 {
						return nil
					}

					troubled.Store(true)

					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(10 * time.Second):
						return errors.NewProcessingError("the free disk was not read while the partition was written")
					}
				}}

				n, wErr := writeLaneCoinPositions(ctx, pool, positions.source, opts, tune)
				require.Error(t, wErr)

				for _, want := range tc.want {
					require.ErrorContains(t, wErr, want)
				}

				require.NotContains(t, wErr.Error(), "context canceled")
				require.Greater(t, calls.Load(), int64(1), "the free disk was read after the one before the partition")
				walBack()

				var left int64
				require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM utxo_p0 WHERE lane_position IS NULL AND satoshis % 7 <> 0`).Scan(&left))
				require.Positive(t, n)
				require.Positive(t, left, "some outputs are still to write")
				require.Less(t, left, owed, "and some were written")
				require.LessOrEqual(t, n, owed-left, "a band whose reply a stop cut off was written and is not counted")

				troubled.Store(false)
				tune.afterBand = nil

				n, wErr = writeLaneCoinPositions(ctx, pool, positions.source, opts, tune)
				require.NoError(t, wErr)
				require.Equal(t, left, n)
				checkCoinSeed(t, ctx, pool, positions, txids, true)
				walBack()
			})
		}

		// A pool with no connection to spare beside the step's and the writers' is read only before each
		// partition, and one with exactly one, as the command's, also during it. Every read takes a
		// connection, from the real free disk read, under a deadline.
		for _, pc := range []struct {
			maxConns int32
			writers  int
			during   bool
		}{{2, coinWriters, false}, {3, coinWriters, false}, {4, 2, true}} {
			t.Run(fmt.Sprintf("a pool of %d connections and %d writers", pc.maxConns, pc.writers), func(t *testing.T) {
				cfg := oneCfg.Copy()
				cfg.MaxConns = pc.maxConns
				small, pErr := pgxpool.NewWithConfig(ctx, cfg)
				require.NoError(t, pErr)
				t.Cleanup(small.Close)

				txids, positions := seed(300, 12)

				var calls atomic.Int64

				// The test database may run in a container, whose directories this host does not have; the
				// query that takes the connection has run by then.
				onDisk := DatabaseFreeDisk(small)
				opts := CoinWriteOptions{MinFree: 20 << 30, Out: io.Discard, FreeDisk: func(ctx context.Context) (uint64, string, error) {
					calls.Add(1)

					if _, _, dErr := onDisk(ctx); dErr != nil {
						require.ErrorContains(t, dErr, "run the conversion on the database's host")
					}

					return 100 << 30, "/data", nil
				}}

				// Each band takes a millisecond, so a reading every 5 would run many times during the partition.
				tune := coinTuning{pageSpan: 4, rotation: 4, writers: pc.writers, afterBand: func(context.Context) error {
					time.Sleep(time.Millisecond)
					return nil
				}}

				deadline, cancel := context.WithTimeout(ctx, time.Minute)
				defer cancel()

				_, wErr := writeLaneCoinPositions(deadline, small, positions.source, opts, tune)
				require.NoError(t, wErr)

				if pc.during {
					require.Greater(t, calls.Load(), int64(NumLeaves), "the free disk was read during a partition too")
				} else {
					require.Equal(t, int64(NumLeaves), calls.Load(), "the free disk was read once before each partition and never during one")
				}
				checkCoinSeed(t, ctx, pool, positions, txids, true)
				walBack()
			})
		}
	})

	// A row that changed between its read and its write stops the run with both counts; a connection
	// whose plan is not a TID range scan is refused with the plan, before anything is written.
	t.Run("refusals", func(t *testing.T) {
		_, positions := seed(60, 6)
		tune := coinTuning{pageSpan: 4, rotation: 4, writers: 2}

		var once sync.Once

		changing := tune
		changing.afterRead = func(ctx context.Context, _ int16, _ int64) error {
			var hErr error

			once.Do(func() {
				_, hErr = s.pool.Exec(ctx, `UPDATE utxo_p0 SET lane_position = 5 WHERE ctid = (SELECT ctid FROM utxo_p0 WHERE satoshis = 1 LIMIT 1)`)
			})

			return hErr
		}

		_, wErr := writeLaneCoinPositions(ctx, pool, positions.source, bandOpts, changing)
		require.ErrorContains(t, wErr, "outputs of partition 0 pages")
		require.ErrorContains(t, wErr, "meant to write")
		walBack()

		dsn, ok := storeDSNs.Load(s)
		require.True(t, ok)
		noTid, pErr := url.Parse(dsn.(string))
		require.NoError(t, pErr)
		q := noTid.Query()
		q.Set("enable_tidscan", "off")
		noTid.RawQuery = q.Encode()

		noTidPool, pErr := OpenLaneConversionPool(ctx, noTid)
		require.NoError(t, pErr)
		t.Cleanup(noTidPool.Close)

		// With sequential scans off as the step sets them, the planner takes the TID range scan even with
		// TID scans off, so the step's settings stand in without that one.
		withSeqScan := coinConnSettings
		coinConnSettings = slices.DeleteFunc(slices.Clone(withSeqScan), func(s struct{ name, value string }) bool { return s.name == "enable_seqscan" })
		t.Cleanup(func() { coinConnSettings = withSeqScan })

		var before, after int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM utxo_p0 WHERE lane_position IS NULL`).Scan(&before))

		_, wErr = writeLaneCoinPositions(ctx, noTidPool, positions.source, bandOpts, tune)
		require.ErrorContains(t, wErr, "not planned as a TID range scan")
		require.ErrorContains(t, wErr, "Seq Scan")
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM utxo_p0 WHERE lane_position IS NULL`).Scan(&after))
		require.Equal(t, before, after, "nothing was written")
		walBack()
	})
}

// roleConversionPool is a conversion pool logged in as a role of its own, granted only CREATE on
// the schema until grant gives it what the coin step's max_wal_size change needs.
type roleConversionPool struct {
	pool *pgxpool.Pool
	role string
}

func laneConversionRolePool(t *testing.T, ctx context.Context, s *Store, admin *pgxpool.Pool) roleConversionPool {
	t.Helper()

	role := fmt.Sprintf("lane_conv_%d", time.Now().UnixNano())
	for _, q := range []string{`CREATE ROLE ` + role + ` LOGIN PASSWORD 'conv'`, `GRANT CREATE ON SCHEMA public TO ` + role} {
		_, err := admin.Exec(ctx, q)
		require.NoError(t, err)
	}

	t.Cleanup(func() {
		for _, q := range []string{`DROP OWNED BY ` + role, `DROP ROLE ` + role} {
			_, _ = admin.Exec(context.Background(), q)
		}
	})

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	roleURL, err := url.Parse(dsn.(string))
	require.NoError(t, err)
	roleURL.User = url.UserPassword(role, "conv")

	pool, err := OpenLaneConversionPool(ctx, roleURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return roleConversionPool{pool: pool, role: role}
}

// laneWalGrants are what the coin step's max_wal_size change needs, short of a superuser.
var laneWalGrants = []string{
	`pg_read_all_settings`,
	`ALTER SYSTEM ON PARAMETER max_wal_size`,
	`EXECUTE ON FUNCTION pg_reload_conf()`,
}

// grant gives the role every laneWalGrants entry except the one at index skip (-1 skips none).
func (r roleConversionPool) grant(t *testing.T, ctx context.Context, admin *pgxpool.Pool, skip int) {
	t.Helper()

	for i, g := range laneWalGrants {
		if i == skip {
			continue
		}

		_, err := admin.Exec(ctx, `GRANT `+g+` TO `+r.role)
		require.NoError(t, err)
	}
}

// Each conversion write given a cancelled context fails with nothing written, a database it cannot
// reach is refused when the pool opens, and free disk is read here or refused naming the host.
func TestLaneConversionWritesFailWithoutWriting(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneCopyStore(t)
	pool := laneConversionPool(t, ctx, s)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 100)
	require.NoError(t, err)

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	_, _, err = WriteLaneRecordPositions(cancelled, pool, testCoinPositions{*tx.TxIDChainHash(): lane.Pack(lane.BackfillLane, 2)}.source, io.Discard)
	require.Error(t, err)
	_, err = FillLaneParentCopies(cancelled, pool, nil)
	require.Error(t, err)
	_, err = heldLanePositions(cancelled, pool, map[chainhash.Hash]struct{}{*tx.TxIDChainHash(): {}})
	require.Error(t, err)
	_, err = WriteLaneCoinPositions(cancelled, pool, testCoinPositions{}.source, CoinWriteOptions{Out: io.Discard, FreeDisk: func(context.Context) (uint64, string, error) { return 100 << 30, "/data", nil }})
	require.Error(t, err)
	require.Error(t, RecoverLaneCoinStep(cancelled, pool, io.Discard))
	_, _, err = DatabaseFreeDisk(pool)(cancelled)
	require.Error(t, err)

	require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "tx_ident", tx))
	require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "utxo", tx))

	unreachable, err := url.Parse("postgres://conv:conv@127.0.0.1:1/conv?connect_timeout=2")
	require.NoError(t, err)
	_, err = OpenLaneConversionPool(ctx, unreachable)
	require.ErrorContains(t, err, "reach the database")

	unparsable, err := url.Parse("postgres://127.0.0.1:1/conv?pool_max_conns=many")
	require.NoError(t, err)
	_, err = OpenLaneConversionPool(ctx, unparsable)
	require.ErrorContains(t, err, "parse dsn")

	// The test database may run in a container, whose directories this host does not have.
	free, where, err := DatabaseFreeDisk(pool)(ctx)
	if err != nil {
		require.ErrorContains(t, err, "run the conversion on the database's host")
	} else {
		require.NotEmpty(t, where)
		require.NotZero(t, free)
	}
}

// A utxo row's size on its page, from its stored column sizes, matches the line pointer length
// Postgres gives a row stored with those sizes, for each shape the conversion reads: rows written
// after lane_position was added, and rows written before it, which have no slot for it.
func TestLaneCoinRowSizeMatchesRealPages(t *testing.T) {
	s, ctx := newLaneStore(t)

	incompressible := func(n int) string { // n bytes that do not compress
		return `(SELECT decode(substr(string_agg(md5(g::text), ''), 1, ` + fmt.Sprint(2*n) + `), 'hex') FROM generate_series(1, ` + fmt.Sprint(n/16+1) + `) g)`
	}

	cases := []struct {
		name     string
		script   string // a bytea expression
		override string // a bytea expression, or NULL
		position bool
	}{
		{"a 25-byte script", `decode(repeat('ab', 25), 'hex')`, "NULL", false},
		{"a 25-byte script, position held", `decode(repeat('ab', 25), 'hex')`, "NULL", true},
		{"a script of 126 bytes, the longest with a 1-byte header", `decode(repeat('ab', 126), 'hex')`, "NULL", true},
		{"a script of 127 bytes, the shortest with a 4-byte header", `decode(repeat('ab', 127), 'hex')`, "NULL", true},
		{"a script of 128 bytes", `decode(repeat('ab', 128), 'hex')`, "NULL", false},
		{"a script of 1,000 bytes stored in the row", incompressible(1000), "NULL", true},
		{"a script of 2,500 bytes stored outside the row", incompressible(2500), "NULL", false},
		{"a script of 2,500 bytes stored outside the row, position held", incompressible(2500), "NULL", true},
		{"a script that compresses to more than 127 bytes", `(SELECT decode(repeat(substr(string_agg(md5(g::text), ''), 1, 400), 10), 'hex') FROM generate_series(1, 14) g)`, "NULL", true},
		{"a hash_override and no position", `decode(repeat('ab', 40), 'hex')`, `decode(repeat('cd', 32), 'hex')`, false},
		{"a hash_override and a position", `decode(repeat('ab', 40), 'hex')`, `decode(repeat('cd', 32), 'hex')`, true},
		{"a hash_override and a long script", `decode(repeat('ab', 300), 'hex')`, `decode(repeat('cd', 200), 'hex')`, true},
	}

	const insertBefore = `INSERT INTO utxo (satoshis, created_height, spendable_from, leaf, ukey, txid, script, hash_override)
  SELECT 1, 1, 0, 0, '00000000-0000-0000-0000-000000000001', decode(md5(random()::text) || md5(random()::text), 'hex'), %s, %s RETURNING ctid`

	// Rows written before the column exists.
	before := map[string]pgtype.TID{}

	for _, tc := range cases {
		if tc.position {
			continue
		}

		var tid pgtype.TID
		require.NoError(t, s.pool.QueryRow(ctx, fmt.Sprintf(insertBefore, tc.script, tc.override)).Scan(&tid))

		before[tc.name] = tid
	}

	require.NoError(t, s.PrepareLaneSchema(ctx))

	_, err := s.pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pageinspect`)
	require.NoError(t, err)

	lineLength := func(tid pgtype.TID) (script, override, length int) {
		t.Helper()

		// The sizes as stored, which a RETURNING of the row being inserted does not show.
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT coalesce(pg_column_size(script), 0), coalesce(pg_column_size(hash_override), 0) FROM utxo_p0 WHERE ctid = $1`, tid).Scan(&script, &override))
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT lp_len FROM heap_page_items(get_raw_page('utxo_p0', $1)) WHERE lp = $2`, int32(tid.BlockNumber), int32(tid.OffsetNumber)).Scan(&length))

		return script, override, length
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			position := "NULL"
			if tc.position {
				position = "7"
			}

			var tid pgtype.TID

			require.NoError(t, s.pool.QueryRow(ctx, `INSERT INTO utxo (satoshis, created_height, spendable_from, leaf, ukey, txid, script, hash_override, lane_position)
  SELECT 1, 1, 0, 0, '00000000-0000-0000-0000-000000000001', decode(md5(random()::text) || md5(random()::text), 'hex'), `+tc.script+`, `+tc.override+`, `+position+` RETURNING ctid`).Scan(&tid))

			script, override, length := lineLength(tid)
			require.Equal(t, length, coinRowSize(script, override, tc.position), "script %d, hash_override %d", script, override)

			// A row written before the column has no slot for it, and no null bitmap when it has a
			// hash_override: the size reads 8 too high, so its new version may move.
			if old, ok := before[tc.name]; ok {
				script, override, length = lineLength(old)

				want := coinRowSize(script, override, false)
				if override > 0 {
					want -= 8
				}

				require.Equal(t, length, want, "before the column: script %d, hash_override %d", script, override)
			}
		})
	}
}

// A page's rows are split into bands that fit its free room: a band takes, in order, each row left
// that still fits, a row too large for the room waits in the last band, and every band takes one row.
func TestLaneCoinBandsPlan(t *testing.T) {
	// A row of 100 bytes grows to 108: it costs 116 in a band, 112 and its line pointer, and the
	// page then has 12 less room, as the old version is freed.
	rows := func(n int) []coinBandRow {
		out := make([]coinBandRow, n)
		for i := range out {
			out[i] = coinBandRow{old: 100, new: 108}
		}

		return out
	}

	for _, tc := range []struct {
		name string
		free int
		rows []coinBandRow
		want []int
	}{
		{"no rows", 800, nil, nil},
		{"all fit in one band", 1_000, rows(8), []int{0, 0, 0, 0, 0, 0, 0, 0}},
		{"bands of what fits, the room shrinking by the growth", 400, rows(10), []int{0, 0, 0, 1, 1, 1, 2, 2, 3, 3}},
		{"the room runs out: the rest are one last band", 130, rows(4), []int{0, 1, 2, 2}},
		{"not even the smallest fits: all are one band", 50, rows(3), []int{0, 0, 0}},
		{"a row too large for the page waits in the last band, the others go first", 300, []coinBandRow{{400, 408}, {100, 108}, {100, 108}}, []int{1, 0, 0}},
		{"a row of cost 300 is skipped for one of cost 148 with 200 free", 200, []coinBandRow{{296, 296}, {144, 144}}, []int{1, 0}},
		{"a skipped row that fits the page goes in the next band", 400, []coinBandRow{{300, 300}, {300, 300}, {50, 50}}, []int{0, 1, 0}},
		{"a row that never fits is last whatever the others do", 500, []coinBandRow{{100, 108}, {700, 708}, {100, 108}, {100, 108}, {100, 108}, {100, 108}}, []int{0, 2, 0, 0, 0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, planCoinBands(tc.free, tc.rows, nil))
		})
	}

	t.Run("the band slice is reused", func(t *testing.T) {
		reused := make([]int, 0, 16)
		got := planCoinBands(400, rows(10), reused)
		require.Equal(t, []int{0, 0, 0, 1, 1, 1, 2, 2, 3, 3}, got)
		require.Same(t, &reused[:1][0], &got[0], "no new slice for a page that fits")
	})

	// Replays the greedy rule over random pages: a band's rows fit what the earlier bands left, a row
	// a band skipped did not fit what that band had left at its turn, and the last band is either
	// one that fits or holds only rows that do not fit the room left.
	t.Run("every band fits the room the earlier bands left", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(7, 11))

		for range 500 {
			free := rng.IntN(1_500)
			page := make([]coinBandRow, 1+rng.IntN(30))

			for i := range page {
				size := 60 + rng.IntN(500)
				page[i] = coinBandRow{old: size, new: size + rng.IntN(17)}
			}

			bands := planCoinBands(free, page, nil)
			require.Len(t, bands, len(page))

			room, last := free, slices.Max(bands)

			for band := 0; band <= last; band++ {
				taken := 0

				for i := range page {
					require.GreaterOrEqual(t, bands[i], 0)

					if bands[i] == band {
						taken++
					}
				}

				require.Positive(t, taken, "band %d is empty", band)

				if band == last && anyRowExceeds(page, bands, band, room) {
					for i, r := range page {
						if bands[i] == band {
							require.Greater(t, coinBandCost(r), room, "the last band holds only rows that do not fit")
						}
					}

					break
				}

				left, grown := room, 0

				for i, r := range page {
					switch {
					case bands[i] == band:
						require.LessOrEqual(t, coinBandCost(r), left, "band %d takes a row that does not fit", band)

						left -= coinBandCost(r)
						grown += coinAlign8(r.new) - coinAlign8(r.old) + linePointerSize
					case bands[i] > band:
						require.Greater(t, coinBandCost(r), left, "band %d skipped a row that fits", band)
					}
				}

				room -= grown
			}
		}
	})
}

// anyRowExceeds reports whether a row of band does not fit room.
func anyRowExceeds(page []coinBandRow, bands []int, band, room int) bool {
	for i, r := range page {
		if bands[i] == band && coinBandCost(r) > room {
			return true
		}
	}

	return false
}

// seedCoinRows inserts txs transactions of outputs outputs each into partition 0, with the
// transaction's number in satoshis, and returns each number's txid. A multiple of 7 holds a position
// already, a multiple of 11 has a hash_override, a multiple of 97 a script stored outside the page.
func seedCoinRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool, txs, outputs int) map[int64]chainhash.Hash {
	t.Helper()

	_, err := pool.Exec(ctx, `INSERT INTO utxo (satoshis, created_height, spendable_from, leaf, ukey, txid, script, hash_override, lane_position)
SELECT t.i, 1, 0, 0, (substr(encode(t.txid, 'hex'), 1, 24) || lpad(to_hex(v), 8, '0'))::uuid, t.txid,
       CASE WHEN t.i % 97 = 0 THEN (SELECT decode(string_agg(md5(t.i::text || g::text), ''), 'hex') FROM generate_series(1, 140) g)
            ELSE decode(repeat('ab', 20 + (t.i % 50) * 3), 'hex') END,
       CASE WHEN t.i % 11 = 0 THEN decode(repeat('cd', 32), 'hex') END,
       CASE WHEN t.i % 7 = 0 THEN (3::bigint << 56) | t.i END
  FROM (SELECT i, set_byte(decode(md5(i::text) || md5(i::text || 'x'), 'hex'), 0, 0) AS txid FROM generate_series(1, $1::int) i) t,
       generate_series(0, $2::int - 1) v`, txs, outputs)
	require.NoError(t, err)

	rows, err := pool.Query(ctx, `SELECT DISTINCT satoshis, txid FROM utxo_p0`)
	require.NoError(t, err)

	defer rows.Close()

	txids := map[int64]chainhash.Hash{}

	for rows.Next() {
		var (
			i    int64
			txid []byte
		)

		require.NoError(t, rows.Scan(&i, &txid))

		txids[i] = chainhash.Hash(txid)
	}

	require.NoError(t, rows.Err())
	require.Len(t, txids, txs)

	return txids
}

// coinSeedPositions gives every transaction of seedCoinRows a position, a different one from the held
// one for a multiple of 7.
func coinSeedPositions(txids map[int64]chainhash.Hash) testCoinPositions {
	positions := testCoinPositions{}

	for i, txid := range txids {
		positions[txid] = lane.Pack(lane.BackfillLane, uint64(1_000_000+i)) //nolint:gosec // a small test value
	}

	return positions
}

// withoutEveryFifth is positions less the transactions of seedCoinRows whose number is a multiple of 5.
func withoutEveryFifth(positions testCoinPositions, txids map[int64]chainhash.Hash) testCoinPositions {
	out := testCoinPositions{}

	for txid, position := range positions {
		out[txid] = position
	}

	for i, txid := range txids {
		if i%5 == 0 {
			delete(out, txid)
		}
	}

	return out
}

// checkCoinSeed checks every row of seedCoinRows against positions: a held position stays, a
// transaction with a position gives it to all its outputs, and one without leaves them empty. It
// returns how many rows hold none.
func checkCoinSeed(t *testing.T, ctx context.Context, pool *pgxpool.Pool, want testCoinPositions, txids map[int64]chainhash.Hash, complete bool) (empty int) {
	t.Helper()

	rows, err := pool.Query(ctx, `SELECT satoshis, lane_position FROM utxo_p0`)
	require.NoError(t, err)

	defer rows.Close()

	for rows.Next() {
		var (
			i        int64
			position *int64
		)

		require.NoError(t, rows.Scan(&i, &position))

		switch {
		case i%7 == 0:
			require.NotNil(t, position)
			require.Equal(t, lane.Pack(3, uint64(i)), lane.FromSigned(*position), "a held position stays: transaction %d", i) //nolint:gosec // a small test value
		case position == nil:
			empty++

			if complete {
				_, inSource := want[txids[i]]
				require.False(t, inSource, "transaction %d has a position and none was written", i)
			}
		default:
			require.Equal(t, want[txids[i]], lane.FromSigned(*position), "transaction %d", i)
		}
	}

	require.NoError(t, rows.Err())

	return empty
}

// A plan is accepted only with a TID range scan of the partition and none of the scans or joins that
// read a row at a time.
func TestLaneCoinPlanCheck(t *testing.T) {
	node := func(kind, relation string, children ...string) string {
		out := `{"Node Type": "` + kind + `"`
		if relation != "" {
			out += `, "Relation Name": "` + relation + `"`
		}

		if len(children) > 0 {
			out += `, "Plans": [` + strings.Join(children, ",") + `]`
		}

		return out + "}"
	}
	plan := func(root string) []byte { return []byte(`[{"Plan": ` + root + `}]`) }

	good := plan(node("ModifyTable", "utxo_p0", node("Hash Join", "", node("Tid Range Scan", "utxo_p0"), node("Hash", "", node("Function Scan", "")))))
	require.NoError(t, checkCoinPlan(good, `"utxo_p0"`))
	require.NoError(t, checkCoinPlan(plan(node("Tid Range Scan", "utxo_p0")), `"utxo_p0"`))

	for name, bad := range map[string][]byte{
		"a nested loop":             plan(node("Nested Loop", "", node("Tid Range Scan", "utxo_p0"), node("Tid Scan", "utxo_p1"))),
		"a tid scan of it":          plan(node("Nested Loop", "", node("Function Scan", ""), node("Tid Scan", "utxo_p0"))),
		"a seq scan of it":          plan(node("Seq Scan", "utxo_p0")),
		"an index scan of it":       plan(node("Hash Join", "", node("Tid Range Scan", "utxo_p0"), node("Index Scan", "utxo_p0"))),
		"a range scan of another":   plan(node("Tid Range Scan", "utxo_p1")),
		"an empty plan":             []byte(`[]`),
		"something that is no plan": []byte(`no`),
	} {
		require.Error(t, checkCoinPlan(bad, `"utxo_p0"`), name)
	}
}

// A fresh, vacuumed partition written by 16 writers keeps most of its updates on their page. It has
// a database of its own, since the statistics of other tests' sessions reach it up to 10 seconds late.
func TestWriteLaneCoinPositionsStayOnThePage(t *testing.T) {
	s, ctx := newLaneCopyStore(t)
	pool := laneConversionPool(t, ctx, s)

	const txs, outputs = 20_000, 10

	txids := seedCoinRows(t, ctx, pool, txs, outputs)

	// Every transaction has a position, so every output not already held is written.
	positions := testCoinPositions{}
	for i, txid := range txids {
		positions[txid] = lane.Pack(lane.BackfillLane, uint64(1_000_000+i)) //nolint:gosec // a small test value
	}

	_, err := pool.Exec(ctx, `VACUUM utxo_p0`)
	require.NoError(t, err)

	opts := CoinWriteOptions{MinFree: 1, Out: io.Discard, FreeDisk: func(context.Context) (uint64, string, error) { return 100 << 30, "/data", nil }}

	n, err := writeLaneCoinPositions(ctx, pool, positions.source, opts, coinTuning{pageSpan: 8, rotation: 8, writers: coinWriters})
	require.NoError(t, err)
	require.Positive(t, n)

	var updated, hot int64

	require.Eventually(t, func() bool {
		_, fErr := pool.Exec(ctx, `SELECT pg_stat_force_next_flush()`)
		require.NoError(t, fErr)
		require.NoError(t, pool.QueryRow(ctx, `SELECT coalesce(n_tup_upd, 0), coalesce(n_tup_hot_upd, 0) FROM pg_stat_user_tables WHERE relname = 'utxo_p0'`).Scan(&updated, &hot))

		return updated >= n
	}, 30*time.Second, 200*time.Millisecond, "the statistics of the %d updates arrive", n)

	share := float64(hot) / float64(updated)
	t.Logf("%d of %d updates were HOT: %.1f%% (%d outputs written)", hot, updated, 100*share, n)
	require.GreaterOrEqual(t, share, 0.8)

	// A page holding a row too large to stay beside the rest: the others are updated in place and
	// only that row moves to another page.
	_, err = pool.Exec(ctx, `TRUNCATE utxo`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `ALTER TABLE utxo_p0 SET (fillfactor = 80)`)
	require.NoError(t, err)

	const insertRows = `INSERT INTO utxo (satoshis, created_height, spendable_from, leaf, ukey, txid, script)
SELECT t.i, 1, 0, 0, (substr(encode(t.txid, 'hex'), 1, 24) || '00000000')::uuid, t.txid, %s
  FROM (SELECT i, set_byte(decode(md5(i::text) || md5(i::text || 'x'), 'hex'), 0, 0) AS txid FROM generate_series(%d, %d) i) t`

	const bigRow = 1_000_000

	// The large row is first, so the page fills to its fillfactor around it and has room left for the others to grow, not for it.
	_, err = pool.Exec(ctx, fmt.Sprintf(insertRows, `(SELECT decode(substr(string_agg(md5(g::text), ''), 1, 3700), 'hex') FROM generate_series(1, 120) g)`, bigRow, bigRow))
	require.NoError(t, err)
	_, err = pool.Exec(ctx, fmt.Sprintf(insertRows, `decode(repeat('ab', 40), 'hex')`, 1, 60))
	require.NoError(t, err)

	rowBlocks := func() map[int64]uint32 {
		rows, qErr := pool.Query(ctx, `SELECT satoshis, ctid FROM utxo_p0`)
		require.NoError(t, qErr)

		defer rows.Close()

		out := map[int64]uint32{}

		for rows.Next() {
			var (
				satoshis int64
				tid      pgtype.TID
			)

			require.NoError(t, rows.Scan(&satoshis, &tid))

			out[satoshis] = tid.BlockNumber
		}

		require.NoError(t, rows.Err())

		return out
	}

	before := rowBlocks()
	require.Zero(t, before[bigRow], "the large row is on the first page")

	var beside int

	for satoshis, block := range before {
		if satoshis != bigRow && block == 0 {
			beside++
		}
	}

	require.Greater(t, beside, 10, "the first page also holds many small rows")

	pageRows, err := pool.Query(ctx, `SELECT satoshis, txid FROM utxo_p0`)
	require.NoError(t, err)

	defer pageRows.Close()

	pagePositions := testCoinPositions{}

	for pageRows.Next() {
		var (
			satoshis int64
			txid     []byte
		)

		require.NoError(t, pageRows.Scan(&satoshis, &txid))

		pagePositions[chainhash.Hash(txid)] = lane.Pack(lane.BackfillLane, uint64(satoshis)) //nolint:gosec // a small test value
	}

	require.NoError(t, pageRows.Err())
	pageRows.Close()

	n, err = writeLaneCoinPositions(ctx, pool, pagePositions.source, opts, coinTuning{pageSpan: 8, rotation: 8, writers: 1})
	require.NoError(t, err)
	require.Equal(t, int64(len(pagePositions)), n)

	after := rowBlocks()
	require.Len(t, after, len(before))

	for satoshis, block := range before {
		if satoshis == bigRow {
			require.NotEqual(t, block, after[satoshis], "the large row had no room and moved to another page")
			continue
		}

		require.Equal(t, block, after[satoshis], "row %d was updated in place", satoshis)
	}
}
