package utxoset

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

type laneScanTracer struct {
	ctx               context.Context
	closed, cancelled bool
}

func (tr *laneScanTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if data.SQL == fmt.Sprintf(laneJournalScanSQL, ", lane_position", "spend_journal_3") {
		tr.ctx = ctx
	}
	return ctx
}

func (tr *laneScanTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if tr.ctx != nil && tr.ctx == ctx {
		tr.closed = true
		tr.cancelled = ctx.Err() != nil
	}
}

// lanePrunerMetric reads one series of a lane pruner counter from the default registry, 0 when
// absent.
func lanePrunerMetric(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != name {
			continue
		}

	metrics:
		for _, m := range f.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}

			for k, v := range labels {
				if got[k] != v {
					continue metrics
				}
			}

			return m.GetCounter().GetValue()
		}
	}

	return 0
}

func journalVerdicts(t *testing.T, today, lanes, reason string) float64 {
	return lanePrunerMetric(t, "teranode_lane_pruner_verdicts_total", map[string]string{
		"store": lanereader.PruneStoreUtxoset, "today": today, "lanes": lanes, "reason": reason})
}

func journalReads(t *testing.T, kind string) float64 {
	return lanePrunerMetric(t, "teranode_lane_pruner_extra_reads_total", map[string]string{"store": lanereader.PruneStoreUtxoset, "kind": kind})
}

// installJournalLaneIndex installs a lane index of a main chain of heights 1 to 300, block ID =
// height, settle depth 100, where block h takes took[h] beside one filler position in lane 250.
func installJournalLaneIndex(t *testing.T, took map[uint32][]uint64) {
	t.Helper()

	hash := func(id uint32) chainhash.Hash {
		var h chainhash.Hash
		binary.LittleEndian.PutUint32(h[:], id)
		h[31] = 4

		return h
	}

	idx := lane.NewIndex(100)

	for h := uint32(1); h <= 300; h++ {
		byLane := map[uint8]*roaring64.Bitmap{250: roaring64.BitmapOf(uint64(h))}

		for _, p := range took[h] {
			l, pos := lane.Unpack(p)
			if byLane[l] == nil {
				byLane[l] = roaring64.New()
			}

			byLane[l].Add(pos)
		}

		var rows []lane.MapRow

		for l, bm := range byLane {
			r, err := lane.BuildMapRows(l, bm)
			require.NoError(t, err)

			rows = append(rows, r...)
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: h, Height: h, Hash: hash(h), Parent: hash(h - 1)}, rows))
	}

	require.NoError(t, idx.SetTip(hash(300)))

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })
}

// spendWith creates a transaction spending output vout of parent, with opts (a lane position, a
// block), and applies its spend at height.
func spendWith(t *testing.T, s *Store, ctx context.Context, parent *bt.Tx, vout, height uint32, opts ...utxo.CreateOption) *bt.Tx {
	t.Helper()

	child := childOf(t, parent, vout)

	_, err := s.Create(ctx, child, height, opts...)
	require.NoError(t, err)

	_, err = spendOnly(ctx, s, child, height)
	require.NoError(t, err)

	return child
}

// Positions in the lane index: parents in lane 7, spenders in lane 9.
var (
	journalParentPos  = lane.Pack(7, 500) // block 150: below the floor
	journalSettled    = lane.Pack(9, 40)  // block 190: below the floor
	journalSettled2   = lane.Pack(9, 42)  // block 190: below the floor
	journalSettled3   = lane.Pack(9, 43)  // block 190: below the floor
	journalSettled4   = lane.Pack(9, 44)  // block 190: below the floor
	journalSettled5   = lane.Pack(9, 45)  // block 190: below the floor
	journalCoinbase   = lane.Pack(7, 501) // no block: a coinbase no row lists
	journalShallow    = lane.Pack(9, 41)  // block 250: 50 deep
	journalUnmined    = lane.Pack(9, 99)  // no block
	journalIndexBlock = map[uint32][]uint64{
		150: {journalParentPos},
		190: {journalSettled, journalSettled2, journalSettled3, journalSettled4, journalSettled5},
		250: {journalShallow},
		260: {lane.Pack(7, 1000), lane.Pack(9, 1000)},
	}
)

// newUncheckpointedLaneCopyStore is newLaneCopyStore with no checkpoints, so the copy-forward also
// carries the spends of transactions mined at test heights.
func newUncheckpointedLaneCopyStore(t *testing.T) (*Store, context.Context) {
	t.Helper()

	s, ctx := newUncheckpointedLaneStore(t)
	require.NoError(t, s.PrepareLaneSchema(ctx))

	full := reopenWithFlag(t, s, true)
	require.True(t, full.laneCoinColumn)

	return full, ctx
}

// TestJournalDropJudgesEveryRowByTheLaneRule retires a journal partition at shadow and checks each of
// its rows is judged beside today's decision: carried forward for a waiting spender is today's keep,
// for a recently mined one keep_undo, and dropped is its delete.
func TestJournalDropJudgesEveryRowByTheLaneRule(t *testing.T) {
	s, ctx := newUncheckpointedLaneCopyStore(t)
	installJournalLaneIndex(t, journalIndexBlock)

	parent := mkTx(t, 6, 5_000)
	_, err := s.Create(ctx, parent, 1_000, utxo.WithLanePosition(journalParentPos), minedAt(1_000, 1))
	require.NoError(t, err)

	// Carried: the spender waits to be mined, and no block took it. Both keep.
	spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(journalUnmined))
	// Dropped: the spender was mined at 1,010, below the journal's keep height, and its position is
	// settled. Both delete.
	spendWith(t, s, ctx, parent, 1, 1_010, utxo.WithLanePosition(journalSettled), minedAt(1_010, 2))
	// Dropped, but the spender's block is only 50 deep. Today deletes, lanes keeps.
	spendWith(t, s, ctx, parent, 2, 1_010, utxo.WithLanePosition(journalShallow), minedAt(1_010, 3))
	// Dropped, and the spender has no position. Lanes cannot judge.
	spendWith(t, s, ctx, parent, 3, 1_010, minedAt(1_010, 4))
	// Carried, as it still waits to be mined, while the lane index says a deep block took it: the
	// direction that must never happen in a soak, counted.
	spendWith(t, s, ctx, parent, 4, 1_010, utxo.WithLanePosition(journalSettled2))
	// Carried because its spender, spent at 1,010, was mined at 1,500, at or above the journal's keep
	// height: today keeps the row as the undo copy a reorg may need, not for the parent check, so it
	// counts keep_undo, outside the direction that must stay at zero.
	minedLate := spendWith(t, s, ctx, parent, 5, 1_010, utxo.WithLanePosition(journalSettled3))
	_, err = s.SetMinedMulti(ctx, hashes(minedLate), utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 1_500, OnLongestChain: true})
	require.NoError(t, err)

	// Dropped: a coinbase's output, spent by a settled spender. No row lists a coinbase, so the
	// journal row's coinbase flag has lanes count it apart instead of as an unmined parent.
	coinbase := mkTx(t, 2, 5_000)
	_, err = s.Create(ctx, coinbase, 800, utxo.WithSetCoinbase(true), utxo.WithLanePosition(journalCoinbase), minedAt(800, 11))
	require.NoError(t, err)
	spendWith(t, s, ctx, coinbase, 0, 1_010, utxo.WithLanePosition(journalSettled4), minedAt(1_010, 12))
	// Carried: a coinbase's output spent by a waiting spender the index says a deep block took. The
	// kept row's coinbase flag is read too, so lanes cannot judge it rather than keep an unmined parent.
	spendWith(t, s, ctx, coinbase, 1, 1_010, utxo.WithLanePosition(journalSettled5))

	// A journal partition above the cutoff, which does not retire, so the pass is no backlog.
	require.NoError(t, s.ensureSpendJournalPartition(ctx, 1_700))

	require.NoError(t, s.SetBlockHeight(1_728))

	before := map[string]float64{
		"both keep":     journalVerdicts(t, lanereader.PruneKeep, lanereader.PruneKeep, lanereader.ReasonSpenderUnmined),
		"both delete":   journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled),
		"today only":    journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow),
		"no position":   journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonNoPosition),
		"lanes only":    journalVerdicts(t, lanereader.PruneKeep, lanereader.PruneDelete, lanereader.ReasonSettled),
		"undo":          journalVerdicts(t, lanereader.PruneKeepUndo, lanereader.PruneDelete, lanereader.ReasonSettled),
		"coinbase":      journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonCoinbase),
		"kept coinbase": journalVerdicts(t, lanereader.PruneKeep, lanereader.PruneCannotJudge, lanereader.ReasonCoinbase),
		"rows":          journalReads(t, "journal_row"),
		"positions":     journalReads(t, "position"),
		"leaf_error":    journalUnjudged(t, "leaf_error"),
	}

	dropped, err := s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)
	require.Positive(t, dropped)
	require.Equal(t, before["leaf_error"], journalUnjudged(t, "leaf_error"), "the judging finished")

	require.Equal(t, before["both keep"]+1, journalVerdicts(t, lanereader.PruneKeep, lanereader.PruneKeep, lanereader.ReasonSpenderUnmined))
	require.Equal(t, before["both delete"]+1, journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled))
	require.Equal(t, before["today only"]+1, journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow))
	require.Equal(t, before["no position"]+1, journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonNoPosition))
	require.Equal(t, before["lanes only"]+1, journalVerdicts(t, lanereader.PruneKeep, lanereader.PruneDelete, lanereader.ReasonSettled))
	require.Equal(t, before["undo"]+1, journalVerdicts(t, lanereader.PruneKeepUndo, lanereader.PruneDelete, lanereader.ReasonSettled))
	require.Equal(t, before["coinbase"]+1, journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonCoinbase))
	require.Equal(t, before["kept coinbase"]+1, journalVerdicts(t, lanereader.PruneKeep, lanereader.PruneCannotJudge, lanereader.ReasonCoinbase))
	require.Equal(t, before["rows"]+8, journalReads(t, "journal_row"))
	require.Equal(t, before["positions"]+8, journalReads(t, "position"), "each spender's position; the parent's is on the journal row")

	_, judged := s.laneJudgedLeaves.Load(uint32(1_010 / SpendJournalPartitionBlocks))
	require.True(t, judged, "the partition is remembered as judged")

	// Today's decision is the one acted on: the carried rows survive, the rest are gone.
	for vout, carried := range []bool{true, false, false, false, true, true} {
		_, ok := journalLane(t, s, ctx, parent, uint32(vout)) //nolint:gosec // five outputs
		require.Equal(t, carried, ok, "output %d", vout)
	}
}

// TestJournalDropReadsTheParentsPositionWithoutTheCoinColumn: on a database without
// spend_journal.lane_position, the parent's position is read from its own records.
func TestJournalDropReadsTheParentsPositionWithoutTheCoinColumn(t *testing.T) {
	s, ctx := newLaneStore(t)
	require.False(t, s.laneCoinColumn)
	installJournalLaneIndex(t, journalIndexBlock)

	parent := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, parent, 1_000, utxo.WithLanePosition(journalParentPos), minedAt(1_000, 1))
	require.NoError(t, err)

	spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(journalSettled), minedAt(1_010, 2))

	require.NoError(t, s.SetBlockHeight(1_728))

	settled := journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled)
	positions := journalReads(t, "position")

	// Nothing carried: the log line says every kept row was judged, none probed for. A batch of one
	// makes the full-batch flush count the row. This judge's counts are never added to the metrics.
	batch := laneJudgeBatch
	laneJudgeBatch = 1
	t.Cleanup(func() { laneJudgeBatch = batch })

	carry, err := s.collectCopyForward(ctx, 1_440)
	require.NoError(t, err)
	require.Empty(t, carry.ukeys)

	cov, err := s.newLaneJournalJudge(carry, 1).judgeLeafRows(ctx, uint32(1_010/SpendJournalPartitionBlocks))
	require.NoError(t, err)
	require.Equal(t, 1, cov.rows)
	require.True(t, cov.keptDone)
	require.Zero(t, cov.probed)

	_, err = s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)

	require.Equal(t, settled+1, journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled))
	require.Equal(t, positions+2, journalReads(t, "position"), "the spender's and the parent's")
}

// TestJournalDropAtOffJudgesNothing: with no lane reader, the drop reads nothing more and counts
// nothing.
func TestJournalDropAtOffJudgesNothing(t *testing.T) {
	s, ctx := newTestStore(t)

	lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
	require.Nil(t, lanereader.Current())

	parent := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, parent, 1_000, minedAt(1_000, 1))
	require.NoError(t, err)

	spendWith(t, s, ctx, parent, 0, 1_010, minedAt(1_010, 2))

	require.NoError(t, s.SetBlockHeight(1_728))

	rows := journalReads(t, "journal_row")
	noPosition := journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonNoPosition)

	dropped, err := s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)
	require.Positive(t, dropped)

	require.Equal(t, rows, journalReads(t, "journal_row"))
	require.Equal(t, noPosition, journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonNoPosition))
	require.Zero(t, judgedLeaves(s), "no partition judged at off")
}

// judgedLeaves counts the journal partitions the lane rule has judged in this store.
func judgedLeaves(s *Store) int {
	n := 0

	s.laneJudgedLeaves.Range(func(any, any) bool {
		n++

		return true
	})

	return n
}

func journalUnjudged(t *testing.T, reason string) float64 {
	return lanePrunerMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreUtxoset, "reason": reason})
}

// TestJournalDropJudgingIsBoundedAndNeverHoldsTheDrop: a pass whose time budget is spent judges
// nothing more, counts the partition unjudged, and still drops it, carrying the waiting spend.
func TestJournalDropJudgingIsBoundedAndNeverHoldsTheDrop(t *testing.T) {
	s, ctx := newLaneCopyStore(t)
	installJournalLaneIndex(t, journalIndexBlock)

	budget := laneJudgePassBudget
	laneJudgePassBudget = 0
	t.Cleanup(func() { laneJudgePassBudget = budget })

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 1_000, utxo.WithLanePosition(journalParentPos), minedAt(1_000, 1))
	require.NoError(t, err)

	spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(journalUnmined))
	spendWith(t, s, ctx, parent, 1, 1_010, utxo.WithLanePosition(journalSettled), minedAt(1_010, 2))

	require.NoError(t, s.SetBlockHeight(1_728))

	unjudged := journalUnjudged(t, "budget")
	rows := journalReads(t, "journal_row")

	dropped, err := s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)
	require.Positive(t, dropped)

	require.Equal(t, unjudged+1, journalUnjudged(t, "budget"))
	require.Equal(t, rows, journalReads(t, "journal_row"), "no row read")
	require.Zero(t, judgedLeaves(s), "a partition the budget skipped is not remembered as judged")

	_, carried := journalLane(t, s, ctx, parent, 0)
	require.True(t, carried, "the waiting spend is carried")

	_, kept := journalLane(t, s, ctx, parent, 1)
	require.False(t, kept, "the mined spend dropped with its partition")
}

// TestJournalDropJudgesNoBacklog: a pass retiring more than one journal partition, a backlog, judges
// none of them, so catching up is never slowed.
func TestJournalDropJudgesNoBacklog(t *testing.T) {
	s, ctx := newLaneCopyStore(t)
	installJournalLaneIndex(t, journalIndexBlock)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 700, utxo.WithLanePosition(journalParentPos), minedAt(700, 1))
	require.NoError(t, err)

	// Spends at 710 and 1,010 land in two journal partitions, both below the cutoff at 1,440.
	spendWith(t, s, ctx, parent, 0, 710, utxo.WithLanePosition(journalSettled), minedAt(710, 2))
	spendWith(t, s, ctx, parent, 1, 1_010, utxo.WithLanePosition(journalSettled2), minedAt(1_010, 3))

	require.NoError(t, s.SetBlockHeight(1_728))

	backlog := journalUnjudged(t, "backlog")
	rows := journalReads(t, "journal_row")

	_, err = s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)

	require.Equal(t, backlog+2, journalUnjudged(t, "backlog"))
	require.Equal(t, rows, journalReads(t, "journal_row"))
	require.Zero(t, judgedLeaves(s), "a backlog partition is not remembered as judged")
}

// TestJournalLeafIsJudgedOnce: a partition already judged in this process is not judged again by a
// later pass, as when its drop failed and is retried.
func TestJournalLeafIsJudgedOnce(t *testing.T) {
	s, ctx := newLaneCopyStore(t)
	installJournalLaneIndex(t, journalIndexBlock)

	s.laneJudgedLeaves.Store(uint32(1_010/SpendJournalPartitionBlocks), struct{}{})

	parent := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, parent, 1_000, utxo.WithLanePosition(journalParentPos), minedAt(1_000, 1))
	require.NoError(t, err)

	spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(journalSettled), minedAt(1_010, 2))

	require.NoError(t, s.SetBlockHeight(1_728))

	rows := journalReads(t, "journal_row")

	_, err = s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)

	require.Equal(t, rows, journalReads(t, "journal_row"))
}

// TestJournalDropCountsAFailedJudgeAndStillDrops: a read the judging needs fails, the partition counts
// leaf_error, its log line says how far the judging got, and the drop goes on, carrying the waiting spend.
func TestJournalDropCountsAFailedJudgeAndStillDrops(t *testing.T) {
	const (
		badPositions = "SELECT no_such_column FROM tx_ident WHERE $1::smallint[] IS NULL AND $2::bytea[] IS NULL"
		// The kept rows' probe: refused when prepared, failing as its rows stream, and a row it cannot scan.
		keptRefused = "SELECT no_such_column%s FROM %s WHERE $1::uuid[] IS NULL AND $2::bytea[] IS NULL AND $3::bytea[] IS NULL"
		keptFails   = "SELECT j.ukey, j.txid, j.spending_txid, j.flags%s FROM %s j, unnest($1::uuid[], $2::bytea[], $3::bytea[]) AS k(ukey, txid, spender) WHERE j.ukey = k.ukey AND 1 / (j.created_height - j.created_height) = 1"
		keptBadRow  = "SELECT j.ukey, j.txid, j.spending_txid, 'x'::text%s FROM %s j WHERE $1::uuid[] IS NOT NULL AND $2::bytea[] IS NOT NULL AND $3::bytea[] IS NOT NULL"
		// The scan: refused when prepared, and a row it cannot scan.
		scanRefused = "SELECT no_such_column%s FROM %s"
		scanBadRow  = "SELECT ukey, txid, spending_txid, 'x'::text%s FROM %s"
	)

	for _, tc := range []struct {
		name                  string
		positions, kept, scan string
		batch                 int
		nothingCarried        bool
		keptDone              bool
		keptJudged            int
		checkScan             bool
	}{
		{name: "the kept rows' position read fails", positions: badPositions},
		{name: "the kept rows' probe is refused", kept: keptRefused},
		{name: "the kept rows' probe fails as it streams", kept: keptFails},
		{name: "a kept row cannot be scanned", kept: keptBadRow},
		{name: "the scan is refused", scan: scanRefused, keptDone: true, keptJudged: 1},
		{name: "a scanned row cannot be scanned", scan: scanBadRow, keptDone: true, keptJudged: 1},
		{name: "the last batch's position read fails", positions: badPositions, nothingCarried: true, keptDone: true},
		{name: "a full batch's position read fails", positions: badPositions, batch: 1, nothingCarried: true, keptDone: true, checkScan: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tracer *laneScanTracer
			if tc.checkScan {
				tracer = &laneScanTracer{}
				poolTracer = tracer
				t.Cleanup(func() { poolTracer = nil })
			}
			s, ctx := newLaneCopyStore(t)
			installJournalLaneIndex(t, journalIndexBlock)

			parent := mkTx(t, 2, 5_000)
			_, err := s.Create(ctx, parent, 1_000, utxo.WithLanePosition(journalParentPos), minedAt(1_000, 1))
			require.NoError(t, err)

			if tc.nothingCarried {
				spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(journalSettled2), minedAt(1_010, 3))
			} else {
				spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(journalUnmined))
			}

			spendWith(t, s, ctx, parent, 1, 1_010, utxo.WithLanePosition(journalSettled), minedAt(1_010, 2))

			require.NoError(t, s.SetBlockHeight(1_728))

			positions, kept, scan, batch := lanePositionsQuery, laneJournalKeptQuery, laneJournalScanQuery, laneJudgeBatch
			t.Cleanup(func() {
				lanePositionsQuery, laneJournalKeptQuery, laneJournalScanQuery, laneJudgeBatch = positions, kept, scan, batch
			})

			if tc.positions != "" {
				lanePositionsQuery = tc.positions
			}

			if tc.kept != "" {
				laneJournalKeptQuery = tc.kept
			}

			if tc.scan != "" {
				laneJournalScanQuery = tc.scan
			}

			if tc.batch > 0 {
				laneJudgeBatch = tc.batch
			}

			leafErrors := journalUnjudged(t, "leaf_error")

			// What the log line reports, from a judge whose counts are never added to the metrics.
			carry, err := s.collectCopyForward(ctx, 1_440)
			require.NoError(t, err)

			cov, err := s.newLaneJournalJudge(carry, 1).judgeLeafRows(ctx, uint32(1_010/SpendJournalPartitionBlocks))
			require.Error(t, err)
			if tracer != nil {
				require.True(t, tracer.closed, "the journal scan must close")
				require.True(t, tracer.cancelled, "the scan must be cancelled before rows are closed")
			}
			require.Equal(t, tc.keptDone, cov.keptDone)
			require.Equal(t, tc.keptJudged, cov.kept)
			require.Equal(t, tc.keptJudged, cov.rows, "only judged rows are counted")

			// Only carried spends whose rows were judged count as probed: all of them once the probe
			// finished, none when its first batch failed.
			probed := 0
			if tc.keptDone {
				probed = len(carry.ukeys)
			}

			require.Equal(t, probed, cov.probed)
			require.NotZero(t, cov.total, "the row count, or -1 when unknown, survives the failure")

			dropped, err := s.dropSpendJournalPartitionsBelow(ctx, 1_440)
			require.NoError(t, err)
			require.Positive(t, dropped)

			require.Equal(t, leafErrors+1, journalUnjudged(t, "leaf_error"))
			require.Equal(t, 1, judgedLeaves(s), "a partition whose judging failed is not judged again")

			_, carried := journalLane(t, s, ctx, parent, 0)
			require.Equal(t, !tc.nothingCarried, carried, "only a waiting spend is carried")

			_, keptRow := journalLane(t, s, ctx, parent, 1)
			require.False(t, keptRow, "the mined spend dropped with its partition")
		})
	}
}

// TestJournalDropBudgetCutsAJudgingShort: the pass's budget ends a partition's judging part way, the
// partition counts leaf_error, and the drop goes on. The kept rows, spent last so they sit at the end
// of the scan, are judged before the scan the budget cuts.
func TestJournalDropBudgetCutsAJudgingShort(t *testing.T) {
	s, ctx := newUncheckpointedLaneCopyStore(t)
	installJournalLaneIndex(t, journalIndexBlock)

	budget, scan := laneJudgePassBudget, laneJournalScanQuery
	// Room for the keeps on a slow runner, and a scan whose first row comes after ten seconds.
	laneJudgePassBudget = 3 * time.Second
	laneJournalScanQuery = "SELECT ukey, txid, spending_txid, flags%s FROM %s, pg_sleep(10)"

	t.Cleanup(func() { laneJudgePassBudget, laneJournalScanQuery = budget, scan })

	parent := mkTx(t, 4, 5_000)
	_, err := s.Create(ctx, parent, 1_000, utxo.WithLanePosition(journalParentPos), minedAt(1_000, 1))
	require.NoError(t, err)

	// Dropped: two spenders mined deep, read first.
	spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(journalSettled), minedAt(1_010, 2))
	spendWith(t, s, ctx, parent, 1, 1_010, utxo.WithLanePosition(journalShallow), minedAt(1_010, 3))
	// Carried, read last: a waiting spender no block took, and one the index says a deep block took.
	spendWith(t, s, ctx, parent, 2, 1_010, utxo.WithLanePosition(journalUnmined))
	spendWith(t, s, ctx, parent, 3, 1_010, utxo.WithLanePosition(journalSettled2))

	require.NoError(t, s.ensureSpendJournalPartition(ctx, 1_700))
	require.NoError(t, s.SetBlockHeight(1_728))

	// The partition's row count the log reports the share against, from the statistics.
	leaf := fmt.Sprintf("spend_journal_%d", 1_010/SpendJournalPartitionBlocks)
	_, err = s.pool.Exec(ctx, "ANALYZE "+leaf)
	require.NoError(t, err)

	var total int64
	require.NoError(t, s.pool.QueryRow(ctx, laneJournalRowsSQL, leaf).Scan(&total))
	// At least the 4 rows ANALYZE counted; another connection's deferred statistics flush can add to it.
	require.GreaterOrEqual(t, total, int64(4))

	before := map[string]float64{
		"leaf_error":  journalUnjudged(t, "leaf_error"),
		"both keep":   journalVerdicts(t, lanereader.PruneKeep, lanereader.PruneKeep, lanereader.ReasonSpenderUnmined),
		"lanes only":  journalVerdicts(t, lanereader.PruneKeep, lanereader.PruneDelete, lanereader.ReasonSettled),
		"both delete": journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled),
		"today only":  journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow),
		"rows":        journalReads(t, "journal_row"),
	}

	// What the partition's log line reports, from a judge whose counts are never added to the metrics.
	carry, err := s.collectCopyForward(ctx, 1_440)
	require.NoError(t, err)

	l := s.newLaneJournalJudge(carry, 1)
	judgeCtx, cancel := context.WithDeadline(ctx, l.deadline)
	cov, err := l.judgeLeafRows(judgeCtx, uint32(1_010/SpendJournalPartitionBlocks))
	cancel()
	require.Error(t, err, "the scan outlasts the budget")
	require.Equal(t, 2, cov.rows)
	require.GreaterOrEqual(t, cov.total, int64(4))
	require.Equal(t, 2, cov.kept)
	require.True(t, cov.keptDone)
	require.Equal(t, len(carry.ukeys), cov.probed)

	dropped, err := s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)
	require.Positive(t, dropped)
	require.Equal(t, before["leaf_error"]+1, journalUnjudged(t, "leaf_error"))

	require.Equal(t, before["both keep"]+1, journalVerdicts(t, lanereader.PruneKeep, lanereader.PruneKeep, lanereader.ReasonSpenderUnmined))
	require.Equal(t, before["lanes only"]+1, journalVerdicts(t, lanereader.PruneKeep, lanereader.PruneDelete, lanereader.ReasonSettled))
	require.Equal(t, before["both delete"], journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled), "the scan was cut")
	require.Equal(t, before["today only"], journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow), "the scan was cut")
	require.Equal(t, before["rows"]+2, journalReads(t, "journal_row"), "only the kept rows")

	for vout, carried := range []bool{false, false, true, true} {
		_, ok := journalLane(t, s, ctx, parent, uint32(vout)) //nolint:gosec // four outputs
		require.Equal(t, carried, ok, "output %d", vout)
	}
}

// TestLaneLeafCoverageLog pins the coverage words of a partition's log line: the share judged, and
// whether every row today keeps was judged.
func TestLaneLeafCoverageLog(t *testing.T) {
	for _, tc := range []struct {
		name         string
		c            laneLeafCoverage
		total, keeps string
	}{
		{"cut after the keeps", laneLeafCoverage{rows: 1_200, total: 4_800, kept: 261, keptDone: true, probed: 22_000},
			"about 4800 (25.0%)", "all 261 rows today keeps among them (probed for 22000 carried spends)"},
		{"cut in the keeps", laneLeafCoverage{rows: 100, total: 4_800, kept: 100, probed: 10_000},
			"about 4800 (2.1%)", "its kept rows not all judged (100 judged, for the first 10000 carried spends, before it stopped)"},
		{"no statistics", laneLeafCoverage{rows: 5, total: -1, kept: 0, keptDone: true},
			"an unknown number of", "all 0 rows today keeps among them (probed for 0 carried spends)"},
		{"analyzed while empty", laneLeafCoverage{rows: 5, total: 0, kept: 0, keptDone: true},
			"an unknown number of", "all 0 rows today keeps among them (probed for 0 carried spends)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.total, tc.c.ofTotal())
			require.Equal(t, tc.keeps, tc.c.keeps())
		})
	}
}

// TestJournalDropReadsAPreservedParentsPosition: a parent known only by its preserved copy, whose
// journal row carries no position, gives its position from that copy.
func TestJournalDropReadsAPreservedParentsPosition(t *testing.T) {
	s, ctx := newUncheckpointedLaneCopyStore(t)
	installJournalLaneIndex(t, journalIndexBlock)

	parent := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, parent, 1_000, utxo.WithLanePosition(journalParentPos), minedAt(1_000, 1))
	require.NoError(t, err)

	spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(journalSettled), minedAt(1_010, 2))

	// The preserved copy, planted directly: setup through PreserveTransactions would depend on its
	// own conditions for copying.
	_, err = s.pool.Exec(ctx, `
        INSERT INTO preserved_parent (txid, mined_height, block_id, subtree_idx, created_height, preserve_until, lane_position)
        VALUES ($1, 1000, 1, 0, 1000, 5000, $2)`, hashBytes(parent), lane.ToSigned(journalParentPos))
	require.NoError(t, err)

	dropIdentityRow(t, s, ctx, parent)
	_, err = s.pool.Exec(ctx, "DELETE FROM tx_mined WHERE txid = $1", hashBytes(parent))
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, "UPDATE spend_journal SET lane_position = NULL WHERE txid = $1", hashBytes(parent))
	require.NoError(t, err)

	require.NoError(t, s.SetBlockHeight(1_728))

	settled := journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled)

	_, err = s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)

	require.Equal(t, settled+1, journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled))
}

// TestJournalDropReadsNoPositionWithoutTheLaneColumn: a store whose transaction tables have no
// lane_position column reads no position; every row is judged with none.
func TestJournalDropReadsNoPositionWithoutTheLaneColumn(t *testing.T) {
	s, ctx := newLaneStore(t)
	installJournalLaneIndex(t, journalIndexBlock)

	parent := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, parent, 1_000, utxo.WithLanePosition(journalParentPos), minedAt(1_000, 1))
	require.NoError(t, err)

	spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(journalSettled), minedAt(1_010, 2))

	require.NoError(t, s.SetBlockHeight(1_728))

	s.laneColumn = false

	noPosition := journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonNoPosition)
	positions := journalReads(t, "position")

	_, err = s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)

	require.Equal(t, noPosition+1, journalVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonNoPosition))
	require.Equal(t, positions, journalReads(t, "position"), "no position read")
}

// TestJournalDropReadsNothingBeforeTheIndexIsReady: before the lane index's first snapshot every
// verdict would be not_ready, so the retiring partition is not read for the rule, and still drops.
func TestJournalDropReadsNothingBeforeTheIndexIsReady(t *testing.T) {
	s, ctx := newLaneCopyStore(t)

	lanereader.InstallIndex(ulogger.TestLogger{}, lane.NewIndex(100))
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 1_000, utxo.WithLanePosition(journalParentPos), minedAt(1_000, 1))
	require.NoError(t, err)

	spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(journalSettled), minedAt(1_010, 2))

	require.NoError(t, s.SetBlockHeight(1_728))

	notReady := journalUnjudged(t, "not_ready")
	rows := journalReads(t, "journal_row")

	dropped, err := s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)
	require.Positive(t, dropped)

	require.Equal(t, notReady+1, journalUnjudged(t, "not_ready"))
	require.Equal(t, rows, journalReads(t, "journal_row"), "no row read")
	require.Zero(t, judgedLeaves(s), "a partition judged before the index was ready can be judged on a retry")
}

// retirePositions are the own positions of the identity-retirement tests, in lane 7: block 150 takes
// the parent's and the settled child's, below the floor of an index whose tip is 450; block 300, 150
// deep (past the coinbase maturity, short of the 288 retention), takes the shallow child's; only fork
// block 5000 takes the fork child's; no block takes the unmined child's.
var (
	retireParentPos  = lane.Pack(7, 400)
	retireSettledPos = lane.Pack(7, 401)
	retireShallowPos = lane.Pack(7, 402)
	retireForkPos    = lane.Pack(7, 403)
	retireUnminedPos = lane.Pack(7, 404)
	// retireCoinbasePos is a coinbase's position outside the coinbase lane that no block takes.
	retireCoinbasePos = lane.Pack(7, 405)
	// retireLatePos and retireEdgePos are block 150's positions for transactions the store creates
	// inside the retention and exactly one retention below the pruner's height.
	retireLatePos = lane.Pack(7, 407)
	retireEdgePos = lane.Pack(7, 408)
)

// installRetireLaneIndex installs a lane index of a main chain of heights 1 to 450, block ID = height,
// folding at the 288 retention, holding retirePositions, with fork block 5000 at height 410 off 409.
// With a tip it carries the chain on to it, and the blocks 40 below the tip take loserMainPos and,
// on fork block 6000, loserForkPos.
func installRetireLaneIndex(t *testing.T, tip ...uint32) *lane.Index {
	t.Helper()

	top := uint32(450)
	if len(tip) > 0 {
		top = tip[0]
	}

	hash := retireBlockHash
	rowsOf := func(positions ...uint64) []lane.MapRow {
		byLane := map[uint8]*roaring64.Bitmap{}

		for _, p := range positions {
			l, pos := lane.Unpack(p)
			if byLane[l] == nil {
				byLane[l] = roaring64.New()
			}

			byLane[l].Add(pos)
		}

		var rows []lane.MapRow

		for l, bm := range byLane {
			r, err := lane.BuildMapRows(l, bm)
			require.NoError(t, err)

			rows = append(rows, r...)
		}

		return rows
	}

	took := map[uint32][]uint64{150: {retireParentPos, retireSettledPos, retireLatePos, retireEdgePos}, 300: {retireShallowPos}}

	idx := lane.NewIndex(288)

	if len(tip) > 0 {
		took[top-40] = append(took[top-40], loserMainPos)
	}

	for h := uint32(1); h <= top; h++ {
		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: h, Height: h, Hash: hash(h), Parent: hash(h - 1)},
			rowsOf(append([]uint64{lane.Pack(250, uint64(h))}, took[h]...)...)))
	}

	require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 5_000, Height: 410, Hash: hash(5_000), Parent: hash(409)},
		rowsOf(lane.Pack(250, 5_000), retireForkPos)))

	if len(tip) > 0 {
		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 6_000, Height: top - 40, Hash: hash(6_000), Parent: hash(top - 41)},
			rowsOf(lane.Pack(250, 6_000), loserForkPos)))
	}

	require.NoError(t, idx.SetTip(hash(top)))

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	return idx
}

// retireBlockHash is the hash of block id in installRetireLaneIndex's chain.
func retireBlockHash(id uint32) chainhash.Hash {
	var h chainhash.Hash
	binary.LittleEndian.PutUint32(h[:], id)
	h[31] = 5

	return h
}

// retireFixture is a waiting parent created at 1,000 and five waiting children, each spending one of
// its outputs at 1,010: settled, shallow, fork-only, unmined, and one with no position. Nothing is
// mined by a write, only by the lane index, as at lanes.
type retireFixture struct {
	parent                                     *bt.Tx
	settled, shallow, forkOnly, unmined, noPos *bt.Tx
	// coinbase is a waiting coinbase whose position no block takes, which the rule cannot judge.
	coinbase *bt.Tx
}

func newRetireFixture(t *testing.T, s *Store, ctx context.Context) retireFixture {
	t.Helper()

	f := retireFixture{parent: mkTx(t, 5, 5_000)}

	_, err := s.Create(ctx, f.parent, 1_000, utxo.WithLanePosition(retireParentPos))
	require.NoError(t, err)

	f.settled = spendWith(t, s, ctx, f.parent, 0, 1_010, utxo.WithLanePosition(retireSettledPos))
	f.shallow = spendWith(t, s, ctx, f.parent, 1, 1_010, utxo.WithLanePosition(retireShallowPos))
	f.forkOnly = spendWith(t, s, ctx, f.parent, 2, 1_010, utxo.WithLanePosition(retireForkPos))
	f.unmined = spendWith(t, s, ctx, f.parent, 3, 1_010, utxo.WithLanePosition(retireUnminedPos))
	f.noPos = spendWith(t, s, ctx, f.parent, 4, 1_010)

	f.coinbase = mkTx(t, 1, 5_000)
	_, err = s.Create(ctx, f.coinbase, 1_000, utxo.WithSetCoinbase(true), utxo.WithLanePosition(retireCoinbasePos))
	require.NoError(t, err)

	return f
}

// all is every transaction of the fixture, the parent first.
func (f retireFixture) all() []*bt.Tx {
	return []*bt.Tx{f.parent, f.settled, f.shallow, f.forkOnly, f.unmined, f.noPos, f.coinbase}
}

// newLanesRetireStore is a store at lanes with the retirement fixture and lane index, at height 1,728.
func newLanesRetireStore(t *testing.T) (*Store, context.Context, retireFixture) {
	t.Helper()

	s, ctx := newUncheckpointedLaneCopyStore(t)
	installRetireLaneIndex(t)

	f := newRetireFixture(t, s, ctx)
	moveToLanes(s)
	require.NoError(t, s.SetBlockHeight(1_728))

	return s, ctx, f
}

// moveToLanes moves an open store to utxostore_laneMigration lanes without opening it again.
func moveToLanes(s *Store) {
	ts := *s.settings
	ts.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	s.settings = &ts
}

// rowCount counts the rows of table holding tx's txid.
func rowCount(t *testing.T, s *Store, ctx context.Context, table string, tx *bt.Tx) int {
	t.Helper()

	var n int

	require.NoError(t, s.pool.QueryRow(ctx, "SELECT count(*) FROM "+table+" WHERE txid = $1", hashBytes(tx)).Scan(&n))

	return n
}

// identityMetric reads one series of a lane pruner counter for the identity retirement.
func identityMetric(t *testing.T, name, label, value string) float64 {
	return lanePrunerMetric(t, name, map[string]string{"store": lanereader.PruneStoreUtxosetIdentity, label: value})
}

func retiredTotal(t *testing.T) float64 {
	return lanePrunerMetric(t, "utxoset_prune_identities_retired_total", nil)
}

func identityVerdicts(t *testing.T, lanes, reason string) float64 {
	return lanePrunerMetric(t, "teranode_lane_pruner_verdicts_total", map[string]string{
		"store": lanereader.PruneStoreUtxosetIdentity, "today": lanereader.PruneKeep, "lanes": lanes, "reason": reason})
}

// TestLanesRetireIdentityRowsInTheBodyCarry: at lanes the carry before a body drop deletes settled
// identity rows and carries the rest, and the journal carries exactly the survivors' spends. Without
// the lane rule (shadow, no reader, no column, index not ready) it carries every body and says why.
func TestLanesRetireIdentityRowsInTheBodyCarry(t *testing.T) {
	cases := []struct {
		name    string
		lanes   bool
		install func(t *testing.T)
		retires bool
		// notReady is an index with no tip: the pass reads no row for the rule and says so.
		notReady bool
		// noColumn is a store whose tx_ident has no lane_position, which carries as before.
		noColumn bool
		// warns is part of the warning a pass at lanes logs when the lane rule cannot run.
		warns string
	}{
		{name: "lanes", lanes: true, install: func(t *testing.T) { installRetireLaneIndex(t) }, retires: true},
		{name: "lanes, index not ready", lanes: true, notReady: true, warns: "lane index is not ready", install: func(t *testing.T) {
			lanereader.InstallIndex(ulogger.TestLogger{}, lane.NewIndex(100))
			t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })
		}},
		{name: "lanes, no reader", lanes: true, warns: "no lane reader runs", install: func(t *testing.T) {
			lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
		}},
		{name: "lanes, no lane column", lanes: true, noColumn: true, warns: "no lane_position column", install: func(t *testing.T) { installRetireLaneIndex(t) }},
		{name: "shadow", install: func(t *testing.T) { installRetireLaneIndex(t) }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newUncheckpointedLaneCopyStore(t)
			tc.install(t)

			f := newRetireFixture(t, s, ctx)

			if tc.lanes {
				moveToLanes(s)
			}

			if tc.noColumn {
				s.laneColumn = false
			}

			warns := &warnRecorder{}
			s.logger = warns

			require.NoError(t, s.SetBlockHeight(1_728))

			retired := retiredTotal(t)
			settled := identityVerdicts(t, lanereader.PruneDelete, lanereader.ReasonSettled)
			shallow := identityVerdicts(t, lanereader.PruneKeep, lanereader.ReasonParentShallow)
			offChain := identityVerdicts(t, lanereader.PruneKeep, lanereader.ReasonParentOffChain)
			unmined := identityVerdicts(t, lanereader.PruneKeep, lanereader.ReasonParentUnmined)
			noPos := identityVerdicts(t, lanereader.PruneCannotJudge, lanereader.ReasonNoPosition)
			coinbase := identityVerdicts(t, lanereader.PruneCannotJudge, lanereader.ReasonCoinbase)
			journalRows := journalReads(t, "journal_row")
			identityRows := identityMetric(t, "teranode_lane_pruner_extra_reads_total", "kind", "identity_row")
			notReady := identityMetric(t, "teranode_lane_pruner_unjudged_total", "reason", lanereader.ReasonNotReady)

			dropped, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
			require.NoError(t, err)
			require.Positive(t, dropped)

			if tc.warns != "" {
				require.Condition(t, func() bool {
					for _, w := range warns.warns {
						if strings.Contains(w, tc.warns) {
							return true
						}
					}

					return false
				}, "a warning containing %q in %q", tc.warns, warns.warns)
			}

			gone := map[*bt.Tx]bool{}
			if tc.retires {
				gone[f.parent], gone[f.settled] = true, true
			}

			for i, tx := range f.all() {
				require.Equal(t, !gone[tx], rowCount(t, s, ctx, "tx_ident", tx) == 1, "identity row of transaction %d", i)
				require.Equal(t, !gone[tx], rowCount(t, s, ctx, "tx_body_carry", tx) == 1, "carried body of transaction %d", i)
			}

			if tc.retires {
				require.Equal(t, retired+2, retiredTotal(t))
				require.Equal(t, settled+2, identityVerdicts(t, lanereader.PruneDelete, lanereader.ReasonSettled))
				require.Equal(t, shallow+1, identityVerdicts(t, lanereader.PruneKeep, lanereader.ReasonParentShallow))
				require.Equal(t, offChain+1, identityVerdicts(t, lanereader.PruneKeep, lanereader.ReasonParentOffChain))
				require.Equal(t, unmined+1, identityVerdicts(t, lanereader.PruneKeep, lanereader.ReasonParentUnmined))
				require.Equal(t, noPos+1, identityVerdicts(t, lanereader.PruneCannotJudge, lanereader.ReasonNoPosition))
				require.Equal(t, coinbase+1, identityVerdicts(t, lanereader.PruneCannotJudge, lanereader.ReasonCoinbase))
			} else {
				require.Equal(t, retired, retiredTotal(t))
			}

			if tc.notReady {
				require.Equal(t, notReady+1, identityMetric(t, "teranode_lane_pruner_unjudged_total", "reason", lanereader.ReasonNotReady))
				require.Equal(t, identityRows, identityMetric(t, "teranode_lane_pruner_extra_reads_total", "kind", "identity_row"), "no row read for the rule")
			}

			// The journal's copy-forward carries the spends of the surviving identity rows only.
			_, err = s.dropSpendJournalPartitionsBelow(ctx, 1_440)
			require.NoError(t, err)

			for vout, spender := range []*bt.Tx{f.settled, f.shallow, f.forkOnly, f.unmined, f.noPos} {
				_, carried := journalLane(t, s, ctx, f.parent, uint32(vout)) //nolint:gosec // five outputs
				require.Equal(t, !gone[spender], carried, "spend of output %d", vout)
			}

			if tc.lanes {
				require.Equal(t, journalRows, journalReads(t, "journal_row"), "the counting judge runs at shadow only")
			}
		})
	}
}

// TestLanesRetiredFullySpentTransactionIsNotCreatedAgain: a settled transaction whose outputs are all
// spent is retired at lanes; offered again, it must not be created a second time with spendable
// outputs, which would let its already spent outputs be spent again.
func TestLanesRetiredFullySpentTransactionIsNotCreatedAgain(t *testing.T) {
	routes := []struct {
		name  string
		offer func(s *Store, ctx context.Context, tx *bt.Tx) error
	}{
		{"spend and create", func(s *Store, ctx context.Context, tx *bt.Tx) error {
			_, _, err := s.SpendAndCreate(ctx, tx, 1_728, utxo.WithLanePosition(retireSettledPos))
			return err
		}},
		{"locked list", func(s *Store, ctx context.Context, tx *bt.Tx) error {
			res, err := s.SpendAndCreateMulti(ctx, []*bt.Tx{tx}, 1_728, utxo.WithLocked(true))
			if err != nil {
				return err
			}

			return res[0].Err
		}},
	}

	for _, rt := range routes {
		t.Run(rt.name, func(t *testing.T) {
			s, ctx, f := newLanesRetireStore(t)

			spendWith(t, s, ctx, f.settled, 0, 1_010, utxo.WithLanePosition(lane.Pack(7, 406)))
			require.Zero(t, rowCount(t, s, ctx, "utxo", f.settled), "every output of the settled transaction is spent")

			_, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
			require.NoError(t, err)
			require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled), "the settled transaction is retired")

			require.ErrorIs(t, rt.offer(s, ctx, f.settled), errors.ErrUtxoSpendingTxPruned)

			require.Zero(t, rowCount(t, s, ctx, "utxo", f.settled), "no second set of outputs")
			require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled), "no second identity row")
		})
	}
}

// A settled spender stays until its carried spends are a retention old; a replay from 143 blocks below
// its retirement then gets 78 while the undo copy is kept, else not found, and is never created. At lanes
// the journal is kept a retention, or the carry would restamp the spends and nothing would retire.
func TestLanesRetirementWaitsForCarriedSpendsToAge(t *testing.T) {
	for _, tc := range []struct {
		chunk   int
		journal uint32
		// copyKept: the undo copy outlives the pass that retires the spender, so a replay meets 78;
		// otherwise that pass's journal drop takes it and a replay finds its parent retired too.
		copyKept bool
	}{{youngSpendChunk, 0, false}, {1, 0, false}, {youngSpendChunk, 50, false}, {youngSpendChunk, 150, false}, {youngSpendChunk, 600, true}} {
		t.Run(fmt.Sprintf("probe chunk %d, journal retention %d", tc.chunk, tc.journal), func(t *testing.T) {
			prev := youngSpendChunk
			youngSpendChunk = tc.chunk

			t.Cleanup(func() { youngSpendChunk = prev })

			retirementWaitsForCarriedSpendsToAge(t, tc.journal, tc.copyKept)
		})
	}
}

// A read of input lists takes the transactions whose lists before them come to less than the budget,
// and always one, so a list larger than the budget is read alone.
func TestInputsPage(t *testing.T) {
	prev := laneInputsBudget
	t.Cleanup(func() { laneInputsBudget = prev })

	for _, tc := range []struct {
		sizes  []int64
		budget int64
		want   int
	}{
		{[]int64{5, 5, 5}, 1, 1},
		{[]int64{5, 5, 5}, 10, 2},
		{[]int64{5, 5, 5}, 11, 3},
		{[]int64{20, 1}, 10, 1},
		{[]int64{0, 0, 0}, 1, 3},
	} {
		laneInputsBudget = tc.budget
		require.Equal(t, tc.want, inputsPage(tc.sizes), "sizes %v, budget %d", tc.sizes, tc.budget)
	}
}

// The young-spend probe runs on a one-connection pool with a chunk of one input, reading the inputs
// whole and one transaction per read: each read must release the connection before its probes, or the
// pruner pass waits on itself.
func TestLanesYoungSpendProbeOnOneConnection(t *testing.T) {
	for _, budget := range []int64{laneInputsBudget, 1} {
		t.Run(fmt.Sprintf("input budget %d", budget), func(t *testing.T) {
			s, ctx, f := newLanesRetireStore(t)

			prevChunk, prevBudget := youngSpendChunk, laneInputsBudget
			youngSpendChunk, laneInputsBudget = 1, budget

			t.Cleanup(func() { youngSpendChunk, laneInputsBudget = prevChunk, prevBudget })

			cfg := s.pool.Config().Copy()
			cfg.MaxConns = 1

			one, err := pgxpool.NewWithConfig(ctx, cfg)
			require.NoError(t, err)
			t.Cleanup(one.Close)

			base := s.pool
			s.pool = one

			t.Cleanup(func() { s.pool = base })

			var byLeaf [8]laneLeafKeys

			// Three spenders, two of them in one leaf, so a one-transaction read leaves a rest there.
			shared := false

			for _, tx := range []*bt.Tx{f.settled, f.shallow, f.forkOnly} {
				id := hashBytes(tx)
				k := &byLeaf[LeafFor(id)&7]
				k.txids = append(k.txids, id)
				k.inputs = append(k.inputs, 1) // each list's size, as the page read gives it
				shared = shared || len(k.txids) > 1
			}

			require.True(t, shared, "two of the spenders share a leaf")

			bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()

			held, err := s.youngSpenders(bounded, byLeaf[:], 1_000)
			require.NoError(t, err, "the probe gets the pool's one connection")
			require.Len(t, held, 3, "every spend at 1,010 is younger than the cut at 1,000")
		})
	}
}

// retirementWaitsForCarriedSpendsToAge is the body of TestLanesRetirementWaitsForCarriedSpendsToAge.
func retirementWaitsForCarriedSpendsToAge(t *testing.T, journal uint32, copyKept bool) {
	s, ctx, f := newLanesRetireStore(t)
	if journal > 0 {
		s.journalRetention = journal // as New resolves utxostore_spendJournalRetentionBlocks
	}

	shadow := *s.settings
	shadow.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	atLanes := s.settings
	s.settings = &shadow
	require.Equal(t, s.journalRetention, s.journalKeep(), "below lanes the journal keeps what is configured")
	s.settings = atLanes
	require.Equal(t, max(s.journalRetention, s.replayRetention()), s.journalKeep(), "at lanes it keeps at least the retention")
	require.Equal(t, s.journalKeep()+s.widths.SpendJournal, s.undoMaxLife(), "containment drops wait for the journal kept")

	spendWith(t, s, ctx, f.settled, 0, 1_010, utxo.WithLanePosition(lane.Pack(7, 406)))

	require.NoError(t, s.SetBlockHeight(1_700))
	_, err := s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)

	var carriedAt int32
	require.NoError(t, s.pool.QueryRow(ctx, "SELECT max(spent_height) FROM spend_journal WHERE spending_txid = $1", f.settled.TxIDChainHash()[:]).Scan(&carriedAt))
	require.EqualValues(t, 1_700, carriedAt, "the copy-forward restamped the settled transaction's spend")

	retention := s.replayRetention()
	age := utxo.HistoricalSpendAge(retention)

	svc, err := s.GetPrunerService()
	require.NoError(t, err)

	retiredAt := uint32(0)

	for h := uint32(1_701); retiredAt == 0 && h <= 1_700+retention+s.widths.TxBody; h++ {
		require.NoError(t, s.SetBlockHeight(h))
		_, err = svc.Prune(ctx, h, "test")
		require.NoError(t, err)

		if rowCount(t, s, ctx, "tx_ident", f.settled) == 0 {
			retiredAt = h
		}
	}

	require.NotZero(t, retiredAt, "retired within one body partition of its spend reaching the full retention")
	require.GreaterOrEqual(t, retiredAt, 1_700+retention, "kept until its carried spend is a full retention old")
	var kept *int32
	require.NoError(t, s.pool.QueryRow(ctx, "SELECT max(spent_height) FROM spend_journal WHERE spending_txid = $1", f.settled.TxIDChainHash()[:]).Scan(&kept))
	require.Equal(t, copyKept, kept != nil, "whether the undo copy outlived the retiring pass")

	if kept != nil {
		require.EqualValues(t, 1_700, *kept, "never restamped past the height it was carried to")
	}
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.shallow), "150 blocks deep is shallow: at lanes the depth is the retention")

	for _, h := range []uint32{retiredAt - (age - 1), retiredAt - 1, retiredAt} {
		_, _, err = s.SpendAndCreate(ctx, f.settled, h, utxo.WithLanePosition(retireSettledPos))
		if copyKept {
			require.ErrorIs(t, err, errors.ErrUtxoSpendingTxPruned, "a replay at %d, %d below the retirement, is refused", h, retiredAt-h)
		} else {
			require.ErrorIs(t, err, errors.ErrTxNotFound, "a replay at %d, %d below the retirement, finds its parent retired too", h, retiredAt-h)
		}

		require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled))
		require.Zero(t, rowCount(t, s, ctx, "utxo", f.settled))
	}
}

// At lanes, unspending a waiting spender of a retired transaction's output restores that output with
// no identity row behind it, rather than rolling the call back, so the output can be spent again.
func TestLanesUnspendAfterARetirement(t *testing.T) {
	s, ctx, f := newLanesRetireStore(t)

	child := childOf(t, f.settled, 0)
	_, err := s.Create(ctx, child, 1_010, utxo.WithLanePosition(lane.Pack(7, 406)))
	require.NoError(t, err)

	spends, err := spendOnly(ctx, s, child, 1_010)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	_, err = s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled), "the settled transaction is retired")
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", child), "its waiting spender stays")

	require.NoError(t, s.Unspend(ctx, spends))

	other := spendOutput(t, f.settled, 0, 2)
	spends, err = spendOnly(ctx, s, other, 1_729)
	require.NoError(t, err, "the restored output is spendable")
	require.NoError(t, spends[0].Err)
}

// A coinbase has no spends to replay, so at lanes a retired coinbase whose outputs are all spent is
// created again. This pins that behaviour, so a change to it is a deliberate one.
func TestLanesRetiredFullySpentCoinbaseIsCreatedAgain(t *testing.T) {
	s, ctx, _ := newLanesRetireStore(t)

	cbPos := lane.Pack(250, 100)
	cb := mkTx(t, 1, 7_000)
	_, err := s.Create(ctx, cb, 1_000, utxo.WithSetCoinbase(true), utxo.WithLanePosition(cbPos))
	require.NoError(t, err)

	spendWith(t, s, ctx, cb, 0, 1_200, utxo.WithLanePosition(lane.Pack(7, 407)))
	require.Zero(t, rowCount(t, s, ctx, "utxo", cb), "the coinbase's output is spent")

	_, err = s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", cb), "the coinbase is retired")

	_, err = s.Create(ctx, cb, 1_728, utxo.WithSetCoinbase(true), utxo.WithLanePosition(cbPos))
	require.NoError(t, err, "nothing refuses the re-offer")
	require.Equal(t, 1, rowCount(t, s, ctx, "utxo", cb), "its spent output is back")

	other := childOf(t, cb, 0)
	other.Outputs[0].Satoshis-- // not the retired spender: a transaction the store never saw
	_, _, err = s.SpendAndCreate(ctx, other, 1_827, utxo.WithLanePosition(lane.Pack(7, 409)))
	require.ErrorIs(t, err, errors.ErrTxCoinbaseImmature, "the re-created output matures 100 blocks after the height passed to the create")
	_, _, err = s.SpendAndCreate(ctx, other, 1_828, utxo.WithLanePosition(lane.Pack(7, 409)))
	require.NoError(t, err, "then a new transaction spends it")
	require.Zero(t, rowCount(t, s, ctx, "utxo", cb))
}

// At lanes a spend-only replay of a retired transaction passes, so the unwind after a shed finds nothing
// of it held; the coins it spent belong to its settled copy, so the unwind must leave them spent.
func TestLanesSpendOnlyUnwindOfARetiredTransactionKeepsItsInputsSpent(t *testing.T) {
	s, ctx, f := newLanesRetireStore(t)

	spendWith(t, s, ctx, f.settled, 0, 1_010, utxo.WithLanePosition(lane.Pack(7, 406)))

	_, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled), "the settled transaction is retired")

	spends, err := spendOnly(ctx, s, f.settled, 1_728)
	require.NoError(t, err, "a spend-only replay passes")
	require.NoError(t, spends[0].Err)

	err = s.DeleteCompleteAndUnspend(ctx, f.settled.TxIDChainHash(), spends, false)
	unwindErr, ok := utxo.AsUnwindError(err)
	require.True(t, ok, "the unwind is refused, got %v", err)
	require.Equal(t, utxo.UnwindUnownedRecord, unwindErr.Outcome)
	require.Zero(t, rowCount(t, s, ctx, "utxo", f.parent), "the output the settled transaction spent stays spent")
}

// The retirement's creation-age wait reads the store's retention, global_blockHeightRetention plus
// the adjustment: at 200 plus 88 a transaction created 268 blocks back stays.
func TestLanesRetirementUsesTheAdjustedRetention(t *testing.T) {
	opened, ctx, f := newLanesRetireStore(t)

	ts := *opened.settings
	ts.GlobalBlockHeightRetention, ts.UtxoStore.BlockHeightRetentionAdjustment = 200, 88
	opened.settings = &ts

	s := reopenWithFlag(t, opened, true) // New resolves the retention from these settings
	moveToLanes(s)
	require.NoError(t, s.SetBlockHeight(1_728))
	require.EqualValues(t, 288, s.replayRetention(), "New applied the adjustment")

	late := mkTx(t, 1, 7_500)
	_, err := s.Create(ctx, late, 1_460, utxo.WithLanePosition(retireLatePos))
	require.NoError(t, err)

	_, err = s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled), "300 deep and created 728 back: retired")
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", late), "created 268 blocks back, short of 288")
}

// A transaction whose block is 101 to 287 blocks deep keeps its identity row, so a reorg that deep
// replays it cleanly instead of refusing it with error 78 (ErrUtxoSpendingTxPruned) and the block.
func TestLanesReorgPastTheSettleDepthReplaysAKeptTransaction(t *testing.T) {
	s, ctx, f := newLanesRetireStore(t)

	_, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled), "300 blocks deep, past the retention, is retired")
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.shallow), "150 blocks deep, past the settle depth but short of the retention, stays")

	_, _, err = s.SpendAndCreate(ctx, f.shallow, 1_728, utxo.WithLanePosition(retireShallowPos))
	require.ErrorIs(t, err, errors.ErrTxExists, "the replay after a 150-block reorg finds the transaction still there, not a pruned spend (78)")
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.shallow))
}

// A reorg of 151 blocks, past the old fold depth of 100 and short of the lane depth of 288, moves the
// shallow transaction's block off the main chain: the index takes it in place, the transaction is
// judged off the chain, its identity row stays, and it still reads back whole.
func TestLanesReorgShorterThanTheLaneDepthKeepsTheMovedBackTransaction(t *testing.T) {
	s, ctx := newUncheckpointedLaneCopyStore(t)
	idx := installRetireLaneIndex(t)
	f := newRetireFixture(t, s, ctx)
	moveToLanes(s)
	require.NoError(t, s.SetBlockHeight(1_728))

	// A fork from block 299 to height 451 that takes only filler positions, not the shallow
	// transaction's, which block 300 took.
	for h := uint32(300); h <= 451; h++ {
		parent := retireBlockHash(6_000 + h - 1)
		if h == 300 {
			parent = retireBlockHash(299)
		}

		rows, err := lane.BuildMapRows(250, roaring64.BitmapOf(uint64(6_000+h)))
		require.NoError(t, err)
		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 6_000 + h, Height: h, Hash: retireBlockHash(6_000 + h), Parent: parent}, rows))
	}

	require.NoError(t, idx.SetTip(retireBlockHash(6_451)), "the index holds the 151 blocks the reorg takes back")
	require.Equal(t, uint32(451), lanereader.Current().Snapshot().TipHeight())
	require.Equal(t, lanereader.PruneVerdict{Lanes: lanereader.PruneKeep, Reason: lanereader.ReasonParentOffChain},
		lanereader.Current().PruneJudge(lanereader.PruneStoreUtxosetIdentity).Retire(retireShallowPos, false, 1_728),
		"only a block now off the main chain took the moved-back transaction")

	_, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled), "block 150 is still on the main chain, 301 deep, and its transaction is retired")
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.shallow), "the moved-back transaction keeps its identity row")

	meta, err := s.Get(ctx, f.shallow.TxIDChainHash(), fields.Tx)
	require.NoError(t, err)
	require.Equal(t, f.shallow.TxID(), meta.Tx.TxID(), "the moved-back transaction reads back whole for block assembly")
}

// A settled transaction created fewer than the retention blocks below the pruner's height stays; one
// created exactly the retention below it is retired.
func TestLanesRetirementKeepsARecentlyCreatedSettledTransaction(t *testing.T) {
	s, ctx, f := newLanesRetireStore(t)

	late := mkTx(t, 1, 7_500)
	_, err := s.Create(ctx, late, 1_460, utxo.WithLanePosition(retireLatePos))
	require.NoError(t, err)

	edge := mkTx(t, 1, 7_600)
	_, err = s.Create(ctx, edge, 1_440, utxo.WithLanePosition(retireEdgePos))
	require.NoError(t, err)

	_, err = s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled), "the settled transaction created at 1,000 is retired")
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", late), "created 268 blocks below 1,728, inside the 288 retention, it stays")
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", edge), "created exactly 288 blocks below 1,728, it is retired")
}

// A retired transaction whose parent keeps live outputs, replayed once its undo copy is gone, finds its
// input spent by an unknown spender, and a conflicting create-only call writes it again; the PR states
// this as a limit. This pins that behaviour, so a change to it is a deliberate one.
func TestLanesRetiredTransactionReplayWithALiveParent(t *testing.T) {
	s, ctx := newUncheckpointedLaneCopyStore(t)
	installRetireLaneIndex(t)

	parent := mkTx(t, 6, 5_000)
	_, err := s.Create(ctx, parent, 1_000, utxo.WithLanePosition(retireParentPos))
	require.NoError(t, err)

	settled := spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(retireSettledPos))
	moveToLanes(s)
	spendWith(t, s, ctx, settled, 0, 1_010, utxo.WithLanePosition(lane.Pack(7, 406)))

	require.NoError(t, s.SetBlockHeight(1_700))
	_, err = s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)

	svc, err := s.GetPrunerService()
	require.NoError(t, err)

	retiredAt := uint32(0)

	for h := uint32(1_701); retiredAt == 0 && h <= 1_700+s.replayRetention()+s.widths.TxBody; h++ {
		require.NoError(t, s.SetBlockHeight(h))
		_, err = svc.Prune(ctx, h, "test")
		require.NoError(t, err)

		if rowCount(t, s, ctx, "tx_ident", settled) == 0 {
			retiredAt = h
		}
	}

	require.NotZero(t, retiredAt, "the settled transaction retires")
	var copies int
	require.NoError(t, s.pool.QueryRow(ctx, "SELECT count(*) FROM spend_journal WHERE spending_txid = $1", hashBytes(settled)).Scan(&copies))
	require.Zero(t, copies, "the retiring pass dropped its undo copy")
	require.Equal(t, 5, rowCount(t, s, ctx, "utxo", parent), "the parent keeps its five unspent outputs")

	_, _, err = s.SpendAndCreate(ctx, settled, retiredAt-1, utxo.WithLanePosition(retireSettledPos))
	require.ErrorIs(t, err, errors.ErrSpent, "the parent is known, so its spent output reads as spent by someone unknown")
	require.NotErrorIs(t, err, errors.ErrUtxoSpendingTxPruned)
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", settled), "the refused replay writes nothing")

	// The validator's fallback for a block's transaction whose every failed spend is a double spend.
	_, _, err = s.SpendAndCreate(ctx, settled, retiredAt-1, utxo.WithCreateOnly(), utxo.WithConflicting(true), utxo.WithIgnoreLocked(true))
	require.NoError(t, err)

	var md meta.Data
	require.NoError(t, s.GetMeta(ctx, settled.TxIDChainHash(), &md))
	require.True(t, md.Conflicting, "the copy written again is conflicting")
}

// A below-checkpoint list that holds a retired transaction's parent creates the transaction before any
// spend is read, so nothing refuses it; the PR states this as a limit. This pins that behaviour, so a
// change to it is a deliberate one.
func TestLanesRetiredTransactionInABelowCheckpointListWithItsParent(t *testing.T) {
	s, ctx, f := newLanesRetireStore(t)

	spendWith(t, s, ctx, f.settled, 0, 1_010, utxo.WithLanePosition(lane.Pack(7, 406)))
	_, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled), "the settled transaction is retired")

	res, err := s.SpendAndCreateMulti(ctx, []*bt.Tx{f.parent, f.settled}, 1_728,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 1_728}),
		utxo.WithBelowCheckpoint(), utxo.WithCheckpointProven(), utxo.WithLocked(true), utxo.WithIgnoreLocked(true))
	require.NoError(t, err)
	require.Len(t, res, 2)
	require.Error(t, res[0].Err, "the parent's own input is gone")
	require.Error(t, res[1].Err, "the transaction is reported failed with its parent")

	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.settled), "the retired transaction has an identity row again")
	require.Equal(t, 1, rowCount(t, s, ctx, "utxo", f.settled), "and its output back")
}

// TestLanesRetirementKilledBeforeTheCarryIsRerunSafely: a carry failing after a committed retirement
// stops the pass before any drop while the fault lasts; the rerun carries every survivor. One-row
// pages also cover a leaf read across several pages.
func TestLanesRetirementKilledBeforeTheCarryIsRerunSafely(t *testing.T) {
	s, ctx, f := newLanesRetireStore(t)

	batch, carry := laneRetireBatch, laneCarryQuery
	t.Cleanup(func() { laneRetireBatch, laneCarryQuery = batch, carry })

	laneRetireBatch = 1
	laneCarryQuery = "SELECT broken"

	retired := retiredTotal(t)

	for range 2 {
		_, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
		require.Error(t, err)
		require.Positive(t, rowCount(t, s, ctx, "tx_body", f.shallow), "no partition dropped")
	}

	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.parent), "the retirement committed before the carry failed")
	require.Equal(t, retired+1, retiredTotal(t), "the first batch only: the pass stopped at its carry")

	laneCarryQuery = carry

	dropped, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Positive(t, dropped)
	require.Equal(t, retired+2, retiredTotal(t))

	for _, tx := range []*bt.Tx{f.shallow, f.forkOnly, f.unmined, f.noPos} {
		require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", tx))
		require.Zero(t, rowCount(t, s, ctx, "tx_body", tx), "its partition dropped")
		require.Equal(t, 1, rowCount(t, s, ctx, "tx_body_carry", tx), "its body was carried")
	}

	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled))
}

// TestLanesRetirementReadsEveryLeafInPages: the retirement read visits all eight leaves and pages
// through each, so every waiting row below the bound is judged exactly once per pass.
func TestLanesRetirementReadsEveryLeafInPages(t *testing.T) {
	s, ctx := newUncheckpointedLaneCopyStore(t)

	batch := laneRetireBatch
	t.Cleanup(func() { laneRetireBatch = batch })

	laneRetireBatch = 1

	want := map[string]int{}
	perLeaf := [NumLeaves]int{}

	for sats := uint64(1_000); ; sats++ {
		full := true
		for _, n := range perLeaf {
			full = full && n >= 2
		}

		if full {
			break
		}

		tx := mkTx(t, 1, sats)
		txid := hashBytes(tx)

		if perLeaf[LeafFor(txid)] >= 2 {
			continue
		}

		_, err := s.Create(ctx, tx, 1_000)
		require.NoError(t, err)

		perLeaf[LeafFor(txid)]++
		want[string(txid)] = 0
	}

	require.NoError(t, s.readLaneIdents(ctx, 1_728, func(rows []laneIdentRow) error {
		require.Len(t, rows, 1)
		want[string(rows[0].txid)]++

		return nil
	}))

	for txid, n := range want {
		require.Equal(t, 1, n, "txid %x", txid)
	}
}

// A young-spend probe that fails keeps every settled row of the batch rather than retiring them
// unchecked: a spend the probe could not read may be young enough for a replay to need the row.
func TestLanesRetirementKeepsTheRowsWhenTheSpendProbeFails(t *testing.T) {
	s, ctx, f := newLanesRetireStore(t)

	young := youngSpendQuery
	t.Cleanup(func() { youngSpendQuery = young })

	youngSpendQuery = "SELECT x FROM no_such_table WHERE $1::bytea[] IS NULL AND $2::bytea[] IS NULL AND $3::bytea[] IS NULL AND $4::int IS NULL"

	warns := &warnRecorder{}
	s.logger = warns

	_, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.settled), "the settled row stays")
	require.True(t, warns.has("read the spends of the settled identity rows"), "and the pass says why")

	youngSpendQuery = young

	_, err = s.dropTxBodyWindowsBelow(ctx, 1_776)
	require.NoError(t, err)
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled), "a probe that reads retires it")
}

// TestLanesRetirementDeleteFailureCarriesTheRows: a retirement delete that fails keeps its rows and
// carries their bodies, so the pass goes on and the next one judges them again.
func TestLanesRetirementDeleteFailureCarriesTheRows(t *testing.T) {
	s, ctx, f := newLanesRetireStore(t)

	// A read that fails ends the pass with its error and retires nothing.
	idents := laneIdentsQuery
	t.Cleanup(func() { laneIdentsQuery = idents })

	laneIdentsQuery = "SELECT broken WHERE $1::smallint IS NULL"
	_, readOK, readErr := s.retireAndCarry(ctx, 1_728, 1_728)
	require.Error(t, readErr)
	require.True(t, readOK)
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.parent), "a failed read retires nothing")

	laneIdentsQuery = idents

	retire := laneRetireQuery
	t.Cleanup(func() { laneRetireQuery = retire })

	laneRetireQuery = "SELECT broken WHERE $1::smallint IS NULL"

	retired := retiredTotal(t)

	dropped, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Positive(t, dropped)
	require.Equal(t, retired, retiredTotal(t))

	for i, tx := range f.all() {
		require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", tx), "identity row of transaction %d", i)
		require.Equal(t, 1, rowCount(t, s, ctx, "tx_body_carry", tx), "carried body of transaction %d", i)
	}

	// The delete restates what was judged: a row at another position, or no longer waiting, stays.
	laneRetireQuery = retire

	shallow := hashBytes(f.shallow)
	gone, err := s.retireLeaf(ctx, LeafFor(shallow), [][]byte{shallow}, []int64{lane.ToSigned(retireSettledPos)})
	require.NoError(t, err)
	require.Empty(t, gone, "another position")

	unmined := hashBytes(f.unmined)
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET off_chain_since = NULL WHERE txid = $1`, unmined)
	require.NoError(t, err)

	gone, err = s.retireLeaf(ctx, LeafFor(unmined), [][]byte{unmined}, []int64{lane.ToSigned(retireUnminedPos)})
	require.NoError(t, err)
	require.Empty(t, gone, "no longer waiting")

	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.shallow))
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.unmined))

	// A row another writer holds past the lock timeout stays for this pass and retires on the next.
	lockWait := laneRetireLockTimeout
	t.Cleanup(func() { laneRetireLockTimeout = lockWait })
	require.Equal(t, time.Second, lockWait, "the production delete waits at most a second for a held row")

	// A locked row stays, so the release can still find its outputs: one locked before the read, and
	// one whose lock commits while the delete waits for it.
	settledPos := []int64{lane.ToSigned(retireSettledPos)}
	setLocked := func(t *testing.T, q interface {
		Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	}, on bool) {
		t.Helper()

		op := "flags | $3::smallint"
		if !on {
			op = "flags & ~$3::smallint"
		}

		_, err := q.Exec(ctx, "UPDATE tx_ident SET flags = "+op+" WHERE leaf = $1 AND txid = $2", LeafFor(hashBytes(f.settled)), hashBytes(f.settled), FlagLocked)
		require.NoError(t, err)
	}

	setLocked(t, s.pool, true)

	gone, err = s.retireLeaf(ctx, LeafFor(hashBytes(f.settled)), [][]byte{hashBytes(f.settled)}, settledPos)
	require.NoError(t, err)
	require.Empty(t, gone, "locked before the read")

	setLocked(t, s.pool, false)

	laneRetireLockTimeout = 10 * time.Second

	// A write that commits while the delete waits for the row: the delete checks the row again.
	var since int64
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT off_chain_since FROM tx_ident WHERE txid = $1`, hashBytes(f.settled)).Scan(&since))

	for _, w := range []struct {
		name  string
		write func(q interface {
			Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
		})
		undo func()
	}{
		{"locked while the delete waited", func(q interface {
			Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
		}) {
			setLocked(t, q, true)
		}, func() { setLocked(t, s.pool, false) }},
		{"no longer waiting once the delete waited", func(q interface {
			Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
		}) {
			_, err := q.Exec(ctx, `UPDATE tx_ident SET off_chain_since = NULL WHERE txid = $1`, hashBytes(f.settled))
			require.NoError(t, err)
		}, func() {
			_, err := s.pool.Exec(ctx, `UPDATE tx_ident SET off_chain_since = $2 WHERE txid = $1`, hashBytes(f.settled), since)
			require.NoError(t, err)
		}},
	} {
		locker, err := s.pool.Begin(ctx)
		require.NoError(t, err)

		t.Cleanup(func() { _ = locker.Rollback(context.Background()) })
		w.write(locker)

		waited := make(chan map[string]struct{}, 1)

		go func() {
			g, err := s.retireLeaf(ctx, LeafFor(hashBytes(f.settled)), [][]byte{hashBytes(f.settled)}, settledPos)
			if err != nil {
				g = map[string]struct{}{"error: " + err.Error(): {}}
			}

			waited <- g
		}()

		require.Eventually(t, func() bool {
			var n int
			require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
				WHERE wait_event_type = 'Lock' AND query LIKE '%DELETE FROM tx_ident%'`).Scan(&n))

			return n > 0
		}, 5*time.Second, 10*time.Millisecond, "%s: the delete waits for the writer's row lock", w.name)
		require.NoError(t, locker.Commit(ctx))
		require.Empty(t, <-waited, w.name)
		require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.settled), w.name)

		w.undo()
	}

	laneRetireLockTimeout = 50 * time.Millisecond

	holder, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	t.Cleanup(func() { _ = holder.Rollback(context.Background()) })

	settled := hashBytes(f.settled)
	_, err = holder.Exec(ctx, `SELECT 1 FROM tx_ident WHERE leaf = $1 AND txid = $2 FOR UPDATE`, LeafFor(settled), settled)
	require.NoError(t, err)

	retired = retiredTotal(t)

	_, ok, err := s.retireAndCarry(ctx, 1_728, 1_728)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, retired+1, retiredTotal(t), "the parent only")
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.parent))
	require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", f.settled), "held past the timeout")

	require.NoError(t, holder.Rollback(ctx))

	_, ok, err = s.retireAndCarry(ctx, 1_728, 1_728)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, retired+2, retiredTotal(t))
	require.Zero(t, rowCount(t, s, ctx, "tx_ident", f.settled))
}

// TestUtxosetRunsAtLanes: New opens the store at lanes, and a settled parent and spender, mined only
// by the lane rows, retire in the body carry, still answer with no block, restore a coin at (0,0)
// on unspend, and leave the journal carrying only the surviving spender's spend.
func TestUtxosetRunsAtLanes(t *testing.T) {
	shadow, ctx := newUncheckpointedLaneStore(t)
	require.NoError(t, shadow.PrepareLaneSchema(ctx))

	ts := *shadow.settings
	ts.UtxoStore.LaneMigration = settings.LaneMigrationLanes

	dsn := storeDSN(t, shadow)
	u, err := url.Parse(dsn)
	require.NoError(t, err)

	s, err := New(ctx, ulogger.TestLogger{}, &ts, u)
	require.NoError(t, err, "New opens utxoset at lanes")
	closeOnCleanup(t, s)
	rememberDSN(t, s, dsn)
	require.True(t, s.stopsMinedWrites())
	require.True(t, s.laneCoinColumn)

	installRetireLaneIndex(t)

	// Block 150 takes the parent's and the settled spender's positions, block 300 (150 deep at tip
	// 450) the waiting spender's, and no block the unmined one's.
	parent := mkTx(t, 3, 5_000)
	_, err = s.Create(ctx, parent, 1_000, utxo.WithLanePosition(retireParentPos))
	require.NoError(t, err)

	settled := spendWith(t, s, ctx, parent, 0, 1_010, utxo.WithLanePosition(retireSettledPos))
	unmined := spendWith(t, s, ctx, parent, 1, 1_010, utxo.WithLanePosition(retireUnminedPos))
	shallow := spendWith(t, s, ctx, parent, 2, 1_010, utxo.WithLanePosition(retireShallowPos))

	_, err = s.SetMinedMulti(ctx, hashes(settled), utxo.MinedBlockInfo{BlockID: 150, BlockHeight: 150, OnLongestChain: true})
	require.Error(t, err, "lanes stops the mined write")
	require.Zero(t, rowCount(t, s, ctx, "tx_mined", settled))

	require.NoError(t, s.SetBlockHeight(1_728))

	dropped, err := s.dropTxBodyWindowsBelow(ctx, 1_728)
	require.NoError(t, err)
	require.Positive(t, dropped)

	for _, tx := range []*bt.Tx{parent, settled} {
		require.Zero(t, rowCount(t, s, ctx, "tx_ident", tx), "settled: retired")
	}

	for _, tx := range []*bt.Tx{unmined, shallow} {
		require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", tx), "not settled: kept")
		require.Equal(t, 1, rowCount(t, s, ctx, "tx_body_carry", tx), "not settled: body carried")
	}

	for _, tx := range []*bt.Tx{parent, settled} {
		got, err := s.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.LanePosition)
		require.NoError(t, err, "a retired transaction answers")
		require.Empty(t, got.BlockIDs)
	}

	// Unspending the unmined spender restores the retired parent's coin at (0,0).
	spends, err := utxo.GetSpends(unmined)
	require.NoError(t, err)
	require.NoError(t, s.Unspend(ctx, spends))

	require.Equal(t, 1, utxoCount(t, s, ctx, parent))
	height, block := utxoFacts(t, s, ctx, parent)
	require.Zero(t, height)
	require.Zero(t, block)

	got, err := s.Get(ctx, parent.TxIDChainHash(), fields.BlockIDs, fields.LanePosition)
	require.NoError(t, err)
	require.Empty(t, got.BlockIDs)
	require.Equal(t, retireParentPos, got.LanePosition)

	// The journal drop carries the waiting spender's spend and drops the retired one's.
	_, err = s.dropSpendJournalPartitionsBelow(ctx, 1_440)
	require.NoError(t, err)

	_, carried := journalLane(t, s, ctx, parent, 0)
	require.False(t, carried, "a retired spender's spend drops with its partition")

	_, carried = journalLane(t, s, ctx, parent, 2)
	require.True(t, carried, "a waiting spender's spend is carried")
}

// warnRecorder keeps the warnings a store logs.
type warnRecorder struct {
	ulogger.TestLogger

	mu    sync.Mutex
	warns []string
}

func (w *warnRecorder) Warnf(format string, args ...interface{}) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.warns = append(w.warns, fmt.Sprintf(format, args...))
}

func (w *warnRecorder) has(s string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, m := range w.warns {
		if strings.Contains(m, s) {
			return true
		}
	}

	return false
}

// loserIndexTip is the tip of the loser tests' lane index, above every height they prune at.
const loserIndexTip = 3_000

// loserMainPos and loserForkPos are the positions a main-chain block and a fork block 40 below the
// tip take; loserPos(n) is a position no block takes.
var (
	loserMainPos = lane.Pack(7, 450)
	loserForkPos = lane.Pack(7, 451)
)

func loserPos(n int) uint64 { return lane.Pack(7, uint64(420+n)) } //nolint:gosec // small

// newLoserStore is a store at lanes at height 1,000 with a lane index whose tip is loserIndexTip.
func newLoserStore(t *testing.T) (*Store, context.Context) {
	t.Helper()

	s, ctx := newUncheckpointedLaneCopyStore(t)
	installRetireLaneIndex(t, loserIndexTip)
	moveToLanes(s)
	require.NoError(t, s.SetBlockHeight(1_000))

	return s, ctx
}

// storeAt stores tx at height 1,000 at position pos, with its parents' positions.
func storeAt(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx, pos uint64, parents []uint64, opts ...utxo.CreateOption) {
	t.Helper()

	opts = append([]utxo.CreateOption{utxo.WithLanePosition(pos), utxo.WithParentLanePositions(parents)}, opts...)
	_, err := s.Create(ctx, tx, 1_000, opts...)
	require.NoError(t, err)
}

// conflictingAt stores tx as the validator stores a double spend.
func conflictingAt(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx, pos uint64, parents ...uint64) {
	t.Helper()

	storeAt(t, s, ctx, tx, pos, parents, utxo.WithConflicting(true))
}

// loserParent stores a parent with outputs outputs at loserPos(0).
func loserParent(t *testing.T, s *Store, ctx context.Context, outputs int) *bt.Tx {
	t.Helper()

	parent := mkTx(t, outputs, 5_000)
	storeAt(t, s, ctx, parent, loserPos(0), nil)

	return parent
}

// spendAt stores tx at position pos and spends its inputs, at height 1,000.
func spendAt(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx, pos uint64, parents ...uint64) {
	t.Helper()

	storeAt(t, s, ctx, tx, pos, parents)

	_, err := spendOnly(ctx, s, tx, 1_000)
	require.NoError(t, err)
}

func markConflicting(t *testing.T, s *Store, ctx context.Context, txs ...*bt.Tx) []*utxo.Spend {
	t.Helper()

	named := make([]chainhash.Hash, 0, len(txs))
	for _, tx := range txs {
		named = append(named, *tx.TxIDChainHash())
	}

	affected, _, err := s.SetConflicting(ctx, named, true)
	require.NoError(t, err)

	return affected
}

// prune runs one pruner pass at height, as the pruner service does.
func prune(s *Store, ctx context.Context, height uint32) error {
	if err := s.SetBlockHeight(height); err != nil {
		return err
	}

	svc, err := s.GetPrunerService()
	if err != nil {
		return err
	}

	_, err = svc.Prune(ctx, height, "")

	return err
}

func losersCounted(t *testing.T, outcome string) float64 {
	return lanePrunerMetric(t, "utxoset_prune_losers_total", map[string]string{"outcome": outcome})
}

var loserLabels = []string{"removed", "has_child", "spent", "young", "changed", "error"}

func loserCounts(t *testing.T) map[string]float64 {
	counts := map[string]float64{}
	for _, o := range loserLabels {
		counts[o] = losersCounted(t, o)
	}

	return counts
}

func isStored(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx) bool {
	t.Helper()

	return rowCount(t, s, ctx, "tx_ident", tx) == 1
}

func liveOutput(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx, vout uint32) int {
	t.Helper()

	return countWhere(t, s, ctx, "SELECT count(*) FROM utxo WHERE ukey = $1 AND txid = $2", Pack(tx.TxIDChainHash()[:], vout), hashBytes(tx))
}

// sortsBefore reports whether the pruner's read reaches a before b.
func sortsBefore(a, b *bt.Tx) bool {
	ka, kb := hashBytes(a), hashBytes(b)
	if LeafFor(ka) != LeafFor(kb) {
		return LeafFor(ka) < LeafFor(kb)
	}

	return bytes.Compare(ka, kb) < 0
}

// childAfter is a child of parent's output vout that the pruner reads after parent, so the first
// look at parent still finds it stored.
func childAfter(t *testing.T, parent *bt.Tx, vout uint32) *bt.Tx {
	t.Helper()

	for locktime := uint32(1); locktime < 100_000; locktime++ {
		child := childOf(t, parent, vout)
		child.LockTime = locktime

		if sortsBefore(parent, child) {
			return child
		}
	}

	require.Fail(t, "no child sorts after its parent")

	return nil
}

// TestLanesPrunerRemovesADueLoser: at lanes a conflicting transaction no stored record holds goes,
// with its outputs, body and name, gives its input back, and can be stored again at a new position.
func TestLanesPrunerRemovesADueLoser(t *testing.T) {
	for _, tc := range []struct {
		name   string
		spends bool
	}{{name: "created conflicting"}, {name: "marked after it spent", spends: true}} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newLoserStore(t)
			parent := loserParent(t, s, ctx, 3)
			loser := childOf(t, parent, 0)

			if tc.spends {
				spendAt(t, s, ctx, loser, loserPos(1), loserPos(0))
				markConflicting(t, s, ctx, loser)
			} else {
				conflictingAt(t, s, ctx, loser, loserPos(1), loserPos(0))
			}

			copies := newLaneCopiesCheck(s, parent, loser)
			copies.require(t, ctx, "the setup")

			removed := losersCounted(t, "removed")

			// At this height the conflict partition of the loss stays, so the removal must take the name.
			require.NoError(t, prune(s, ctx, 1_388))
			copies.require(t, ctx, "the prune")
			require.Equal(t, removed+1, losersCounted(t, "removed"))

			for _, table := range []string{"tx_ident", "tx_body", "tx_body_carry", "tx_mined", "utxo"} {
				require.Zero(t, rowCount(t, s, ctx, table, loser), table)
			}

			require.Empty(t, conflictChildrenOf(t, s, ctx, hashBytes(parent)), "its name under the parent")
			require.Zero(t, countWhere(t, s, ctx, "SELECT count(*) FROM spend_journal WHERE spending_txid = $1", hashBytes(loser)))
			require.Equal(t, 1, liveOutput(t, s, ctx, parent, 0), "its input is unspent")

			_, err := s.Create(ctx, loser, 1_728, utxo.WithLanePosition(loserPos(9)), utxo.WithParentLanePositions([]uint64{loserPos(0)}))
			require.NoError(t, err)

			got, ok := nullableLane(t, s, ctx, "SELECT lane_position FROM tx_ident WHERE txid = $1", hashBytes(loser))
			requireLaneValue(t, loserPos(9), got, ok, "the new record holds the new position")
			copies.require(t, ctx, "the second create")
		})
	}
}

// TestLanesPrunerRemovesChildrenFirst: a loser a stored child holds goes after the child, in one
// pass, and one the bounded retry list has no room for goes in the next.
func TestLanesPrunerRemovesChildrenFirst(t *testing.T) {
	for _, tc := range []struct {
		name string
		// length is how many losers are in the chain under the parent.
		length int
		// spends is a chain whose losers spent each other's outputs before they lost.
		spends bool
		// noRetry empties the retry list, so only what the read reaches free goes in the first pass.
		noRetry bool
	}{
		{name: "a child", length: 2},
		{name: "a chain of four", length: 4},
		{name: "a child that holds its parent's output", length: 2, spends: true},
		{name: "no room to retry", length: 2, noRetry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newLoserStore(t)
			parent := loserParent(t, s, ctx, 3)

			if tc.noRetry {
				limit := laneLoserRetryLimit
				t.Cleanup(func() { laneLoserRetryLimit = limit })
				laneLoserRetryLimit = 0
			}

			var chain []*bt.Tx

			prev := parent

			for i := range tc.length {
				var tx *bt.Tx
				if i == 0 {
					tx = childOf(t, prev, 0)
					for tx.LockTime = 1; LeafFor(hashBytes(tx)) != 0; tx.LockTime++ {
					}
				} else {
					tx = childAfter(t, prev, 0)
				}

				if tc.spends {
					spendAt(t, s, ctx, tx, loserPos(i+1), loserPos(i))
				} else {
					conflictingAt(t, s, ctx, tx, loserPos(i+1), loserPos(i))
				}

				chain = append(chain, tx)
				prev = tx
			}

			if tc.spends {
				markConflicting(t, s, ctx, chain...)
			}

			copies := newLaneCopiesCheck(s, append([]*bt.Tx{parent}, chain...)...)
			copies.require(t, ctx, "the setup")

			before := loserCounts(t)

			require.NoError(t, prune(s, ctx, 1_728))
			copies.require(t, ctx, "the first pass")

			if tc.noRetry {
				require.True(t, isStored(t, s, ctx, chain[0]), "the parent was reached first and not retried")
				require.False(t, isStored(t, s, ctx, chain[1]))
				require.Equal(t, before["has_child"]+1, losersCounted(t, "has_child"))
				require.NoError(t, prune(s, ctx, 1_776))
				copies.require(t, ctx, "the second pass")
			}

			for i, tx := range chain {
				require.False(t, isStored(t, s, ctx, tx), "loser %d of the chain", i)
				require.Zero(t, rowCount(t, s, ctx, "utxo", tx))
				require.Zero(t, rowCount(t, s, ctx, "tx_body_carry", tx), "no carried body left of loser %d", i)
			}

			require.Equal(t, before["removed"]+float64(tc.length), losersCounted(t, "removed"))

			if !tc.noRetry {
				require.Equal(t, before["has_child"], losersCounted(t, "has_child"), "counted once, as it ended")
				require.Equal(t, before["spent"], losersCounted(t, "spent"))
			}

			require.Equal(t, 1, liveOutput(t, s, ctx, parent, 0))
		})
	}
}

// TestLanesPrunerKeepsALoser: a loser a block mined, one the index cannot judge, and one still in
// use stay, each counted by why it was kept.
func TestLanesPrunerKeepsALoser(t *testing.T) {
	type setup func(t *testing.T, s *Store, ctx context.Context, parent, loser *bt.Tx)

	plain := func(pos uint64) setup {
		return func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			conflictingAt(t, s, ctx, loser, pos, loserPos(0))
		}
	}
	after := func(then setup) setup {
		return func(t *testing.T, s *Store, ctx context.Context, parent, loser *bt.Tx) {
			conflictingAt(t, s, ctx, loser, loserPos(1), loserPos(0))
			then(t, s, ctx, parent, loser)
		}
	}

	// withoutInputs is a loser that holds its input and whose stored inputs are then lost.
	withoutInputs := func(value string) setup {
		return func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			spendAt(t, s, ctx, loser, loserPos(1), loserPos(0))
			markConflicting(t, s, ctx, loser)
			_, err := s.pool.Exec(ctx, "UPDATE tx_ident SET tx_inpoints = "+value+" WHERE txid = $1", hashBytes(loser))
			require.NoError(t, err)
		}
	}

	for _, tc := range []struct {
		name string
		// outcome is the counter the pass raises, none when the rule keeps or cannot judge the loser.
		outcome string
		make    setup
		// unread marks a row the pass never reads, whose body it therefore does not carry.
		unread bool
		// holds marks a loser that spent the parent's first output, which stays spent.
		holds bool
		// prunerHeight is the height of a pruner that lags the store's tip of 1,728, 0 for one that does not.
		prunerHeight uint32
	}{
		{name: "the main chain mined it", make: plain(loserMainPos)},
		{name: "a fork block mined it", make: plain(loserForkPos)},
		{name: "the lane index is not ready", make: after(func(t *testing.T, _ *Store, _ context.Context, _, _ *bt.Tx) {
			lanereader.InstallIndex(ulogger.TestLogger{}, lane.NewIndex(100))
		})},
		{name: "it has no position", make: func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			_, err := s.Create(ctx, loser, 1_000, utxo.WithConflicting(true))
			require.NoError(t, err)
		}},
		{name: "it is locked", outcome: "changed", make: after(func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*loser.TxIDChainHash()}, true))
		})},
		{name: "it has a block row", outcome: "changed", make: after(func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			plantMined(t, s, ctx, hashBytes(loser), 7, 900, 0)
		})},
		{name: "a transaction that did not lose spent its output", outcome: "spent", make: func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			spendAt(t, s, ctx, loser, loserPos(1), loserPos(0))
			spendAt(t, s, ctx, childOf(t, loser, 0), loserPos(2), loserPos(1))
			markConflicting(t, s, ctx, loser)
		}},
		{name: "it was created inside the retention", outcome: "young", make: func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			_, err := s.Create(ctx, loser, 1_450, utxo.WithConflicting(true), utxo.WithLanePosition(loserPos(1)))
			require.NoError(t, err)
		}},
		{name: "it lost inside the retention", outcome: "young", make: func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			require.NoError(t, s.SetBlockHeight(1_500))
			conflictingAt(t, s, ctx, loser, loserPos(1), loserPos(0))
		}},
		{name: "a block check held it", outcome: "young", make: after(func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			require.NoError(t, s.SetBlockHeight(1_728))

			missing, err := s.MarkBlockSeen(ctx, []chainhash.Hash{*loser.TxIDChainHash()})
			require.NoError(t, err)
			require.Equal(t, []bool{false}, missing)
		})},
		{name: "its stored inputs are NULL", outcome: "changed", holds: true, make: withoutInputs("NULL")},
		{name: "its stored inputs are empty", outcome: "changed", holds: true, make: withoutInputs("''::bytea")},
		// No note names it, and the pruner's height is below the retention.
		{name: "the pruner is below the retention", outcome: "young", prunerHeight: 200, make: after(func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			_, err := s.pool.Exec(ctx, "DELETE FROM conflict_children WHERE child_txid = $1", hashBytes(loser))
			require.NoError(t, err)
		})},
		// A row mined or stored with its block before the move to lanes holds no unmined marker, and
		// the pass reads no such row.
		{name: "it has no unmined marker", unread: true, make: after(func(t *testing.T, s *Store, ctx context.Context, _, loser *bt.Tx) {
			_, err := s.pool.Exec(ctx, "UPDATE tx_ident SET off_chain_since = NULL WHERE txid = $1", hashBytes(loser))
			require.NoError(t, err)
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newLoserStore(t)
			parent := loserParent(t, s, ctx, 3)
			loser := childOf(t, parent, 0)
			tc.make(t, s, ctx, parent, loser)

			before := loserCounts(t)

			if tc.prunerHeight == 0 {
				require.NoError(t, prune(s, ctx, 1_728))
			} else {
				require.NoError(t, s.SetBlockHeight(1_728))

				svc, err := s.GetPrunerService()
				require.NoError(t, err)

				_, err = svc.Prune(ctx, tc.prunerHeight, "")
				require.NoError(t, err)
			}

			require.True(t, isStored(t, s, ctx, loser))
			newLaneCopiesCheck(s, parent, loser).require(t, ctx, "the prune")

			if tc.holds {
				require.Zero(t, liveOutput(t, s, ctx, parent, 0), "its input stays spent")
			}

			if !tc.unread {
				require.Equal(t, 1, rowCount(t, s, ctx, "tx_body_carry", loser), "its body outlives its partition")
			}

			for _, o := range loserLabels {
				want := before[o]
				if o == tc.outcome {
					want++
				}

				require.Equal(t, want, losersCounted(t, o), "outcome %s", o)
			}
		})
	}

	// A conflicting row whose own position is settled retires as any other, and is not judged a loser.
	t.Run("the main chain mined it deep enough to retire", func(t *testing.T) {
		s, ctx := newLoserStore(t)
		parent := loserParent(t, s, ctx, 3)
		loser := childOf(t, parent, 0)
		conflictingAt(t, s, ctx, loser, retireSettledPos, loserPos(0))

		before := loserCounts(t)
		retired := lanePrunerMetric(t, "utxoset_prune_identities_retired_total", nil)

		// A pruner height at or above the index's anchor, 288 below its tip of 3,000.
		require.NoError(t, prune(s, ctx, 2_800))
		require.False(t, isStored(t, s, ctx, loser))
		require.Equal(t, retired+1, lanePrunerMetric(t, "utxoset_prune_identities_retired_total", nil))
		require.Equal(t, 1, liveOutput(t, s, ctx, loser, 0))
		require.Equal(t, before, loserCounts(t))
		newLaneCopiesCheck(s, parent, loser).require(t, ctx, "the prune")
	})
}

// TestLanesPrunerNamesOutliveTheConflictPartition: the name of a stored child is carried forward
// before its conflict partition drops, stamped where it does not make the child look recently used.
func TestLanesPrunerNamesOutliveTheConflictPartition(t *testing.T) {
	s, ctx := newLoserStore(t)
	parent := loserParent(t, s, ctx, 3)
	loser := childOf(t, parent, 0)
	conflictingAt(t, s, ctx, loser, loserPos(1), loserPos(0))
	child := childAfter(t, loser, 0)
	conflictingAt(t, s, ctx, child, loserPos(2), loserPos(1))
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true))

	// A name of a child the store no longer holds.
	stale := childOf(t, loser, 0)
	stale.LockTime = 7
	conflictingAt(t, s, ctx, stale, loserPos(3), loserPos(1))
	require.NoError(t, s.Delete(ctx, stale.TxIDChainHash()))

	copies := newLaneCopiesCheck(s, parent, loser, child)
	before := loserCounts(t)

	require.NoError(t, prune(s, ctx, 1_728))
	copies.require(t, ctx, "the first pass")

	var gone bool

	require.NoError(t, s.pool.QueryRow(ctx, "SELECT to_regclass('conflict_children_3') IS NULL").Scan(&gone))
	require.True(t, gone, "the partition that held the name dropped")
	require.Equal(t, 1, countWhere(t, s, ctx, "SELECT count(*) FROM conflict_children WHERE parent_txid = $1", hashBytes(loser)),
		"the name of the gone child is not carried")
	require.Equal(t, 1, countWhere(t, s, ctx, "SELECT count(*) FROM conflict_children WHERE parent_txid = $1", hashBytes(parent)),
		"a name under a parent that has not lost is")
	require.True(t, isStored(t, s, ctx, loser))
	require.Equal(t, before["has_child"]+1, losersCounted(t, "has_child"))

	var noted int32

	require.NoError(t, s.pool.QueryRow(ctx, "SELECT noted_height FROM conflict_children WHERE parent_txid = $1 AND child_txid = $2",
		hashBytes(loser), hashBytes(child)).Scan(&noted))
	require.Equal(t, int32(1_440), noted, "stamped at the oldest height the store keeps")
	require.GreaterOrEqual(t, 1_728-uint32(noted), s.replayRetention())

	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash()}, false))
	require.NoError(t, prune(s, ctx, 1_776))
	copies.require(t, ctx, "the second pass")
	require.False(t, isStored(t, s, ctx, child))
	require.False(t, isStored(t, s, ctx, loser))
}

// TestLanesPrunerKeepsAParentThatLosesAfterItsChildsNameRetired: a parent that becomes a loser only
// after the partition with its losing child's name dropped still stays while the child is stored.
func TestLanesPrunerKeepsAParentThatLosesAfterItsChildsNameRetired(t *testing.T) {
	s, ctx := newLoserStore(t)
	grandparent := loserParent(t, s, ctx, 1)
	parent := childOf(t, grandparent, 0)
	spendAt(t, s, ctx, parent, loserPos(1), loserPos(0))
	child := childAfter(t, parent, 0)
	conflictingAt(t, s, ctx, child, loserPos(2), loserPos(1))
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true))

	copies := newLaneCopiesCheck(s, grandparent, parent, child)

	require.NoError(t, prune(s, ctx, 1_728))

	var gone bool

	require.NoError(t, s.pool.QueryRow(ctx, "SELECT to_regclass('conflict_children_3') IS NULL").Scan(&gone))
	require.True(t, gone, "the partition that held the name dropped")
	require.True(t, isStored(t, s, ctx, parent), "fixture: the parent has not lost")

	markConflicting(t, s, ctx, parent)

	before := losersCounted(t, "has_child")

	require.NoError(t, prune(s, ctx, 2_100))
	copies.require(t, ctx, "the pass after the parent lost")
	require.True(t, isStored(t, s, ctx, child), "fixture: the locked child stays")
	require.True(t, isStored(t, s, ctx, parent), "a loser with a stored child stays")
	require.Equal(t, before+1, losersCounted(t, "has_child"))

	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash()}, false))
	require.NoError(t, prune(s, ctx, 2_148))
	copies.require(t, ctx, "the pass after the child is unlocked")
	require.False(t, isStored(t, s, ctx, child))
	require.False(t, isStored(t, s, ctx, parent))
}

// TestLanesPrunerGivesBackTheInputsALoserHolds: a removed loser restores the inputs it still holds
// and leaves alone those another transaction took, whether or not its undo copy survives.
func TestLanesPrunerGivesBackTheInputsALoserHolds(t *testing.T) {
	for _, tc := range []struct {
		name            string
		taken, expired  bool
		wantFirstOutput int
	}{
		{name: "holds both", wantFirstOutput: 1},
		{name: "a winner took one", taken: true},
		{name: "a winner took one and its undo copy expired", taken: true, expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newLoserStore(t)
			parent := loserParent(t, s, ctx, 3)
			loser := spendParentTx(t, parent, nil, 1_000, 0, 1)
			_, _, err := s.SpendAndCreate(ctx, loser, 1_000, utxo.WithLanePosition(loserPos(1)), utxo.WithParentLanePositions([]uint64{loserPos(0)}))
			require.NoError(t, err)

			affected := markConflicting(t, s, ctx, loser)
			copies := newLaneCopiesCheck(s, parent, loser)

			if tc.taken {
				for _, sp := range affected {
					if sp.Vout == 0 {
						require.NoError(t, s.Unspend(ctx, []*utxo.Spend{sp}))
					}
				}

				winner := childOf(t, parent, 0)
				_, err = spendOnly(ctx, s, winner, 1_000)
				require.NoError(t, err)

				if tc.expired {
					// The partition holding the winner's undo copy has dropped.
					_, err = s.pool.Exec(ctx, "DELETE FROM spend_journal WHERE spending_txid = $1", hashBytes(winner))
					require.NoError(t, err)
				}
			}

			require.NoError(t, prune(s, ctx, 1_728))
			copies.require(t, ctx, "the prune")
			require.False(t, isStored(t, s, ctx, loser))
			require.Equal(t, tc.wantFirstOutput, liveOutput(t, s, ctx, parent, 0), "output 0")
			require.Equal(t, 1, liveOutput(t, s, ctx, parent, 1), "output 1 is unspent again")
		})
	}
}

// failStatements makes each row operation on table that matches when fail, until the returned clear.
func failStatements(t *testing.T, s *Store, ctx context.Context, moment, table, when string) func() {
	t.Helper()

	_, err := s.pool.Exec(ctx, `CREATE OR REPLACE FUNCTION loser_fail() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected failure'; END $$`)
	require.NoError(t, err)

	_, err = s.pool.Exec(ctx, fmt.Sprintf("CREATE TRIGGER loser_fail %s ON %s FOR EACH ROW WHEN (%s) EXECUTE FUNCTION loser_fail()", moment, table, when))
	require.NoError(t, err)

	return func() {
		_, err := s.pool.Exec(ctx, fmt.Sprintf("DROP TRIGGER loser_fail ON %s", table))
		require.NoError(t, err)
	}
}

func isTx(row string, tx *bt.Tx) string {
	return fmt.Sprintf("%s.txid = '\\x%x'::bytea", row, hashBytes(tx))
}

// TestLanesPrunerLoserRemovalKilled: a pass that stops at any point of a removal leaves every record
// in agreement, and the next pass finishes it.
func TestLanesPrunerLoserRemovalKilled(t *testing.T) {
	// twoLosers is two unrelated losers that each hold one output of their parent.
	twoLosers := func(t *testing.T, s *Store, ctx context.Context) (*bt.Tx, []*bt.Tx) {
		parent := loserParent(t, s, ctx, 3)

		losers := make([]*bt.Tx, 0, 2)

		for i := range 2 {
			loser := childOf(t, parent, uint32(i)) //nolint:gosec // two
			spendAt(t, s, ctx, loser, loserPos(i+1), loserPos(0))
			markConflicting(t, s, ctx, loser)
			losers = append(losers, loser)
		}

		return parent, losers
	}

	// A removal whose transaction fails before it commits changes nothing, pass after pass.
	for _, tc := range []struct {
		name string
		// fails is which of the two losers cannot be deleted.
		fails []int
	}{{name: "before the commit", fails: []int{0, 1}}, {name: "between two losers", fails: []int{1}}} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newLoserStore(t)
			parent, losers := twoLosers(t, s, ctx)
			copies := newLaneCopiesCheck(s, append([]*bt.Tx{parent}, losers...)...)

			var conds []string
			for _, i := range tc.fails {
				conds = append(conds, isTx("OLD", losers[i]))
			}

			clearFault := failStatements(t, s, ctx, "BEFORE DELETE", "tx_ident", strings.Join(conds, " OR "))
			before := losersCounted(t, "error")

			for pass, height := range []uint32{1_728, 1_776} {
				require.NoError(t, prune(s, ctx, height), "a failed removal does not fail the pass")
				copies.require(t, ctx, fmt.Sprintf("pass %d with the fault", pass))

				for i, loser := range losers {
					failing := slices.Contains(tc.fails, i)
					require.Equal(t, failing, isStored(t, s, ctx, loser), "loser %d", i)
					require.Equal(t, failing, liveOutput(t, s, ctx, parent, uint32(i)) == 0, "input of loser %d", i) //nolint:gosec // two
				}
			}

			require.Equal(t, before+float64(2*len(tc.fails)), losersCounted(t, "error"))

			clearFault()
			require.NoError(t, prune(s, ctx, 1_824))
			copies.require(t, ctx, "the pass after the fault")

			for i, loser := range losers {
				require.False(t, isStored(t, s, ctx, loser))
				require.Equal(t, 1, liveOutput(t, s, ctx, parent, uint32(i))) //nolint:gosec // two
			}
		})
	}

	// A journal delete that takes no row leaves the restore short of the rows the removal read.
	t.Run("a restore that comes up short", func(t *testing.T) {
		s, ctx := newLoserStore(t)
		parent, losers := twoLosers(t, s, ctx)
		copies := newLaneCopiesCheck(s, append([]*bt.Tx{parent}, losers...)...)

		// Only in the restore: the copy-forward of the same pass moves journal rows by deleting them.
		_, err := s.pool.Exec(ctx, `CREATE OR REPLACE FUNCTION loser_keep() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN IF current_query() LIKE '%INSERT INTO utxo%' THEN RETURN NULL; END IF; RETURN OLD; END $$`)
		require.NoError(t, err)
		_, err = s.pool.Exec(ctx, fmt.Sprintf("CREATE TRIGGER loser_keep BEFORE DELETE ON spend_journal FOR EACH ROW WHEN (OLD.spending_txid = '\\x%x'::bytea) EXECUTE FUNCTION loser_keep()", hashBytes(losers[0])))
		require.NoError(t, err)

		before := losersCounted(t, "error")

		require.NoError(t, prune(s, ctx, 1_728))
		copies.require(t, ctx, "the pass with the fault")
		require.True(t, isStored(t, s, ctx, losers[0]))
		require.Equal(t, 0, liveOutput(t, s, ctx, parent, 0))
		require.False(t, isStored(t, s, ctx, losers[1]))
		require.Equal(t, before+1, losersCounted(t, "error"))

		_, err = s.pool.Exec(ctx, "DROP TRIGGER loser_keep ON spend_journal")
		require.NoError(t, err)
		require.NoError(t, prune(s, ctx, 1_776))
		copies.require(t, ctx, "the pass after the fault")
		require.False(t, isStored(t, s, ctx, losers[0]))
		require.Equal(t, 1, liveOutput(t, s, ctx, parent, 0))
	})

	// The removal waits for a held row only as long as its lock timeout, and the pass goes on.
	t.Run("a row another transaction holds", func(t *testing.T) {
		s, ctx := newLoserStore(t)
		parent, losers := twoLosers(t, s, ctx)
		copies := newLaneCopiesCheck(s, append([]*bt.Tx{parent}, losers...)...)

		// The held loser is the one the pass reaches first.
		held, other := uint32(0), uint32(1)
		if sortsBefore(losers[1], losers[0]) {
			held, other = other, held
		}

		timeout := laneRetireLockTimeout
		t.Cleanup(func() { laneRetireLockTimeout = timeout })
		laneRetireLockTimeout = 100 * time.Millisecond

		holder, err := s.pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = holder.Rollback(context.Background()) })

		txid := hashBytes(losers[held])
		_, err = holder.Exec(ctx, "SELECT 1 FROM tx_ident WHERE leaf = $1 AND txid = $2 FOR UPDATE", LeafFor(txid), txid)
		require.NoError(t, err)

		before := losersCounted(t, "error")
		done := make(chan error, 1)

		go func() { done <- prune(s, ctx, 1_728) }()

		select {
		case err = <-done:
			require.NoError(t, err)
		case <-time.After(30 * time.Second):
			require.NoError(t, holder.Rollback(ctx))
			t.Log("once the holder let go the pass returned", <-done)
			require.FailNow(t, "the pass waited for the held row past its lock timeout")
		}

		require.True(t, isStored(t, s, ctx, losers[held]))
		require.Zero(t, liveOutput(t, s, ctx, parent, held))
		require.False(t, isStored(t, s, ctx, losers[other]))
		require.Equal(t, 1, liveOutput(t, s, ctx, parent, other))
		require.Equal(t, before+1, losersCounted(t, "error"))
		copies.require(t, ctx, "the pass with the row held")

		require.NoError(t, holder.Rollback(ctx))
		require.NoError(t, prune(s, ctx, 1_776))
		require.False(t, isStored(t, s, ctx, losers[held]))
		require.Equal(t, 1, liveOutput(t, s, ctx, parent, held))
		copies.require(t, ctx, "the pass after the holder let go")
	})

	t.Run("after the commit and before the carry", func(t *testing.T) {
		s, ctx := newLoserStore(t)
		parent := loserParent(t, s, ctx, 3)
		// The pass stops at the first carry that fails, so the loser is in a page read before its parent's.
		loser := childOf(t, parent, 0)
		for loser.LockTime = 1; !sortsBefore(loser, parent); loser.LockTime++ {
			require.Less(t, loser.LockTime, uint32(100_000))
		}

		spendAt(t, s, ctx, loser, loserPos(1), loserPos(0))
		markConflicting(t, s, ctx, loser)
		copies := newLaneCopiesCheck(s, parent, loser)

		carry := laneCarryQuery
		t.Cleanup(func() { laneCarryQuery = carry })

		laneCarryQuery = "SELECT broken"

		for range 2 {
			require.Error(t, prune(s, ctx, 1_728))
			require.Positive(t, rowCount(t, s, ctx, "tx_body", parent), "no body partition dropped")
			copies.require(t, ctx, "a pass whose carry fails")
		}

		require.False(t, isStored(t, s, ctx, loser), "removed before the carry")
		require.Equal(t, 1, liveOutput(t, s, ctx, parent, 0))

		laneCarryQuery = carry
		require.NoError(t, prune(s, ctx, 1_728))
		copies.require(t, ctx, "the pass after the fault")
		require.Equal(t, 1, rowCount(t, s, ctx, "tx_body_carry", parent))
		require.Zero(t, rowCount(t, s, ctx, "tx_body", parent))
	})

	t.Run("after the names are carried and before the drop", func(t *testing.T) {
		s, ctx := newLoserStore(t)
		parent := loserParent(t, s, ctx, 3)
		loser := childOf(t, parent, 0)
		conflictingAt(t, s, ctx, loser, loserPos(1), loserPos(0))
		child := childAfter(t, loser, 0)
		conflictingAt(t, s, ctx, child, loserPos(2), loserPos(1))
		require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true))

		copies := newLaneCopiesCheck(s, parent, loser, child)

		_, err := s.pool.Exec(ctx, `CREATE OR REPLACE FUNCTION loser_fail_detach() RETURNS event_trigger LANGUAGE plpgsql AS $$
			BEGIN IF current_query() LIKE '%DETACH PARTITION conflict_children_3%' THEN RAISE EXCEPTION 'injected detach failure'; END IF; END $$`)
		require.NoError(t, err)
		_, err = s.pool.Exec(ctx, "CREATE EVENT TRIGGER loser_fail_detach ON ddl_command_start WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION loser_fail_detach()")
		require.NoError(t, err)

		drop := func() {
			_, _ = s.pool.Exec(context.Background(), "DROP EVENT TRIGGER IF EXISTS loser_fail_detach")
		}
		t.Cleanup(drop)

		for _, height := range []uint32{1_728, 1_728} {
			require.Error(t, prune(s, ctx, height), "the drop fails")
			require.Equal(t, 1, countWhere(t, s, ctx, "SELECT count(*) FROM conflict_children_5 WHERE parent_txid = $1", hashBytes(loser)), "carried once")
			copies.require(t, ctx, "a pass whose drop fails")
		}

		drop()
		require.NoError(t, prune(s, ctx, 1_776))
		require.Equal(t, 1, countWhere(t, s, ctx, "SELECT count(*) FROM conflict_children WHERE parent_txid = $1", hashBytes(loser)))
		copies.require(t, ctx, "the pass after the fault")
	})
}

// pauseStatements holds every row operation on table that matches when until the returned release,
// so a test can run a second operation while the first holds its locks.
func pauseStatements(t *testing.T, s *Store, ctx context.Context, moment, table, when string) func() {
	t.Helper()

	_, err := s.pool.Exec(ctx, `CREATE OR REPLACE FUNCTION loser_pause() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(7777); IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$`)
	require.NoError(t, err)

	_, err = s.pool.Exec(ctx, fmt.Sprintf("CREATE TRIGGER loser_pause %s ON %s FOR EACH ROW WHEN (%s) EXECUTE FUNCTION loser_pause()", moment, table, when))
	require.NoError(t, err)

	conn, err := s.pool.Acquire(ctx)
	require.NoError(t, err)

	_, err = conn.Exec(ctx, "SELECT pg_advisory_lock(7777)")
	require.NoError(t, err)

	released := false
	release := func() {
		if released {
			return
		}

		released = true
		_, err := conn.Exec(context.Background(), "SELECT pg_advisory_unlock(7777)")
		require.NoError(t, err)
		conn.Release()
	}
	t.Cleanup(release)

	return release
}

func waitingBackends(t *testing.T, s *Store, ctx context.Context) int {
	t.Helper()

	return countWhere(t, s, ctx, "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()")
}

// race runs first until it waits at the pause, then second until it waits too or returns, then lets
// both finish.
func race(t *testing.T, s *Store, ctx context.Context, release func(), first, second func() error) (firstErr, secondErr error) {
	t.Helper()

	firstDone, secondDone := make(chan error, 1), make(chan error, 1)

	go func() { firstDone <- first() }()

	require.Eventually(t, func() bool { return waitingBackends(t, s, ctx) >= 1 }, 20*time.Second, 10*time.Millisecond,
		"the first operation never reached the pause")

	go func() { secondDone <- second() }()

	var (
		returned bool
		deadline = time.Now().Add(20 * time.Second)
	)

	for !returned && waitingBackends(t, s, ctx) < 2 {
		require.True(t, time.Now().Before(deadline), "the second operation neither waited nor returned")

		select {
		case secondErr = <-secondDone:
			returned = true
		case <-time.After(10 * time.Millisecond):
		}
	}

	release()

	firstErr = <-firstDone

	if !returned {
		secondErr = <-secondDone
	}

	return firstErr, secondErr
}

// longLoserLockTimeout keeps a removal waiting at its lock while a test holds the other operation.
func longLoserLockTimeout(t *testing.T) {
	timeout := laneRetireLockTimeout
	t.Cleanup(func() { laneRetireLockTimeout = timeout })

	laneRetireLockTimeout = 30 * time.Second
}

// TestLanesLoserRemovalRaces: each operation that can name a loser comes wholly before its removal
// or wholly after it.
func TestLanesLoserRemovalRaces(t *testing.T) {
	type fixture struct {
		s                    *Store
		ctx                  context.Context
		parent, loser, child *bt.Tx
		// missing is MarkBlockSeen's answer.
		missing []bool
	}

	hold := func(f *fixture) error {
		var err error
		f.missing, err = f.s.MarkBlockSeen(f.ctx, []chainhash.Hash{*f.loser.TxIDChainHash()})

		return err
	}
	createChild := func(f *fixture) error {
		_, err := f.s.Create(f.ctx, f.child, 1_728, utxo.WithConflicting(true), utxo.WithLanePosition(loserPos(2)),
			utxo.WithParentLanePositions([]uint64{loserPos(1)}))

		return err
	}
	remove := func(f *fixture) error { return prune(f.s, f.ctx, 1_728) }

	for _, tc := range []struct {
		name         string
		removalFirst bool
		// pausedChild is the note whose insert holds an operation that comes first.
		pausedChild func(f *fixture) *bt.Tx
		other       func(f *fixture) error
		check       func(t *testing.T, f *fixture, err error)
	}{
		{name: "a hold after the removal", removalFirst: true, other: hold, check: func(t *testing.T, f *fixture, err error) {
			require.NoError(t, err)
			require.Equal(t, []bool{true}, f.missing)
			require.False(t, isStored(t, f.s, f.ctx, f.loser))
		}},
		{name: "a hold before the removal", pausedChild: func(f *fixture) *bt.Tx { return f.loser }, other: hold, check: func(t *testing.T, f *fixture, err error) {
			require.NoError(t, err)
			require.Equal(t, []bool{false}, f.missing)
			require.True(t, isStored(t, f.s, f.ctx, f.loser))
		}},
		{name: "a losing child after the removal", removalFirst: true, other: createChild, check: func(t *testing.T, f *fixture, err error) {
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.False(t, isStored(t, f.s, f.ctx, f.child))
			require.Empty(t, conflictChildrenOf(t, f.s, f.ctx, hashBytes(f.loser)))
		}},
		{name: "a losing child before the removal", pausedChild: func(f *fixture) *bt.Tx { return f.child }, other: createChild, check: func(t *testing.T, f *fixture, err error) {
			require.NoError(t, err)
			require.True(t, isStored(t, f.s, f.ctx, f.child))
			require.True(t, isStored(t, f.s, f.ctx, f.loser))
		}},
		{name: "a second copy after the removal", removalFirst: true, other: func(f *fixture) error {
			_, err := f.s.Create(f.ctx, f.loser, 1_728, utxo.WithLanePosition(loserPos(9)), utxo.WithParentLanePositions([]uint64{loserPos(0)}))

			return err
		}, check: func(t *testing.T, f *fixture, err error) {
			require.NoError(t, err)

			got, ok := nullableLane(t, f.s, f.ctx, "SELECT lane_position FROM tx_ident WHERE txid = $1", hashBytes(f.loser))
			requireLaneValue(t, loserPos(9), got, ok, "stored again at the new position")
		}},
		{name: "a second copy before the removal", pausedChild: func(f *fixture) *bt.Tx { return f.loser }, other: func(f *fixture) error {
			_, err := f.s.Create(f.ctx, f.loser, 1_728, utxo.WithConflicting(true), utxo.WithLanePosition(loserPos(9)),
				utxo.WithParentLanePositions([]uint64{loserPos(0)}))

			return err
		}, check: func(t *testing.T, f *fixture, err error) {
			require.ErrorIs(t, err, errors.ErrTxExists)
			require.True(t, isStored(t, f.s, f.ctx, f.loser))
		}},
		{name: "a reprieve before the removal", pausedChild: func(f *fixture) *bt.Tx { return f.loser }, other: func(f *fixture) error {
			_, _, err := f.s.SetConflicting(f.ctx, []chainhash.Hash{*f.loser.TxIDChainHash()}, false)

			return err
		}, check: func(t *testing.T, f *fixture, err error) {
			require.NoError(t, err)
			require.True(t, isStored(t, f.s, f.ctx, f.loser))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newLoserStore(t)
			longLoserLockTimeout(t)

			f := &fixture{s: s, ctx: ctx, parent: loserParent(t, s, ctx, 3)}
			f.loser = childOf(t, f.parent, 0)
			conflictingAt(t, s, ctx, f.loser, loserPos(1), loserPos(0))
			f.child = childOf(t, f.loser, 0)

			require.NoError(t, s.SetBlockHeight(1_728))
			copies := newLaneCopiesCheck(s, f.parent, f.loser, f.child)
			copies.require(t, ctx, "the setup")

			var otherErr, removeErr error

			if tc.removalFirst {
				release := pauseStatements(t, s, ctx, "BEFORE DELETE", "tx_ident", isTx("OLD", f.loser))
				removeErr, otherErr = race(t, s, ctx, release, func() error { return remove(f) }, func() error { return tc.other(f) })
			} else {
				release := pauseStatements(t, s, ctx, "BEFORE INSERT", "conflict_children",
					fmt.Sprintf("NEW.child_txid = '\\x%x'::bytea", hashBytes(tc.pausedChild(f))))
				otherErr, removeErr = race(t, s, ctx, release, func() error { return tc.other(f) }, func() error { return remove(f) })
			}

			require.NoError(t, removeErr)
			tc.check(t, f, otherErr)
			copies.require(t, ctx, "the race")
		})
	}

	// The mark of one row has committed and the call waits on a row of a later leaf.
	t.Run("a removal between the mark and the hold", func(t *testing.T) {
		s, ctx := newLoserStore(t)
		parent := loserParent(t, s, ctx, 3)

		loser := childOf(t, parent, 0)
		for loser.LockTime = 1; LeafFor(hashBytes(loser)) > 3; loser.LockTime++ {
			require.Less(t, loser.LockTime, uint32(100_000))
		}

		conflictingAt(t, s, ctx, loser, loserPos(1), loserPos(0))

		later := childOf(t, parent, 1)
		for later.LockTime = 1; LeafFor(hashBytes(later)) <= 3; later.LockTime++ {
			require.Less(t, later.LockTime, uint32(100_000))
		}

		spendAt(t, s, ctx, later, loserPos(5), loserPos(0))
		require.NoError(t, s.SetBlockHeight(1_728))

		var missing []bool

		release := pauseStatements(t, s, ctx, "BEFORE UPDATE", "tx_ident", isTx("NEW", later))
		holdErr, removeErr := race(t, s, ctx, release, func() (err error) {
			missing, err = s.MarkBlockSeen(ctx, []chainhash.Hash{*loser.TxIDChainHash(), *later.TxIDChainHash()})

			return err
		}, func() error { return prune(s, ctx, 1_728) })

		require.NoError(t, holdErr)
		require.NoError(t, removeErr)
		require.False(t, isStored(t, s, ctx, loser))
		require.Equal(t, []bool{true, false}, missing)
	})

	// The pass judged both losers from one page, and the second's row changes while the first goes.
	for _, tc := range []struct{ name, set string }{
		{"its flag cleared after it was judged", fmt.Sprintf("flags = flags - %d", FlagConflicting)},
		{"its position changed after it was judged", "lane_position = lane_position + 1"},
		{"its unmined marker cleared after it was judged", "off_chain_since = NULL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newLoserStore(t)
			longLoserLockTimeout(t)

			parent := loserParent(t, s, ctx, 3)
			// One page is of one leaf, in txid order.
			first, second := childOf(t, parent, 0), childOf(t, parent, 1)
			for second.LockTime = 1; LeafFor(hashBytes(second)) != LeafFor(hashBytes(first)) || !sortsBefore(first, second); second.LockTime++ {
				require.Less(t, second.LockTime, uint32(100_000))
			}

			conflictingAt(t, s, ctx, first, loserPos(1), loserPos(0))
			conflictingAt(t, s, ctx, second, loserPos(2), loserPos(0))
			require.NoError(t, s.SetBlockHeight(1_728))

			changed := losersCounted(t, "changed")
			release := pauseStatements(t, s, ctx, "BEFORE DELETE", "tx_ident", isTx("OLD", first))

			removeErr, updateErr := race(t, s, ctx, release, func() error { return prune(s, ctx, 1_728) }, func() error {
				_, err := s.pool.Exec(ctx, "UPDATE tx_ident SET "+tc.set+" WHERE txid = $1", hashBytes(second))

				return err
			})

			require.NoError(t, removeErr)
			require.NoError(t, updateErr)
			require.False(t, isStored(t, s, ctx, first))
			require.True(t, isStored(t, s, ctx, second))
			require.Equal(t, changed+1, losersCounted(t, "changed"))
		})
	}

	for _, removalFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("an unspend, removal first %v", removalFirst), func(t *testing.T) {
			s, ctx := newLoserStore(t)
			longLoserLockTimeout(t)

			parent := loserParent(t, s, ctx, 3)
			loser := childOf(t, parent, 0)
			spendAt(t, s, ctx, loser, loserPos(1), loserPos(0))
			affected := markConflicting(t, s, ctx, loser)
			require.Len(t, affected, 1)

			require.NoError(t, s.SetBlockHeight(1_728))
			copies := newLaneCopiesCheck(s, parent, loser)

			remove := func() error { return prune(s, ctx, 1_728) }
			unspend := func() error { return s.Unspend(ctx, affected) }

			// The pause is on the coin's restore, which both do.
			release := pauseStatements(t, s, ctx, "AFTER INSERT", "utxo", isTx("NEW", parent))

			if removalFirst {
				removeErr, unspendErr := race(t, s, ctx, release, remove, unspend)
				require.NoError(t, removeErr)
				// Its statement began before the removal committed, so it cannot account for the
				// coin and answers an error, which a retry clears.
				t.Log(unspendErr)
				require.False(t, isStored(t, s, ctx, loser))
			} else {
				unspendErr, removeErr := race(t, s, ctx, release, unspend, remove)
				require.NoError(t, unspendErr)
				require.NoError(t, removeErr)
				require.True(t, isStored(t, s, ctx, loser), "its removal rolled back")
				require.NoError(t, prune(s, ctx, 1_776))
				require.False(t, isStored(t, s, ctx, loser))
			}

			require.NoError(t, unspend())
			require.Equal(t, 1, liveOutput(t, s, ctx, parent, 0))
			copies.require(t, ctx, "the race")
		})
	}
}
