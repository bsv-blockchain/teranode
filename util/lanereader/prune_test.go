package lanereader

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// fillerLane is the lane every test block also takes a position in, so no main-chain block is a
// block without rows, which would make the rule answer no_rows.
const fillerLane = 250

func pruneBlockHash(id uint32) chainhash.Hash {
	var h chainhash.Hash
	h[0], h[1], h[2], h[3] = byte(id), byte(id>>8), byte(id>>16), byte(id>>24)
	h[31] = 2

	return h
}

func laneRows(t *testing.T, laneNum uint8, positions ...uint64) []lane.MapRow {
	t.Helper()

	bm := roaring64.New()
	bm.AddMany(positions)

	rows, err := lane.BuildMapRows(laneNum, bm)
	require.NoError(t, err)

	return rows
}

// pruneIndex builds a main chain of heights 1 to tip, block ID = height + idBase, where took[h]
// are the rows of block h beside its filler row, and forks are extra blocks off the main chain.
type pruneIndex struct {
	t      *testing.T
	idx    *lane.Index
	settle uint32
	took   map[uint32][][]lane.MapRow
	forks  []forkBlock
	// noRowsAt is a main-chain height whose block has no rows at all, and coinbaseOnlyAt one whose
	// block holds only its coinbase.
	noRowsAt       uint32
	coinbaseOnlyAt uint32
	// over, when set, is the index's budget and the reads of its spilled rows.
	over *lane.Overflow
	// idBase is added to each main-chain block's height to give its ID, so the two can differ.
	idBase uint32
}

type forkBlock struct {
	id, parent, height uint32
	rows               [][]lane.MapRow
}

func newPruneIndex(t *testing.T, settle uint32) *pruneIndex {
	return &pruneIndex{t: t, settle: settle, took: map[uint32][][]lane.MapRow{}}
}

func (p *pruneIndex) at(height uint32, rows ...[]lane.MapRow) *pruneIndex {
	p.took[height] = append(p.took[height], rows...)

	return p
}

func (p *pruneIndex) fork(id, parent, height uint32, rows ...[]lane.MapRow) *pruneIndex {
	p.forks = append(p.forks, forkBlock{id, parent, height, rows})

	return p
}

// build loads the chain up to tip and returns a reader folding at p.settle.
func (p *pruneIndex) build(tip uint32) *Reader {
	p.t.Helper()

	p.idx = lane.NewIndex(p.settle)
	if p.over != nil {
		p.idx = lane.NewIndexWithOverflow(p.settle, p.over)
	}

	for h := uint32(1); h <= tip; h++ {
		var all []lane.MapRow

		if h != p.noRowsAt && h != p.coinbaseOnlyAt {
			all = append(all, laneRows(p.t, fillerLane, uint64(h))...)

			for _, r := range p.took[h] {
				all = append(all, r...)
			}
		}

		b := lane.IndexBlock{ID: h + p.idBase, Height: h, Hash: pruneBlockHash(h), Parent: pruneBlockHash(h - 1)}
		if h == p.coinbaseOnlyAt {
			b.TxCount = 1
		}

		require.NoError(p.t, p.idx.AddBlock(b, all))
	}

	for _, f := range p.forks {
		var all []lane.MapRow
		for _, r := range f.rows {
			all = append(all, r...)
		}

		require.NoError(p.t, p.idx.AddBlock(lane.IndexBlock{ID: f.id, Height: f.height, Hash: pruneBlockHash(f.id), Parent: pruneBlockHash(f.parent)}, all))
	}

	require.NoError(p.t, p.idx.SetTip(pruneBlockHash(tip)))

	r := newReader(ulogger.TestLogger{}, nil, p.settle)
	r.idx.Store(p.idx)
	if p.over != nil {
		r.over = r.watch(p.over)
	}

	return r
}

var (
	parentHash  = chainhash.HashH([]byte("parent"))
	spenderHash = chainhash.HashH([]byte("spender"))
	otherHash   = chainhash.HashH([]byte("other spender"))
)

func candidate(parentPos uint64, spenders ...uint64) *PruneCandidate {
	c := &PruneCandidate{Parent: parentHash, ParentPos: parentPos}

	for i, s := range spenders {
		h := spenderHash
		if i > 0 {
			h = otherHash
		}

		c.Spenders = append(c.Spenders, PruneSpender{Hash: h, Pos: s})
	}

	return c
}

func verdictCount(store, today, lanes, reason string) float64 {
	initPruneMetrics()

	return testutil.ToFloat64(prometheusLanePrunerVerdicts.WithLabelValues(store, today, lanes, reason))
}

func TestPruneJudgeAtOffDoesNothing(t *testing.T) {
	var r *Reader

	j := r.PruneJudge(PruneStoreUtxoset)
	require.Nil(t, j)

	require.Equal(t, PruneVerdict{}, j.Judge(TodayDelete, candidate(lane.Pack(7, 500))))
	j.Reads("page", 3)
	j.Unjudged("record_error", 1)
	require.Zero(t, j.Elapsed())
	j.Done()
}

// TestPruneJudgeEachReason walks every reason the lane rule gives: parent P is at lane 7 position
// 500, its spender C at lane 9 position 40, the tip at 300, at a lane depth of 100 unless the case
// says otherwise: the judge's depth is the index's fold depth.
func TestPruneJudgeEachReason(t *testing.T) {
	parent := lane.Pack(7, 500)
	spender := lane.Pack(9, 40)
	other := lane.Pack(9, 41)

	cases := []struct {
		name  string
		chain func(p *pruneIndex) *pruneIndex
		depth uint32
		c     *PruneCandidate
		want  PruneVerdict
	}{
		{
			name:  "both below the floor",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)).at(190, laneRows(t, 9, 40)) },
			c:     candidate(parent, spender),
			want:  PruneVerdict{PruneDelete, ReasonSettled},
		},
		{
			name:  "depth 50: rows exactly the depth deep are settled",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(220, laneRows(t, 7, 500)).at(250, laneRows(t, 9, 40)) },
			depth: 50,
			c:     candidate(parent, spender),
			want:  PruneVerdict{PruneDelete, ReasonSettled},
		},
		{
			name:  "depth 50: a row one short of the depth is shallow",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(220, laneRows(t, 7, 500)).at(251, laneRows(t, 9, 40)) },
			depth: 50,
			c:     candidate(parent, spender),
			want:  PruneVerdict{PruneKeep, ReasonSpenderShallow},
		},
		{
			name:  "a spender 50 deep is shallow at depth 100",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)).at(250, laneRows(t, 9, 40)) },
			c:     candidate(parent, spender),
			want:  PruneVerdict{PruneKeep, ReasonSpenderShallow},
		},
		{
			name:  "a shallow parent",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(250, laneRows(t, 7, 500)).at(150, laneRows(t, 9, 40)) },
			c:     candidate(parent, spender),
			want:  PruneVerdict{PruneKeep, ReasonParentShallow},
		},
		{
			name:  "depth 10: a spender 10 deep is settled",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)).at(290, laneRows(t, 9, 40)) },
			depth: 10,
			c:     candidate(parent, spender),
			want:  PruneVerdict{PruneDelete, ReasonSettled},
		},
		{
			name:  "depth 10: a spender 9 deep is shallow",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)).at(291, laneRows(t, 9, 40)) },
			depth: 10,
			c:     candidate(parent, spender),
			want:  PruneVerdict{PruneKeep, ReasonSpenderShallow},
		},
		{
			name:  "an unmined spender",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)).at(160, laneRows(t, 9, 39)) },
			c:     candidate(parent, spender),
			want:  PruneVerdict{PruneKeep, ReasonSpenderUnmined},
		},
		{
			name: "a spender only a fork block took",
			chain: func(p *pruneIndex) *pruneIndex {
				return p.at(150, laneRows(t, 7, 500)).at(160, laneRows(t, 9, 39)).fork(5000, 249, 250, laneRows(t, 9, 40))
			},
			c:    candidate(parent, spender),
			want: PruneVerdict{PruneKeep, ReasonSpenderOffChain},
		},
		{
			name:  "an unmined parent",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 499)).at(190, laneRows(t, 9, 40)) },
			c:     candidate(parent, spender),
			want:  PruneVerdict{PruneKeep, ReasonParentUnmined},
		},
		{
			name:  "an unmined conflicting parent is counted conflicting",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 499)).at(190, laneRows(t, 9, 40)) },
			c:     &PruneCandidate{Parent: parentHash, ParentPos: parent, Spenders: []PruneSpender{{Hash: spenderHash, Pos: spender}}, Conflicting: true},
			want:  PruneVerdict{PruneKeep, ReasonConflicting},
		},
		{
			name: "a conflicting parent only a fork block took is counted conflicting",
			chain: func(p *pruneIndex) *pruneIndex {
				return p.at(150, laneRows(t, 7, 499)).at(190, laneRows(t, 9, 40)).fork(5000, 249, 250, laneRows(t, 7, 500))
			},
			c:    &PruneCandidate{Parent: parentHash, ParentPos: parent, Spenders: []PruneSpender{{Hash: spenderHash, Pos: spender}}, Conflicting: true},
			want: PruneVerdict{PruneKeep, ReasonConflicting},
		},
		{
			name:  "a zero-output parent, mined deep",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)) },
			c:     candidate(parent),
			want:  PruneVerdict{PruneDelete, ReasonSettled},
		},
		{
			name:  "a zero-output parent, unmined",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 499)) },
			c:     candidate(parent),
			want:  PruneVerdict{PruneKeep, ReasonParentUnmined},
		},
		{
			name:  "a parent with no position",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(190, laneRows(t, 9, 40)) },
			c:     candidate(lane.None, spender),
			want:  PruneVerdict{PruneCannotJudge, ReasonNoPosition},
		},
		{
			name:  "a spender with no position",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)) },
			c:     candidate(parent, lane.None),
			want:  PruneVerdict{PruneCannotJudge, ReasonNoPosition},
		},
		{
			name:  "a spender quick validation stored no record for, in a checkpointed block, is settled",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)) },
			c:     candidate(parent, lane.CheckpointSpender),
			want:  PruneVerdict{PruneDelete, ReasonSettled},
		},
		{
			name:  "the checkpoint marker never stands for a parent",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(190, laneRows(t, 9, 40)) },
			c:     candidate(lane.CheckpointSpender, spender),
			want:  PruneVerdict{PruneCannotJudge, ReasonNoPosition},
		},
		{
			name:  "an unsettled spender outranks one with no position: the keep is certain",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)).at(160, laneRows(t, 9, 39)) },
			c:     candidate(parent, lane.None, other),
			want:  PruneVerdict{PruneKeep, ReasonSpenderUnmined},
		},
		{
			name:  "a position below anything the index loaded",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)).at(190, laneRows(t, 9, 400)) },
			c:     candidate(parent, spender),
			want:  PruneVerdict{PruneCannotJudge, ReasonNotLoaded},
		},
		{
			name:  "slots that could not be read",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)).at(190, laneRows(t, 9, 40)) },
			c:     &PruneCandidate{Parent: parentHash, ParentPos: parent, Spenders: []PruneSpender{{Hash: spenderHash, Pos: spender}}, Unread: true},
			want:  PruneVerdict{PruneCannotJudge, ReasonSpenderUnread},
		},
		{
			name:  "a coinbase parent outside the coinbase lane, which no row takes, cannot be judged",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 499)).at(190, laneRows(t, 9, 40)) },
			c:     &PruneCandidate{Parent: parentHash, ParentPos: parent, Spenders: []PruneSpender{{Hash: spenderHash, Pos: spender}}, Coinbase: true},
			want:  PruneVerdict{PruneCannotJudge, ReasonCoinbase},
		},
		{
			name:  "a coinbase parent with an unmined spender is kept for the spender",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 499)).at(160, laneRows(t, 9, 39)) },
			c:     &PruneCandidate{Parent: parentHash, ParentPos: parent, Spenders: []PruneSpender{{Hash: spenderHash, Pos: spender}}, Coinbase: true},
			want:  PruneVerdict{PruneKeep, ReasonSpenderUnmined},
		},
		{
			name:  "a coinbase parent a row takes is judged as any other",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)).at(190, laneRows(t, 9, 40)) },
			c:     &PruneCandidate{Parent: parentHash, ParentPos: parent, Spenders: []PruneSpender{{Hash: spenderHash, Pos: spender}}, Coinbase: true},
			want:  PruneVerdict{PruneDelete, ReasonSettled},
		},
		{
			name: "a coinbase in the coinbase lane is settled by its block's row",
			chain: func(p *pruneIndex) *pruneIndex {
				return p.at(150, laneRows(t, lane.CoinbaseLane, 150)).at(190, laneRows(t, 9, 40))
			},
			c:    &PruneCandidate{Parent: parentHash, ParentPos: lane.CoinbasePosition(150), Spenders: []PruneSpender{{Hash: spenderHash, Pos: spender}}, Coinbase: true},
			want: PruneVerdict{PruneDelete, ReasonSettled},
		},
		{
			name: "a coinbase in the coinbase lane whose block has no coinbase row is unmined, not unjudged",
			chain: func(p *pruneIndex) *pruneIndex {
				return p.at(149, laneRows(t, lane.CoinbaseLane, 149)).at(151, laneRows(t, lane.CoinbaseLane, 151)).at(190, laneRows(t, 9, 40))
			},
			c:    &PruneCandidate{Parent: parentHash, ParentPos: lane.CoinbasePosition(150), Spenders: []PruneSpender{{Hash: spenderHash, Pos: spender}}, Coinbase: true},
			want: PruneVerdict{PruneKeep, ReasonParentUnmined},
		},
		{
			name: "of two coinbases at one height, the fork block's is off the chain",
			chain: func(p *pruneIndex) *pruneIndex {
				return p.at(250, laneRows(t, lane.CoinbaseLane, 250)).at(190, laneRows(t, 9, 40)).
					fork(5000, 249, 250, laneRows(t, lane.CoinbaseLane, 5000))
			},
			c:    &PruneCandidate{Parent: parentHash, ParentPos: lane.CoinbasePosition(5000), Spenders: []PruneSpender{{Hash: spenderHash, Pos: spender}}, Coinbase: true},
			want: PruneVerdict{PruneKeep, ReasonParentOffChain},
		},
		{
			name:  "two spenders, the second unmined",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)).at(190, laneRows(t, 9, 40)) },
			c:     candidate(parent, spender, other),
			want:  PruneVerdict{PruneKeep, ReasonSpenderUnmined},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			depth := tc.depth
			if depth == 0 {
				depth = testFoldDepth
			}

			r := tc.chain(newPruneIndex(t, depth)).build(300)
			j := r.PruneJudge(PruneStoreUtxoset)
			require.Equal(t, depth, j.Depth())
			require.Equal(t, tc.want, j.Judge(TodayDelete, tc.c))
		})
	}
}

// A conflict loser is removed only when no block the index holds took its position. A block that did
// keeps it, and an answer that cannot be judged, or a snapshot behind the pruner, retries.
func TestPruneJudgeLoser(t *testing.T) {
	loser := lane.Pack(7, 500)

	cases := []struct {
		name   string
		chain  func(p *pruneIndex) *pruneIndex
		noPos  bool
		height uint32
		fate   LoserFate
		want   PruneVerdict
	}{
		{
			name:  "no block took it",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 499)) },
			fate:  LoserRemove,
			want:  PruneVerdict{PruneDelete, ReasonConflicting},
		},
		{
			name:  "a main chain block took it deep",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)) },
			fate:  LoserKeep,
			want:  PruneVerdict{PruneKeep, ReasonSettled},
		},
		{
			name:  "a main chain block took it shallow",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(250, laneRows(t, 7, 500)) },
			fate:  LoserKeep,
			want:  PruneVerdict{PruneKeep, ReasonParentShallow},
		},
		{
			name: "only a fork block took it",
			chain: func(p *pruneIndex) *pruneIndex {
				return p.at(150, laneRows(t, 7, 499)).fork(5000, 249, 250, laneRows(t, 7, 500))
			},
			fate: LoserKeep,
			want: PruneVerdict{PruneKeep, ReasonConflicting},
		},
		{
			name:   "no block took it, in a snapshot behind the pruner",
			chain:  func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 499)) },
			height: 301,
			fate:   LoserRetry,
			want:   PruneVerdict{PruneKeep, ReasonConflicting},
		},
		{
			name:  "no position",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 499)) },
			noPos: true,
			fate:  LoserRetry,
			want:  PruneVerdict{PruneCannotJudge, ReasonNoPosition},
		},
		{
			name:  "a position below anything the index loaded",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 900)) },
			fate:  LoserRetry,
			want:  PruneVerdict{PruneCannotJudge, ReasonNotLoaded},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pos, height := loser, uint32(300)
			if tc.noPos {
				pos = lane.None
			}

			if tc.height != 0 {
				height = tc.height
			}

			j := tc.chain(newPruneIndex(t, testFoldDepth)).build(300).PruneJudge(PruneStoreAerospike)

			fate, verdict := j.JudgeLoser(pos, height)
			require.Equal(t, tc.fate, fate)
			require.Equal(t, tc.want, verdict)
		})
	}

	r := newReader(ulogger.TestLogger{}, nil, testFoldDepth)
	r.idx.Store(lane.NewIndex(testFoldDepth))

	j := r.PruneJudge(PruneStoreAerospike)
	before := verdictCount(PruneStoreAerospike, "delete", PruneCannotJudge, ReasonNotReady)

	fate, verdict := j.JudgeLoser(loser, 300)
	require.Equal(t, LoserRetry, fate, "no snapshot")
	require.Equal(t, PruneVerdict{PruneCannotJudge, ReasonNotReady}, verdict)

	j.Done()
	require.InDelta(t, before+1, verdictCount(PruneStoreAerospike, "delete", PruneCannotJudge, ReasonNotReady), 0, "counted beside today's delete")

	fate, verdict = (*PruneJudge)(nil).JudgeLoser(loser, 300)
	require.Equal(t, LoserRetry, fate)
	require.Equal(t, PruneVerdict{}, verdict)
}

// What a store at rows or lanes does with each verdict on a record today deletes: a conflict loser
// goes whatever the lane rule says, a keep or a fault is pushed back, a passing reason retries.
func TestPruneVerdictFate(t *testing.T) {
	cases := []struct {
		v           PruneVerdict
		conflicting bool
		want        PruneFate
	}{
		{v: PruneVerdict{PruneDelete, ReasonSettled}, want: FateDelete},
		{v: PruneVerdict{PruneKeep, ReasonConflicting}, conflicting: true, want: FateDelete},
		{v: PruneVerdict{PruneKeep, ReasonSpenderUnmined}, conflicting: true, want: FateDelete},
		{v: PruneVerdict{PruneCannotJudge, ReasonNotLoaded}, conflicting: true, want: FateDelete},
		{v: PruneVerdict{PruneKeep, ReasonSpenderShallow}, want: FatePushBack},
		{v: PruneVerdict{PruneCannotJudge, ReasonNoPosition}, want: FatePushBack},
		{v: PruneVerdict{PruneCannotJudge, ReasonCoinbase}, want: FatePushBack},
		{v: PruneVerdict{PruneCannotJudge, ReasonNotReady}, want: FateRetry},
		{v: PruneVerdict{PruneCannotJudge, ReasonNotLoaded}, want: FateRetry},
		{v: PruneVerdict{PruneCannotJudge, ReasonNoRows}, want: FateRetry},
		{v: PruneVerdict{PruneCannotJudge, ReasonSpenderUnread}, want: FateRetry},
	}

	for _, tc := range cases {
		require.Equal(t, tc.want, tc.v.Fate(tc.conflicting), "%s %s conflicting=%v", tc.v.Lanes, tc.v.Reason, tc.conflicting)
	}
}

// TestPruneJudgeBelowTheFloor: a parent and spender whose blocks folded answer from the floor, one
// comparison, and are settled.
func TestPruneJudgeBelowTheFloor(t *testing.T) {
	r := newPruneIndex(t, 100).at(20, laneRows(t, 7, 500)).at(30, laneRows(t, 9, 40)).build(300)

	require.Equal(t, lane.ViaFloor, r.MainView().Lookup(lane.Pack(7, 500)).Via)
	require.Equal(t, lane.ViaFloor, r.MainView().Lookup(lane.Pack(9, 40)).Via)

	j := r.PruneJudge(PruneStoreAerospike)
	require.Equal(t, PruneVerdict{PruneDelete, ReasonSettled}, j.Judge(TodayDelete, candidate(lane.Pack(7, 500), lane.Pack(9, 40))))
	require.Equal(t, [4]uint64{0, 0, 2, 0}, j.vias)
}

// TestPruneJudgeNoRows: a main chain with a block of no rows may hold a position no row takes, so the
// rule cannot call it unmined.
func TestPruneJudgeNoRows(t *testing.T) {
	p := newPruneIndex(t, 100).at(150, laneRows(t, 7, 500)).at(160, laneRows(t, 9, 39))
	p.noRowsAt = 250

	r := p.build(300)
	j := r.PruneJudge(PruneStoreAerospike)
	require.Equal(t, PruneVerdict{PruneCannotJudge, ReasonNoRows}, j.Judge(TodayDelete, candidate(lane.Pack(7, 500), lane.Pack(9, 40))))

	// A block of only its coinbase mined before the coinbase lane is not one: it has no row and is complete.
	p = newPruneIndex(t, 100).at(150, laneRows(t, 7, 500)).at(160, laneRows(t, 9, 39))
	p.coinbaseOnlyAt = 250

	j = p.build(300).PruneJudge(PruneStoreAerospike)
	require.Equal(t, PruneVerdict{PruneKeep, ReasonSpenderUnmined}, j.Judge(TodayDelete, candidate(lane.Pack(7, 500), lane.Pack(9, 40))))
}

// rowsOf returns the rows the index was given for block id, as the blockchain store returns them.
func (p *pruneIndex) rowsOf(id uint32) []lane.MapRow {
	var all []lane.MapRow

	for _, rows := range p.took[id] {
		all = append(all, rows...)
	}

	for _, f := range p.forks {
		if f.id == id {
			for _, rows := range f.rows {
				all = append(all, rows...)
			}
		}
	}

	return all
}

func TestPruneJudgeNotReady(t *testing.T) {
	r := newReader(ulogger.TestLogger{}, nil, 100)
	r.idx.Store(lane.NewIndex(100))

	j := r.PruneJudge(PruneStoreUtxoset)
	require.False(t, j.Ready())
	require.Equal(t, PruneVerdict{PruneCannotJudge, ReasonNotReady}, j.Judge(TodayKeep, candidate(lane.Pack(7, 500))))

	require.False(t, (*PruneJudge)(nil).Ready())
	require.True(t, newPruneIndex(t, 100).at(150, laneRows(t, 7, 500)).build(300).PruneJudge(PruneStoreUtxoset).Ready())
}

// TestPruneJudgeCountsBesideToday: each verdict is counted with today's decision, in Done, and the
// rule's time, lookups, reads and unjudged records are counted too.
func TestPruneJudgeCountsBesideToday(t *testing.T) {
	r := newPruneIndex(t, 100).at(150, laneRows(t, 7, 500)).at(190, laneRows(t, 9, 40)).at(160, laneRows(t, 9, 39)).build(300)

	settled := candidate(lane.Pack(7, 500), lane.Pack(9, 40))
	unmined := candidate(lane.Pack(7, 500), lane.Pack(9, 41))

	before := map[string]float64{
		"both delete":  verdictCount(PruneStoreAerospike, PruneDelete, PruneDelete, ReasonSettled),
		"both keep":    verdictCount(PruneStoreAerospike, PruneKeep, PruneKeep, ReasonSpenderUnmined),
		"today only":   verdictCount(PruneStoreAerospike, PruneDelete, PruneKeep, ReasonSpenderUnmined),
		"lanes only":   verdictCount(PruneStoreAerospike, PruneKeep, PruneDelete, ReasonSettled),
		"cannot judge": verdictCount(PruneStoreAerospike, PruneDelete, PruneCannotJudge, ReasonNoPosition),
	}

	j := r.PruneJudge(PruneStoreAerospike)
	j.Judge(TodayDelete, settled)
	j.Judge(TodayKeep, unmined)
	j.Judge(TodayDelete, unmined)
	j.Judge(TodayKeep, settled)
	j.Judge(TodayKeep, settled)
	j.Judge(TodayDelete, candidate(lane.None))
	j.Reads("page", 2)
	j.Unjudged("record_error", 1)
	j.SlotChecks(SlotCheckMismatch, 3)
	j.SlotChecks(SlotCheckMatch, 0)
	j.Time(time.Now().Add(-time.Millisecond))

	require.Equal(t, before["lanes only"], verdictCount(PruneStoreAerospike, PruneKeep, PruneDelete, ReasonSettled), "nothing is counted before Done")

	readsBefore := testutil.ToFloat64(prometheusLanePrunerReads.WithLabelValues(PruneStoreAerospike, "page"))
	unjudgedBefore := testutil.ToFloat64(prometheusLanePrunerUnjudged.WithLabelValues(PruneStoreAerospike, "record_error"))
	secondsBefore := testutil.ToFloat64(prometheusLanePrunerSeconds.WithLabelValues(PruneStoreAerospike))
	floorBefore := testutil.ToFloat64(prometheusLanePrunerLookups.WithLabelValues(PruneStoreAerospike, "floor"))
	noneBefore := testutil.ToFloat64(prometheusLanePrunerLookups.WithLabelValues(PruneStoreAerospike, "none"))
	mismatchBefore := testutil.ToFloat64(prometheusLanePrunerSlotChecks.WithLabelValues(PruneStoreAerospike, SlotCheckMismatch))

	j.Done()

	require.Equal(t, mismatchBefore+3, testutil.ToFloat64(prometheusLanePrunerSlotChecks.WithLabelValues(PruneStoreAerospike, SlotCheckMismatch)))

	require.Equal(t, before["both delete"]+1, verdictCount(PruneStoreAerospike, PruneDelete, PruneDelete, ReasonSettled))
	require.Equal(t, before["both keep"]+1, verdictCount(PruneStoreAerospike, PruneKeep, PruneKeep, ReasonSpenderUnmined))
	require.Equal(t, before["today only"]+1, verdictCount(PruneStoreAerospike, PruneDelete, PruneKeep, ReasonSpenderUnmined))
	require.Equal(t, before["lanes only"]+2, verdictCount(PruneStoreAerospike, PruneKeep, PruneDelete, ReasonSettled))
	require.Equal(t, before["cannot judge"]+1, verdictCount(PruneStoreAerospike, PruneDelete, PruneCannotJudge, ReasonNoPosition))
	require.Equal(t, readsBefore+2, testutil.ToFloat64(prometheusLanePrunerReads.WithLabelValues(PruneStoreAerospike, "page")))
	require.Greater(t, testutil.ToFloat64(prometheusLanePrunerSeconds.WithLabelValues(PruneStoreAerospike)), secondsBefore, "the rule's time is added")
	require.Equal(t, unjudgedBefore+1, testutil.ToFloat64(prometheusLanePrunerUnjudged.WithLabelValues(PruneStoreAerospike, "record_error")))
	// Five candidates with a parent position, each looking up the parent and its one spender: both
	// blocks folded, so the floor answers eight and nothing answers the unmined spender twice.
	require.Equal(t, floorBefore+8, testutil.ToFloat64(prometheusLanePrunerLookups.WithLabelValues(PruneStoreAerospike, "floor")))
	require.Equal(t, noneBefore+2, testutil.ToFloat64(prometheusLanePrunerLookups.WithLabelValues(PruneStoreAerospike, "none")))
	require.Positive(t, j.Elapsed())
}

// TestPruneJudgeSkipsARepeatedSpender: one spender of several outputs is looked up once.
func TestPruneJudgeSkipsARepeatedSpender(t *testing.T) {
	r := newPruneIndex(t, 100).at(150, laneRows(t, 7, 500)).at(190, laneRows(t, 9, 40)).build(300)

	j := r.PruneJudge(PruneStoreAerospike)
	require.Equal(t, PruneVerdict{PruneDelete, ReasonSettled}, j.Judge(TodayDelete, candidate(lane.Pack(7, 500), lane.Pack(9, 40), lane.Pack(9, 40), lane.Pack(9, 40))))
	require.Equal(t, uint64(2), j.vias[lane.ViaFloor])
}

func TestInstallIndexIsTheProcessReader(t *testing.T) {
	t.Cleanup(func() { current.Store(nil) })

	idx := lane.NewIndex(7)
	r := InstallIndex(ulogger.TestLogger{}, idx)
	require.Same(t, r, Current())
	require.Equal(t, uint32(7), r.FoldDepth(), "the reader judges at the index's fold depth")
	require.Nil(t, r.Snapshot(), "no tip yet")
}

// TestPruneJudgeStopsAtTheFirstUnsettledPosition: once one position keeps the parent, the rest are not
// looked up.
func TestPruneJudgeStopsAtTheFirstUnsettledPosition(t *testing.T) {
	r := newPruneIndex(t, 100).at(150, laneRows(t, 7, 500)).at(190, laneRows(t, 9, 40)).build(300)

	j := r.PruneJudge(PruneStoreAerospike)
	c := candidate(lane.Pack(7, 500), lane.Pack(9, 41), lane.Pack(9, 40))
	v, unmined := j.JudgeSpender(TodayDelete, c)
	require.Equal(t, PruneVerdict{PruneKeep, ReasonSpenderUnmined}, v)
	require.Same(t, &c.Spenders[0], unmined, "the spender that kept the parent")
	require.Equal(t, [4]uint64{1, 0, 1, 0}, j.vias, "the parent and the first spender, not the second")

	_, unmined = j.JudgeSpender(TodayDelete, candidate(lane.Pack(7, 500), lane.Pack(9, 40)))
	require.Nil(t, unmined, "a settled verdict names no spender")

	_, unmined = j.JudgeSpender(TodayDelete, candidate(lane.Pack(7, 900), lane.Pack(9, 40)))
	require.Nil(t, unmined, "an unmined parent names no spender")

	var off *PruneJudge
	_, unmined = off.JudgeSpender(TodayDelete, c)
	require.Nil(t, unmined)
	off.SlotChecks(SlotCheckMatch, 1)
}

// warnLogger records each warning's format and its formatted line.
type warnLogger struct {
	ulogger.TestLogger

	mu    sync.Mutex
	warns []string
	lines []string
}

func (l *warnLogger) Warnf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.warns = append(l.warns, format)
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

// last is the latest warning's formatted line, empty if there is none.
func (l *warnLogger) last() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.lines) == 0 {
		return ""
	}

	return l.lines[len(l.lines)-1]
}

// TestPruneJudgeLogsEachDirectionUnderItsOwnGate: the first disagreements of each direction are
// logged, then no more inside the minute, and one direction's lines do not use up the other's.
func TestPruneJudgeLogsEachDirectionUnderItsOwnGate(t *testing.T) {
	r := newPruneIndex(t, 100).at(150, laneRows(t, 7, 500)).at(190, laneRows(t, 9, 40)).build(300)
	log := &warnLogger{}
	r.logger = log

	settled := candidate(lane.Pack(7, 500), lane.Pack(9, 40))
	unmined := candidate(lane.Pack(7, 500), lane.Pack(9, 41))

	j := r.PruneJudge(PruneStoreUtxoset)

	for range disagreementsLogged + 3 {
		j.Judge(TodayDelete, unmined)
	}

	require.Len(t, log.warns, disagreementsLogged, "the first lines of today's-only direction, then none inside the minute")

	j.Judge(TodayKeep, settled)

	require.Len(t, log.warns, disagreementsLogged+1, "the alarm direction logs under its own gate")
	require.Contains(t, log.last(), "decided by  "+chainhash.Hash{}.String(), "a settled verdict has no decider")
	require.True(t, strings.Contains(log.warns[disagreementsLogged], "%s %s (log line %d)"))

	j.Judge(TodayKeepUndo, settled)
	j.Judge(TodayDelete, settled)
	require.Len(t, log.warns, disagreementsLogged+1, "neither keep_undo nor agreement logs")
	require.Contains(t, log.lines[0], "decided by spender "+unmined.Spenders[0].Hash.String(), "utxoset names a spender by its txid")

	// Aerospike's rule reads no spender txid, so it names a spender by the output it spent.
	j = r.PruneJudge(PruneStoreAerospike)
	j.Judge(TodayDelete, &PruneCandidate{ParentPos: lane.Pack(7, 500),
		Spenders: []PruneSpender{{Output: UnknownOutput, Pos: lane.None}, {Output: 3, Pos: lane.Pack(9, 41)}}})
	require.Contains(t, log.last(), "decided by spender output 3 at lane 9 position 41")
	require.Contains(t, log.last(), "spenders: an output with no position at lane 0 position 0 output 3 at lane 9 position 41;")

	parent := &PruneCandidate{Parent: chainhash.Hash{0x42}, ParentPos: lane.Pack(9, 41)}
	j.Judge(TodayDelete, parent)
	require.Contains(t, log.last(), "decided by parent "+parent.Parent.String())
}

// TestPruneJudgeDecideCountsLikeJudgeSpenderAndNeverLogs: Decide gives JudgeSpender's verdict and
// spender and counts it the same, but logs no disagreement in either direction, where JudgeSpender
// does.
func TestPruneJudgeDecideCountsLikeJudgeSpenderAndNeverLogs(t *testing.T) {
	r := newPruneIndex(t, 100).at(150, laneRows(t, 7, 500)).at(190, laneRows(t, 9, 40)).build(300)
	log := &warnLogger{}
	r.logger = log

	settled := candidate(lane.Pack(7, 500), lane.Pack(9, 40))
	unmined := candidate(lane.Pack(7, 500), lane.Pack(9, 41))

	j := r.PruneJudge(PruneStoreAerospike)
	count := func(today, lanes, reason string) float64 {
		return verdictCount(PruneStoreAerospike, today, lanes, reason)
	}
	before := count(PruneDelete, PruneKeep, ReasonSpenderUnmined)

	for range disagreementsLogged + 1 {
		v, spender := j.Decide(TodayDelete, unmined)
		require.Equal(t, PruneVerdict{PruneKeep, ReasonSpenderUnmined}, v)
		require.Same(t, &unmined.Spenders[0], spender, "the spender that kept the parent, as JudgeSpender returns it")
	}

	v, _ := j.Decide(TodayKeep, settled)
	require.Equal(t, PruneVerdict{PruneDelete, ReasonSettled}, v)
	require.Empty(t, log.warns, "Decide never logs")

	j.Done()
	require.Equal(t, before+float64(disagreementsLogged+1), count(PruneDelete, PruneKeep, ReasonSpenderUnmined), "and counts as JudgeSpender does")

	gotJudged, _ := j.JudgeSpender(TodayDelete, unmined)
	require.Equal(t, PruneVerdict{PruneKeep, ReasonSpenderUnmined}, gotJudged)
	require.Len(t, log.warns, 1, "JudgeSpender logs the same disagreement")

	var none *PruneJudge
	noneVerdict, noneSpender := none.Decide(TodayDelete, unmined)
	require.Equal(t, PruneVerdict{}, noneVerdict)
	require.Nil(t, noneSpender)
}

// TestPruneJudgeRetire walks each answer the identity rule gives transaction T at lane 7 position 500,
// the index tip at 300 with folding at depth 150 so rows from 101 to 150 deep are settled rows, the
// rule's depth 100, and the pruner at height 250 unless the case says otherwise.
func TestPruneJudgeRetire(t *testing.T) {
	own := lane.Pack(7, 500)

	cases := []struct {
		name     string
		chain    func(p *pruneIndex) *pruneIndex
		settle   uint32
		depth    uint32
		pos      uint64
		coinbase bool
		height   uint32
		want     PruneVerdict
	}{
		{
			name:  "a settled row at the pruner's height",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(190, laneRows(t, 7, 500)) },
			pos:   own, height: 190,
			want: PruneVerdict{PruneDelete, ReasonSettled},
		},
		{
			name:  "a settled row one above the pruner's height",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(190, laneRows(t, 7, 500)) },
			pos:   own, height: 189,
			want: PruneVerdict{PruneKeep, ReasonUnarchived},
		},
		{
			name:   "below the floor, the anchor at the pruner's height",
			chain:  func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)) },
			settle: 100, pos: own, height: 200,
			want: PruneVerdict{PruneDelete, ReasonSettled},
		},
		{
			name:   "below the floor, the anchor above the pruner's height",
			chain:  func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, 7, 500)) },
			settle: 100, pos: own, height: 199,
			want: PruneVerdict{PruneKeep, ReasonUnarchived},
		},
		{
			name:  "a row 120 deep is shallow at the rule's depth 150",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(180, laneRows(t, 7, 500)) },
			depth: 150, pos: own, height: 250,
			want: PruneVerdict{PruneKeep, ReasonParentShallow},
		},
		{
			name:  "a row 99 deep is shallow",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(201, laneRows(t, 7, 500)) },
			pos:   own, height: 300,
			want: PruneVerdict{PruneKeep, ReasonParentShallow},
		},
		{
			name: "taken only by a fork block",
			chain: func(p *pruneIndex) *pruneIndex {
				return p.at(160, laneRows(t, 7, 499)).fork(5000, 179, 180, laneRows(t, 7, 500))
			},
			pos: own, height: 250,
			want: PruneVerdict{PruneKeep, ReasonParentOffChain},
		},
		{
			name:  "taken by no block",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(160, laneRows(t, 7, 499)) },
			pos:   own, height: 250,
			want: PruneVerdict{PruneKeep, ReasonParentUnmined},
		},
		{
			name:  "no position",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(160, laneRows(t, 7, 500)) },
			pos:   lane.None, height: 250,
			want: PruneVerdict{PruneCannotJudge, ReasonNoPosition},
		},
		{
			name:  "a coinbase in the coinbase lane settled by its block's row",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(150, laneRows(t, lane.CoinbaseLane, 150)) },
			pos:   lane.CoinbasePosition(150), coinbase: true, height: 250,
			want: PruneVerdict{PruneDelete, ReasonSettled},
		},
		{
			name:  "a coinbase outside the coinbase lane that no row takes",
			chain: func(p *pruneIndex) *pruneIndex { return p.at(160, laneRows(t, 7, 499)) },
			pos:   own, coinbase: true, height: 250,
			want: PruneVerdict{PruneCannotJudge, ReasonCoinbase},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			settle := tc.settle
			if settle == 0 {
				settle = 150
			}

			// Block IDs run 1,000 ahead of heights, so the archive bound must compare a height.
			p := newPruneIndex(t, settle)
			p.idBase = 1_000
			depth := tc.depth
			if depth == 0 {
				depth = 100
			}

			r := tc.chain(p).build(300)
			// The rule's depth below the index's fold depth reaches the settled-row branch, which a
			// reader at one depth never takes: every row it holds is shallower than its fold depth.
			r.foldDepth = depth
			j := r.PruneJudge(PruneStoreUtxosetIdentity)
			require.Equal(t, tc.want, j.Retire(tc.pos, tc.coinbase, tc.height))
		})
	}
}

// TestPruneJudgeRetireKeepsAFloorWithNoAnchor: an index given a stored floor that has folded no block
// has no anchor to bound the floor's blocks by, so a position below that floor is not retired.
func TestPruneJudgeRetireKeepsAFloorWithNoAnchor(t *testing.T) {
	idx := lane.NewIndex(100)
	require.NoError(t, idx.StartFloor(lane.Floor{Lane: 7, Position: 1_000}))

	for h := uint32(1); h <= 50; h++ {
		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: h, Height: h, Hash: pruneBlockHash(h), Parent: pruneBlockHash(h - 1)},
			laneRows(t, fillerLane, uint64(h))))
	}

	require.NoError(t, idx.SetTip(pruneBlockHash(50)))

	r := newReader(ulogger.TestLogger{}, nil, 100)
	r.idx.Store(idx)

	require.Equal(t, lane.ViaFloor, r.MainView().Lookup(lane.Pack(7, 500)).Via)
	require.Zero(t, r.Snapshot().AnchorHeight())
	require.Equal(t, PruneVerdict{PruneKeep, ReasonUnarchived}, r.PruneJudge(PruneStoreUtxosetIdentity).Retire(lane.Pack(7, 500), false, 50))
}

// TestPruneJudgeRetireCountsAsTodayKeepAndNeverLogs: a retirement is counted under its own store with
// today=keep, and is not a disagreement, so it writes no warning; a nil or unready judge retires
// nothing.
func TestPruneJudgeRetireCountsAsTodayKeepAndNeverLogs(t *testing.T) {
	r := newPruneIndex(t, 288).at(150, laneRows(t, 7, 500)).build(450)
	log := &warnLogger{}
	r.logger = log

	before := verdictCount(PruneStoreUtxosetIdentity, PruneKeep, PruneDelete, ReasonSettled)
	unmined := verdictCount(PruneStoreUtxosetIdentity, PruneKeep, PruneKeep, ReasonParentUnmined)

	j := r.PruneJudge(PruneStoreUtxosetIdentity)

	for range disagreementsLogged + 1 {
		require.Equal(t, PruneVerdict{PruneDelete, ReasonSettled}, j.Retire(lane.Pack(7, 500), false, 250))
	}

	require.Equal(t, PruneVerdict{PruneKeep, ReasonParentUnmined}, j.Retire(lane.Pack(7, 501), false, 250))
	j.Done()

	require.Equal(t, before+float64(disagreementsLogged+1), verdictCount(PruneStoreUtxosetIdentity, PruneKeep, PruneDelete, ReasonSettled))
	require.Equal(t, unmined+1, verdictCount(PruneStoreUtxosetIdentity, PruneKeep, PruneKeep, ReasonParentUnmined))
	require.Empty(t, log.last(), "a retirement is never logged as a disagreement")

	require.Equal(t, PruneVerdict{}, (*PruneJudge)(nil).Retire(lane.Pack(7, 500), false, 250))

	unready := newReader(ulogger.TestLogger{}, nil, 100)
	unready.idx.Store(lane.NewIndex(100))
	require.Equal(t, PruneVerdict{PruneCannotJudge, ReasonNotReady}, unready.PruneJudge(PruneStoreUtxosetIdentity).Retire(lane.Pack(7, 500), false, 250))
}
