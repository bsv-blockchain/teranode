package lanetest_test

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/stretchr/testify/require"
)

// The readers at lanes act on Placement: a row names its block, a floor names none, and anything the
// index cannot judge is Unjudged, never "not mined".
func TestPlacement(t *testing.T) {
	opts := lanetest.Options{IDBase: 5_000}
	r := lanetest.Install(t, opts)
	rowID := opts.ID(lanetest.RowHeight)
	anchor := lanetest.Anchor

	row := lanereader.Placement{Mined: true, BlockID: rowID, Height: lanetest.RowHeight}
	floor := lanereader.Placement{Mined: true, Settled: true, AnchorHeight: anchor}
	noPosition := lanereader.Placement{Unjudged: lanereader.KindNoPosition}

	tests := []struct {
		name    string
		pos     uint64
		onMain  lanereader.Placement
		onFork  lanereader.Placement
		takenBy []uint32
	}{
		{"row", lanetest.RowPos, row, row, []uint32{rowID}},
		{"floor", lanetest.FloorPos, floor, floor, nil},
		{"not mined", lanetest.UnminedPos, lanereader.Placement{}, lanereader.Placement{}, nil},
		{"fork only", lanetest.ForkPos, lanereader.Placement{}, lanereader.Placement{Mined: true, BlockID: lanetest.ForkBlock, Height: lanetest.ForkHeight}, []uint32{lanetest.ForkBlock}},
		{"no position", 0, noPosition, noPosition, nil},
	}

	// One judge for every row: it loads the fork's chain once and answers each position on it.
	forkJudge := r.ParentJudge(context.Background(), lanetest.Hash(lanetest.ForkBlock))

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.onMain, r.PlaceOnMain(tt.pos))
			require.Equal(t, tt.onFork, r.PlaceOnChain(context.Background(), lanetest.Hash(lanetest.ForkBlock), tt.pos))
			require.Equal(t, tt.onFork, forkJudge.Place(tt.pos))

			taken, unjudged := r.BlocksTaking(tt.pos)
			if tt.pos == 0 {
				require.Equal(t, lanereader.KindNoPosition, unjudged)
			} else {
				require.Empty(t, unjudged)
				require.ElementsMatch(t, tt.takenBy, taken)
			}
		})
	}

	places := r.PlaceAllOnChain(context.Background(), lanetest.Hash(opts.ID(lanetest.Tip)), []uint64{lanetest.RowPos, lanetest.UnminedPos, lanetest.ForkPos})
	require.Equal(t, []lanereader.Placement{{Mined: true, BlockID: rowID, Height: lanetest.RowHeight}, {}, {}}, places)

	require.Equal(t, row, r.PlaceOnMain(lane.CoinbasePosition(rowID)))

	// A chain ending below the row's block does not hold it; a chain the index cannot load is unjudged.
	require.Equal(t, lanereader.Placement{}, r.PlaceOnChain(context.Background(), lanetest.Hash(opts.ID(lanetest.RowHeight-1)), lanetest.RowPos))
	require.Equal(t, lanereader.Placement{Unjudged: lanereader.KindNotLoaded}, r.PlaceOnChain(context.Background(), lanetest.Hash(9_999), lanetest.RowPos))
}

// A main-chain block whose rows are not in yet sets Rowless on a "not mined" answer; a nil reader is
// not ready.
func TestPlacementRowlessAndNotReady(t *testing.T) {
	r := lanetest.Install(t, lanetest.Options{RowlessTip: true})

	require.Equal(t, lanereader.Placement{Rowless: true}, r.PlaceOnMain(lanetest.UnminedPos))
	require.Equal(t, lanereader.Placement{Rowless: true}, r.ParentJudge(context.Background(), lanetest.Hash(lanetest.Tip+1)).Place(lanetest.UnminedPos))
	require.Equal(t, lanereader.Placement{Mined: true, BlockID: lanetest.RowHeight, Height: lanetest.RowHeight}, r.PlaceOnMain(lanetest.RowPos))

	taken, unjudged := r.BlocksTaking(lanetest.RowPos)
	require.Empty(t, unjudged, "a block without rows is not listed, as a block list does not list it before its mined write")
	require.Equal(t, []uint32{lanetest.RowHeight}, taken)

	var none *lanereader.Reader

	require.Equal(t, lanereader.Placement{Unjudged: lanereader.KindNotReady}, none.PlaceOnMain(lanetest.RowPos))
	require.Equal(t, lanereader.Placement{Unjudged: lanereader.KindNotReady}, none.PlaceOnChain(context.Background(), lanetest.Hash(1), lanetest.RowPos))
	require.Equal(t, lanereader.Placement{Unjudged: lanereader.KindNotReady}, none.ParentJudge(context.Background(), lanetest.Hash(1)).Place(lanetest.RowPos))

	_, unjudged = none.BlocksTaking(lanetest.RowPos)
	require.Equal(t, lanereader.KindNotReady, unjudged)
}
