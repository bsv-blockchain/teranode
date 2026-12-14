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
	r := lanetest.Install(t, lanetest.Options{})
	anchor := lanetest.Anchor

	mainIDs := make(map[uint32]bool)
	for id := uint32(1); id <= lanetest.Tip; id++ {
		mainIDs[id] = true
	}

	recentIDs := map[uint32]bool{lanetest.RowHeight: true, lanetest.Tip: true}

	// A block the index has not loaded: above the anchor (numbered past it) it may hide a taker; below
	// it (genesis, ID 0) it is an ancestor of the anchor, which the floor holds.
	withUnloaded, withGenesis := map[uint32]bool{9_999: true}, map[uint32]bool{0: true}
	for id := range mainIDs {
		withUnloaded[id], withGenesis[id] = true, true
	}

	tests := []struct {
		name    string
		pos     uint64
		onMain  lanereader.Placement
		onIDs   lanereader.Placement
		onFork  lanereader.Placement
		ids     map[uint32]bool
		takenBy []uint32
	}{
		{"row", lanetest.RowPos, lanereader.Placement{Mined: true, BlockID: lanetest.RowHeight, Height: lanetest.RowHeight},
			lanereader.Placement{Mined: true, BlockID: lanetest.RowHeight, Height: lanetest.RowHeight}, lanereader.Placement{Mined: true, BlockID: lanetest.RowHeight, Height: lanetest.RowHeight}, mainIDs, []uint32{lanetest.RowHeight}},
		{"floor", lanetest.FloorPos, lanereader.Placement{Mined: true, Settled: true, AnchorHeight: anchor},
			lanereader.Placement{Mined: true, Settled: true, AnchorHeight: anchor}, lanereader.Placement{Mined: true, Settled: true, AnchorHeight: anchor}, mainIDs, nil},
		{"not mined", lanetest.UnminedPos, lanereader.Placement{}, lanereader.Placement{}, lanereader.Placement{}, mainIDs, nil},
		{"fork only", lanetest.ForkPos, lanereader.Placement{}, lanereader.Placement{}, lanereader.Placement{Mined: true, BlockID: lanetest.ForkBlock, Height: lanetest.ForkHeight}, mainIDs, []uint32{lanetest.ForkBlock}},
		{"no position", 0, lanereader.Placement{Unjudged: lanereader.KindNoPosition}, lanereader.Placement{Unjudged: lanereader.KindNoPosition}, lanereader.Placement{Unjudged: lanereader.KindNoPosition}, mainIDs, nil},
		{"ids without the anchor cannot read not mined", lanetest.UnminedPos, lanereader.Placement{}, lanereader.Placement{Unjudged: lanereader.KindNotLoaded}, lanereader.Placement{}, recentIDs, nil},
		{"ids with an unloaded block above the anchor cannot read not mined", lanetest.UnminedPos, lanereader.Placement{}, lanereader.Placement{Unjudged: lanereader.KindNotLoaded}, lanereader.Placement{}, withUnloaded, nil},
		{"ids with an unloaded block above the anchor still read a row", lanetest.RowPos, lanereader.Placement{Mined: true, BlockID: lanetest.RowHeight, Height: lanetest.RowHeight},
			lanereader.Placement{Mined: true, BlockID: lanetest.RowHeight, Height: lanetest.RowHeight}, lanereader.Placement{Mined: true, BlockID: lanetest.RowHeight, Height: lanetest.RowHeight}, withUnloaded, []uint32{lanetest.RowHeight}},
		{"ids with an unloaded ancestor below the anchor read not mined", lanetest.UnminedPos, lanereader.Placement{}, lanereader.Placement{}, lanereader.Placement{}, withGenesis, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.onMain, r.PlaceOnMain(tt.pos))
			require.Equal(t, tt.onIDs, r.PlaceOnIDs(tt.ids, tt.pos))
			require.Equal(t, tt.onFork, r.PlaceOnChain(context.Background(), lanetest.Hash(lanetest.ForkBlock), tt.pos))

			taken, unjudged := r.BlocksTaking(tt.pos)
			if tt.pos == 0 {
				require.Equal(t, lanereader.KindNoPosition, unjudged)
			} else {
				require.Empty(t, unjudged)
				require.ElementsMatch(t, tt.takenBy, taken)
			}
		})
	}

	places := r.PlaceAllOnChain(context.Background(), lanetest.Hash(lanetest.Tip), []uint64{lanetest.RowPos, lanetest.UnminedPos, lanetest.ForkPos})
	require.Equal(t, []lanereader.Placement{{Mined: true, BlockID: lanetest.RowHeight, Height: lanetest.RowHeight}, {}, {}}, places)

	require.Equal(t, lanereader.Placement{Mined: true, BlockID: lanetest.RowHeight, Height: lanetest.RowHeight}, r.PlaceOnMain(lane.CoinbasePosition(lanetest.RowHeight)))
}

// A main-chain block whose rows are not in yet sets Rowless on a "not mined" answer; a nil reader is
// not ready.
func TestPlacementRowlessAndNotReady(t *testing.T) {
	r := lanetest.Install(t, lanetest.Options{RowlessTip: true})

	require.Equal(t, lanereader.Placement{Rowless: true}, r.PlaceOnMain(lanetest.UnminedPos))
	require.Equal(t, lanereader.Placement{Mined: true, BlockID: lanetest.RowHeight, Height: lanetest.RowHeight}, r.PlaceOnMain(lanetest.RowPos))

	taken, unjudged := r.BlocksTaking(lanetest.RowPos)
	require.Empty(t, unjudged, "a block without rows is not listed, as a block list does not list it before its mined write")
	require.Equal(t, []uint32{lanetest.RowHeight}, taken)

	var none *lanereader.Reader

	require.Equal(t, lanereader.Placement{Unjudged: lanereader.KindNotReady}, none.PlaceOnMain(lanetest.RowPos))
	require.Equal(t, lanereader.Placement{Unjudged: lanereader.KindNotReady}, none.PlaceOnIDs(map[uint32]bool{1: true}, lanetest.RowPos))
	require.Equal(t, lanereader.Placement{Unjudged: lanereader.KindNotReady}, none.PlaceOnChain(context.Background(), lanetest.Hash(1), lanetest.RowPos))

	_, unjudged = none.BlocksTaking(lanetest.RowPos)
	require.Equal(t, lanereader.KindNotReady, unjudged)
}
