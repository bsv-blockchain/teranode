package lanereader

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// boundedRowsSource bounds the store's rows-ending-above read by block height, as the service
// call does, and drops rows whose block is no longer stored.
type boundedRowsSource struct{ blockchainstore.Store }

func (s boundedRowsSource) LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error) {
	rows, err := s.Store.LaneMapRowsEndingAbove(ctx, laneNum, above)
	if err != nil {
		return nil, err
	}

	var out []lane.BlockMapRow

	for _, r := range rows {
		blk, err := s.GetBlockByID(ctx, uint64(r.BlockID))
		if err != nil {
			continue
		}

		if blk.Height <= maxHeight {
			out = append(out, r)
		}
	}

	return out, nil
}

// floorChain is a chain of mined blocks for floor tests.
type floorChain struct {
	*chain
	src FloorSource
}

func newFloorChain(t *testing.T, store blockchainstore.Store) *floorChain {
	return &floorChain{chain: newChain(t, store), src: boundedRowsSource{store}}
}

// mined stores a block on parent with rows and finishes its mined step.
func (c *floorChain) mined(parent *stored, rows ...[]lane.MapRow) *stored {
	c.t.Helper()

	b := c.add(parent, rows...)
	require.NoError(c.t, c.store.SetBlockMinedSet(context.Background(), &b.hash, nil))

	return b
}

// minedLine stores n mined blocks without rows on parent and returns the last.
func (c *floorChain) minedLine(parent *stored, n int) *stored {
	for range n {
		parent = c.mined(parent)
	}

	return parent
}

// compute computes the floors at anchor and returns them by lane.
func (c *floorChain) compute(anchor *stored) map[uint8]ComputedFloor {
	c.t.Helper()

	got, err := ComputeFloors(context.Background(), c.src, anchor.hash)
	require.NoError(c.t, err)

	out := map[uint8]ComputedFloor{}
	for _, f := range got {
		require.NoError(c.t, f.Err)
		out[f.Lane] = f
	}

	return out
}

// write stores the changed floors at anchor.
func (c *floorChain) write(anchor *stored, floors map[uint8]ComputedFloor) {
	c.t.Helper()

	var changed []lane.Floor

	for _, f := range floors {
		if f.Changed {
			changed = append(changed, f.Floor)
		}
	}

	require.NoError(c.t, c.store.InsertLaneFloors(context.Background(), anchor.id, changed))
}

func listed(t *testing.T, f lane.Floor) []uint64 {
	t.Helper()

	bm, err := f.Check()
	require.NoError(t, err)

	if bm == nil {
		return nil
	}

	return bm.ToArray()
}

func span(first, last uint64) []uint64 {
	out := make([]uint64, 0, last-first+1)
	for p := first; p <= last; p++ {
		out = append(out, p)
	}

	return out
}

// noFloors is a source with no stored floors, so the calculator folds every row from position 1.
type noFloors struct{ FloorSource }

func (noFloors) LaneFloors(context.Context, uint32) ([]lane.StoredFloor, error) { return nil, nil }

var _ FloorSource = boundedRowsSource{}

// A transaction mined late below the floor leaves the list once its block is folded; a conflict
// loser, which no main-chain row takes, stays listed. The fold from no floor gives the same floor.
func TestComputeFloorsListsWhatNoSettledRowTook(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newFloorChain(t, store)

		// Lane 7: 600 is a stuck transaction, 750 a conflict loser.
		b1 := c.mined(nil, takes(t, 7, append(append(span(1, 599), span(601, 749)...), span(751, 1_000)...)...))
		a1 := c.minedLine(b1, 3)

		first := c.compute(a1)
		require.Equal(t, uint64(1_001), first[7].Position)
		require.Equal(t, []uint64{600, 750}, listed(t, first[7].Floor))
		require.Nil(t, first[7].Prev)
		require.True(t, first[7].Changed)
		c.write(a1, first)

		b2 := c.mined(a1, takes(t, 7, append([]uint64{600}, span(1_001, 1_200)...)...))
		a2 := c.minedLine(b2, 2)

		second := c.compute(a2)
		require.Equal(t, uint64(1_201), second[7].Position)
		require.Equal(t, []uint64{750}, listed(t, second[7].Floor))
		require.Equal(t, a1.id, second[7].Prev.AnchorBlockID)
		require.True(t, second[7].Changed)

		fromNothing, err := ComputeFloors(context.Background(), noFloors{c.src}, a2.hash)
		require.NoError(t, err)
		require.Len(t, fromNothing, 1)

		same, err := lane.SameFloor(second[7].Floor, fromNothing[0].Floor)
		require.NoError(t, err)
		require.True(t, same)

		// A second run at one anchor computes the same floor, and the store takes it again.
		c.write(a2, second)
		again := c.compute(a2)
		require.Equal(t, second[7].Floor, again[7].Floor)
		require.Equal(t, a1.id, again[7].Prev.AnchorBlockID)
		c.write(a2, again)

		// With nothing new, the next anchor's floor is unchanged.
		a3 := c.minedLine(a2, 2)
		require.False(t, c.compute(a3)[7].Changed)
	})
}

// A floor reads no lease data: a clean close's untaken tail, granted again to the next lease, is
// never passed, and a lapsed lease's untaken grant is one listed run.
func TestComputeFloorsNeverPassesAHandedOverTail(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newFloorChain(t, store)

		// Lane 12: lease L-41 took 1 to 1,433 of a grant to 1,500 and closed clean with a
		// handover. Lane 9: a lease took 1 to 100 of a grant to 500 and lapsed.
		b1 := c.mined(nil, takes(t, 12, span(1, 1_433)...), takes(t, 9, span(1, 100)...))
		a1 := c.minedLine(b1, 2)

		first := c.compute(a1)
		require.Equal(t, uint64(1_434), first[12].Position)
		require.Nil(t, listed(t, first[12].Floor))
		require.Equal(t, uint64(101), first[9].Position)
		c.write(a1, first)

		// L-42 is granted 1,434 onwards: 1,434 to 1,440 are its unmined records. Lane 9's next
		// lease starts above the lapsed grant, at 501.
		b2 := c.mined(a1, takes(t, 12, span(1_441, 1_600)...), takes(t, 9, span(501, 600)...))
		a2 := c.minedLine(b2, 2)

		second := c.compute(a2)
		require.Equal(t, uint64(1_601), second[12].Position)
		require.Equal(t, span(1_434, 1_440), listed(t, second[12].Floor))
		require.Equal(t, uint64(601), second[9].Position)
		require.Equal(t, span(101, 500), listed(t, second[9].Floor))
	})
}

// Rows of a fork block and of a block the rewind tool deleted are not on the anchor's chain, so
// they settle nothing, and a floor anchored on a fork is not used.
func TestComputeFloorsUsesOnlyTheAnchorsChain(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newFloorChain(t, store)
		ctx := context.Background()

		b1 := c.mined(nil, takes(t, 7, span(1, 1_000)...))
		b2 := c.mined(b1, takes(t, 7, span(1_201, 1_300)...))
		fork := c.mined(nil, takes(t, 7, span(1_001, 1_100)...))
		deleted := c.mined(fork, takes(t, 7, span(1_101, 1_200)...))
		require.NoError(t, store.DeleteBlock(ctx, &deleted.hash))

		// A floor on the fork that claims everything below 5,000 settled.
		require.NoError(t, store.InsertLaneFloors(ctx, fork.id, []lane.Floor{{Lane: 7, Position: 5_000}}))

		a := c.minedLine(b2, 2)

		got := c.compute(a)
		require.Nil(t, got[7].Prev)
		require.Equal(t, uint64(1_301), got[7].Position)
		require.Equal(t, span(1_001, 1_200), listed(t, got[7].Floor))
	})
}

// alwaysAncestor says every block is an ancestor, as a stale main-chain flag can.
type alwaysAncestor struct{ FloorSource }

func (alwaysAncestor) CheckBlockIsAncestorOfBlock(context.Context, []uint32, *chainhash.Hash) (bool, error) {
	return true, nil
}

// The walk, not the store's ancestor check, decides which floor is valid: a fork floor the store
// calls an ancestor fails the call rather than settle the fork's positions.
func TestComputeFloorsFailsOnAForkFloorTheStoreCallsAnAncestor(t *testing.T) {
	c := newFloorChain(t, newStore(t, "sqlite"))
	ctx := context.Background()

	b1 := c.mined(nil, takes(t, 7, span(1, 1_000)...))
	fork := c.mined(nil, takes(t, 7, span(1_001, 1_100)...))
	require.NoError(t, c.store.InsertLaneFloors(ctx, fork.id, []lane.Floor{{Lane: 7, Position: 5_000}}))

	a := c.minedLine(b1, 2)

	_, err := ComputeFloors(ctx, alwaysAncestor{c.src}, a.hash)
	require.ErrorContains(t, err, "is not on floor anchor")
}

// A floor that passes rows of blocks at or below its anchor, such as one from a conversion, gets
// those rows folded; a fork block's row ending above it does not.
func TestComputeFloorsFoldsOlderRowsEndingAboveTheFloor(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newFloorChain(t, store)
		ctx := context.Background()

		b1 := c.mined(nil, takes(t, 7, span(1, 1_000)...))
		c.mined(nil, takes(t, 7, span(2_001, 2_100)...))
		a1 := c.minedLine(b1, 2)
		require.NoError(t, store.InsertLaneFloors(ctx, a1.id, []lane.Floor{{Lane: 7, Position: 501}}))

		a2 := c.minedLine(a1, 2)

		got := c.compute(a2)
		require.Equal(t, a1.id, got[7].Prev.AnchorBlockID)
		require.Equal(t, uint64(1_001), got[7].Position)
		require.Nil(t, listed(t, got[7].Floor))
	})
}

// A lane with no valid floor, met in the walk, is folded over the whole chain, below the other
// lanes' anchors too.
func TestComputeFloorsWalksToGenesisForALaneWithNoFloor(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newFloorChain(t, store)

		b1 := c.mined(nil, takes(t, 7, span(1, 100)...))
		b2 := c.mined(b1, takes(t, 9, span(1, 50)...))
		a1 := c.minedLine(b2, 2)
		c.write(a1, map[uint8]ComputedFloor{7: c.compute(a1)[7]})

		b3 := c.mined(a1, takes(t, 9, span(51, 80)...), takes(t, 7, span(101, 200)...))
		a2 := c.minedLine(b3, 2)

		got := c.compute(a2)
		require.Equal(t, a1.id, got[7].Prev.AnchorBlockID)
		require.Equal(t, uint64(201), got[7].Position)
		require.Nil(t, got[9].Prev)
		require.Equal(t, uint64(81), got[9].Position)
		require.Nil(t, listed(t, got[9].Floor))
	})
}

// A block above the valid floor's anchor whose mined step has not finished may still get rows, so
// no floor is made; one below every anchor the walk does not reach does not matter.
func TestComputeFloorsRefusesABlockWithItsMinedStepUnfinished(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newFloorChain(t, store)

		unfinishedBelow := c.add(nil)
		b1 := c.mined(unfinishedBelow, takes(t, 7, span(1, 100)...))
		a1 := c.minedLine(b1, 2)

		_, err := ComputeFloors(context.Background(), c.src, a1.hash)
		require.ErrorContains(t, err, "has not finished its mined step")

		require.NoError(t, store.SetBlockMinedSet(context.Background(), &unfinishedBelow.hash, nil))
		c.write(a1, c.compute(a1))

		unfinished := c.add(a1, takes(t, 7, span(101, 200)...))
		a2 := c.minedLine(unfinished, 2)

		_, err = ComputeFloors(context.Background(), c.src, a2.hash)
		require.ErrorContains(t, err, "has not finished its mined step")

		require.NoError(t, store.SetBlockMinedSet(context.Background(), &unfinished.hash, nil))
		require.Equal(t, uint64(201), c.compute(a2)[7].Position)
	})
}

func TestFloorAnchorIsTheSettleDepthBelowTheTip(t *testing.T) {
	c := newFloorChain(t, newStore(t, "sqlite"))
	ctx := context.Background()

	tip := c.minedLine(nil, 12)

	anchor, ok, err := FloorAnchor(ctx, c.src, tip.hash, 10)
	require.NoError(t, err)
	require.True(t, ok)

	_, meta, err := c.store.GetBlockHeader(ctx, &anchor)
	require.NoError(t, err)
	require.Equal(t, uint32(2), meta.Height)

	_, ok, err = FloorAnchor(ctx, c.src, tip.hash, 13)
	require.NoError(t, err)
	require.False(t, ok)

	_, ok, err = FloorAnchor(ctx, c.src, chainhash.Hash{}, 10)
	require.Error(t, err)
	require.False(t, ok)
}
