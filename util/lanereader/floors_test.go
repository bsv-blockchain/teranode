package lanereader

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// The floor calculator reads the blockchain client or the blockchain store, and through them no
// lease, hand-out, close or restore-gap data.
var (
	_ FloorSource = blockchain.ClientI(nil)
	_ FloorSource = blockchainstore.Store(nil)
)

// An empty floor is no floor: a normal run walks down to none, hides no floor on the anchor's chain
// behind a fork's empty one, and does not go to genesis.
func TestComputeFloorsPassesOverEmptyFloors(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		blocks := []*stored{nil}

		var tip *stored

		for h := uint64(1); h <= 20; h++ {
			tip = c.mined(tip, takes(t, 7, h))
			blocks = append(blocks, tip)
		}

		writeEraSet(t, store, blocks[3])
		writeFloors(t, store, blocks[15], computeFloors(t, store, blocks[15]))

		// A fork block above that floor has an empty one for lane 7.
		require.NoError(t, store.InsertLaneFloors(context.Background(), c.mined(blocks[16]).id, 0, []lane.Floor{lane.EmptyFloor(7)}))

		// Lane 9 is used on a fork alone, which has its floor.
		fork := blocks[10]
		for p := uint64(1); p <= 3; p++ {
			fork = c.mined(fork, takes(t, 9, p))
		}

		require.NoError(t, store.InsertLaneFloors(context.Background(), fork.id, 0, []lane.Floor{computeFloors(t, store, fork)[9].Floor}))

		source := &countingRowReads{FloorSource: store, read: map[uint32]bool{}}
		got, err := ComputeFloors(context.Background(), source, tip.hash, false)
		require.NoError(t, err)

		require.Len(t, got, 1)
		require.Equal(t, uint8(7), got[0].Lane)
		require.NotNil(t, got[0].Prev)
		require.Equal(t, blocks[15].id, got[0].Prev.AnchorBlockID)
		require.True(t, source.read[blocks[18].id])
		require.False(t, source.read[blocks[5].id], "no walk down to the empty floors")
	})
}

// computeFloors computes the floors at anchor from the store and returns them by lane.
func computeFloors(t *testing.T, src FloorSource, anchor *stored) map[uint8]ComputedFloor {
	t.Helper()

	got, err := ComputeFloors(context.Background(), src, anchor.hash, true)
	require.NoError(t, err)

	out := map[uint8]ComputedFloor{}
	for _, f := range got {
		require.NoError(t, f.Err)
		out[f.Lane] = f
	}

	return out
}

// writeFloors stores the changed floors at anchor.
func writeFloors(t *testing.T, store blockchainstore.Store, anchor *stored, floors map[uint8]ComputedFloor) {
	t.Helper()

	var changed []lane.Floor

	for _, f := range floors {
		if f.Changed {
			changed = append(changed, f.Floor)
		}
	}

	require.NoError(t, store.InsertLaneFloors(context.Background(), anchor.id, 0, changed))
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

func (noFloors) LaneFloorAnchors(context.Context, uint32) ([]lane.FloorAnchor, error) {
	return nil, nil
}

func (noFloors) NewestLaneFloors(context.Context, uint32) ([]lane.StoredFloor, error) {
	return nil, nil
}

// headerCounts records how many headers each GetBlockHeaders call asks for.
type headerCounts struct {
	FloorSource
	asked *[]uint64
}

func (s headerCounts) GetBlockHeaders(ctx context.Context, blockHash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	*s.asked = append(*s.asked, n)

	return s.FloorSource.GetBlockHeaders(ctx, blockHash, n)
}

// goneFloors lists the stored anchors but finds no floor at any of them, as when each anchor block
// is deleted between the listing and the read. Only a lane whose newest floor is a fork's is read so.
type goneFloors struct{ FloorSource }

func (goneFloors) LaneFloor(context.Context, uint8, uint32) (*lane.StoredFloor, error) {
	return nil, nil
}

// goneLane finds no floor for one lane where it lists one, and reads the others' as stored.
type goneLane struct {
	FloorSource
	lane uint8
}

func (s goneLane) LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error) {
	if laneNum == s.lane {
		return nil, nil
	}

	return s.FloorSource.LaneFloor(ctx, laneNum, anchorBlockID)
}

// A lane whose floor is gone is rebuilt from the whole chain, even when another lane keeps its floor
// and the gone lane has no rows above that floor's anchor.
func TestComputeFloorsRebuildsALaneWhoseFloorIsGone(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.mined(nil, takes(t, 7, span(1, 1_000)...), takes(t, 9, span(1, 50)...))
		a1 := c.minedLine(b1, 3)
		writeFloors(t, c.store, a1, computeFloors(t, c.store, a1))

		a2 := c.minedLine(c.mined(a1, takes(t, 7, span(1_001, 1_200)...)), 2)

		// Newer fork floors send lanes 9 and 11 to the listing, where their own floors are gone.
		fork := c.mined(a1)
		require.NoError(t, store.InsertLaneFloors(context.Background(), fork.id, 0, []lane.Floor{{Lane: 9, Position: 1}, {Lane: 11, Position: 1}}))

		got := computeFloors(t, goneLane{FloorSource: c.store, lane: 9}, a2)
		require.Equal(t, a1.id, got[7].Prev.AnchorBlockID)
		require.Equal(t, uint64(1_201), got[7].Position)
		require.Nil(t, got[9].Prev)
		require.Equal(t, uint64(51), got[9].Position)
		require.Nil(t, listed(t, got[9].Floor))

		// A lane with no rows on the chain still gets a floor when its stored one is gone.
		require.NoError(t, store.InsertLaneFloors(context.Background(), b1.id, 0, []lane.Floor{{Lane: 11, Position: 1}}))

		got = computeFloors(t, goneLane{FloorSource: c.store, lane: 11}, a2)
		require.Nil(t, got[11].Prev)
		require.Equal(t, lane.Floor{Lane: 11, Position: 1}, got[11].Floor)
		require.True(t, got[11].Changed)
	})
}

// A transaction mined late below the floor leaves the list once its block is folded; a conflict
// loser, which no main-chain row takes, stays listed. The fold from no floor gives the same floor.
func TestComputeFloorsListsWhatNoSettledRowTook(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		// Lane 7: 600 is a stuck transaction, 750 a conflict loser.
		b1 := c.mined(nil, takes(t, 7, append(append(span(1, 599), span(601, 749)...), span(751, 1_000)...)...))
		a1 := c.minedLine(b1, 3)

		first := computeFloors(t, c.store, a1)
		require.Equal(t, uint64(1_001), first[7].Position)
		require.Equal(t, []uint64{600, 750}, listed(t, first[7].Floor))
		require.Nil(t, first[7].Prev)
		require.True(t, first[7].Changed)
		writeFloors(t, c.store, a1, first)

		b2 := c.mined(a1, takes(t, 7, append([]uint64{600}, span(1_001, 1_200)...)...))
		a2 := c.minedLine(b2, 2)

		second := computeFloors(t, c.store, a2)
		require.Equal(t, uint64(1_201), second[7].Position)
		require.Equal(t, []uint64{750}, listed(t, second[7].Floor))
		require.Equal(t, a1.id, second[7].Prev.AnchorBlockID)
		require.True(t, second[7].Changed)

		fromNothing, err := ComputeFloors(context.Background(), noFloors{c.store}, a2.hash, true)
		require.NoError(t, err)
		require.Len(t, fromNothing, 1)

		same, err := lane.SameFloor(second[7].Floor, fromNothing[0].Floor)
		require.NoError(t, err)
		require.True(t, same)

		// A floor gone between listing the anchors and reading it leaves the lane with none. A newer
		// fork floor sends lane 7 to the listing; with its floor read, the fork floor is passed over.
		fork := c.mined(a1)
		require.NoError(t, store.InsertLaneFloors(context.Background(), fork.id, 0, []lane.Floor{{Lane: 7, Position: 1}}))

		passed := computeFloors(t, c.store, a2)
		require.Equal(t, second[7].Floor, passed[7].Floor)
		require.Equal(t, a1.id, passed[7].Prev.AnchorBlockID)

		gone, err := ComputeFloors(context.Background(), goneFloors{c.store}, a2.hash, true)
		require.NoError(t, err)
		require.Len(t, gone, 1)
		require.Nil(t, gone[0].Prev)
		require.Equal(t, fromNothing[0].Floor, gone[0].Floor)

		// A second run at one anchor computes the same floor, and the store takes it again.
		writeFloors(t, c.store, a2, second)
		again := computeFloors(t, c.store, a2)
		require.Equal(t, second[7].Floor, again[7].Floor)
		require.Equal(t, a1.id, again[7].Prev.AnchorBlockID)
		writeFloors(t, c.store, a2, again)

		// With nothing new, the next anchor's floor is unchanged, and the walk asks only for the two
		// headers above the floor's anchor and the anchor's own, which proves it is on the chain.
		a3 := c.minedLine(a2, 2)
		var asked []uint64
		require.False(t, computeFloors(t, headerCounts{FloorSource: c.store, asked: &asked}, a3)[7].Changed)
		require.Equal(t, []uint64{3}, asked)
	})
}

// A lane whose row is too far above its floor to list gets an error and no floor; the other lanes
// still get theirs.
func TestComputeFloorsRefusesOneLaneAlone(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		far := uint64(lane.MaxFloorListedBytes/8)<<16 + 1
		a := c.minedLine(c.mined(nil, takes(t, 7, span(1, 10)...), takes(t, 9, far)), 2)

		got, err := ComputeFloors(context.Background(), store, a.hash, true)
		require.NoError(t, err)
		require.Len(t, got, 2)
		require.NoError(t, got[0].Err)
		require.Equal(t, uint64(11), got[0].Position)
		require.Equal(t, uint8(9), got[1].Lane)
		require.ErrorContains(t, got[1].Err, "too far above it")
		require.Zero(t, got[1].Position)
	})
}

// A floor reads no lease data: a clean close's untaken tail, granted again to the next lease, is
// never passed, and a lapsed lease's untaken grant is one listed run.
func TestComputeFloorsNeverPassesAHandedOverTail(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		// Lane 12: lease L-41 took 1 to 1,433 of a grant to 1,500 and closed clean with a
		// handover. Lane 9: a lease took 1 to 100 of a grant to 500 and lapsed.
		b1 := c.mined(nil, takes(t, 12, span(1, 1_433)...), takes(t, 9, span(1, 100)...))
		a1 := c.minedLine(b1, 2)

		first := computeFloors(t, c.store, a1)
		require.Equal(t, uint64(1_434), first[12].Position)
		require.Nil(t, listed(t, first[12].Floor))
		require.Equal(t, uint64(101), first[9].Position)
		writeFloors(t, c.store, a1, first)

		// L-42 is granted 1,434 onwards: 1,434 to 1,440 are its unmined records. Lane 9's next
		// lease starts above the lapsed grant, at 501.
		b2 := c.mined(a1, takes(t, 12, span(1_441, 1_600)...), takes(t, 9, span(501, 600)...))
		a2 := c.minedLine(b2, 2)

		second := computeFloors(t, c.store, a2)
		require.Equal(t, uint64(1_601), second[12].Position)
		require.Equal(t, span(1_434, 1_440), listed(t, second[12].Floor))
		require.Equal(t, uint64(601), second[9].Position)
		require.Equal(t, span(101, 500), listed(t, second[9].Floor))
	})
}

// Rows of a fork block and of a block the rewind tool deleted are not on the anchor's chain, so
// they settle nothing, and a floor anchored on a fork is not used: lane 7 is rebuilt from genesis
// even though lane 9's floor would stop the walk above its rows.
func TestComputeFloorsUsesOnlyTheAnchorsChain(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)
		ctx := context.Background()

		b1 := c.mined(nil, takes(t, 7, span(1, 1_000)...))
		b2 := c.mined(b1, takes(t, 7, span(1_201, 1_300)...))
		fork := c.mined(nil, takes(t, 7, span(1_001, 1_100)...))
		deleted := c.mined(fork, takes(t, 7, span(1_101, 1_200)...))
		require.NoError(t, store.DeleteBlock(ctx, &deleted.hash))

		// A floor on the fork that claims everything below 5,000 settled.
		require.NoError(t, store.InsertLaneFloors(ctx, fork.id, 0, []lane.Floor{{Lane: 7, Position: 5_000}}))

		above := c.mined(b2)
		require.NoError(t, store.InsertLaneFloors(ctx, above.id, 0, []lane.Floor{{Lane: 9, Position: 1}}))
		a := c.mined(above)

		got := computeFloors(t, c.store, a)
		require.Equal(t, above.id, got[9].Prev.AnchorBlockID)
		require.Nil(t, got[7].Prev)
		require.Equal(t, uint64(1_301), got[7].Position)
		require.Equal(t, span(1_001, 1_200), listed(t, got[7].Floor))

		// An invalid anchor makes no floor.
		_, err := store.InvalidateBlock(ctx, &a.hash)
		require.NoError(t, err)

		_, err = ComputeFloors(ctx, c.store, a.hash, true)
		require.ErrorContains(t, err, "is invalid")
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
	c := newChain(t, newStore(t, "sqlite"))
	ctx := context.Background()

	b1 := c.mined(nil, takes(t, 7, span(1, 1_000)...))
	fork := c.mined(nil, takes(t, 7, span(1_001, 1_100)...))
	require.NoError(t, c.store.InsertLaneFloors(ctx, fork.id, 0, []lane.Floor{{Lane: 7, Position: 5_000}}))

	a := c.minedLine(b1, 2)

	_, err := ComputeFloors(ctx, alwaysAncestor{c.store}, a.hash, true)
	require.ErrorContains(t, err, "is not on floor anchor")
}

// A floor that passes rows of blocks at or below its anchor, such as one from a conversion, gets
// those rows folded; a fork block's row ending above it does not.
func TestComputeFloorsFoldsOlderRowsEndingAboveTheFloor(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)
		ctx := context.Background()

		b1 := c.mined(nil, takes(t, 7, span(1, 1_000)...))
		c.mined(nil, takes(t, 7, span(2_001, 2_100)...))
		a1 := c.minedLine(b1, 2)
		require.NoError(t, store.InsertLaneFloors(ctx, a1.id, 0, []lane.Floor{{Lane: 7, Position: 501}}))

		a2 := c.minedLine(a1, 2)

		got := computeFloors(t, c.store, a2)
		require.Equal(t, a1.id, got[7].Prev.AnchorBlockID)
		require.Equal(t, uint64(1_001), got[7].Position)
		require.Nil(t, listed(t, got[7].Floor))
	})
}

// A stored floor stands for every row of a block at or below its anchor that ends at or below it:
// those are not read again, even where such a floor lists a position one of them took.
func TestComputeFloorsTakesAStoredFloorAsHoldingItsAnchorsRows(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)
		ctx := context.Background()

		a1 := c.mined(c.mined(nil, takes(t, 7, span(1, 1_000)...)), takes(t, 7, 2_000))

		listedAt2000 := roaring64.New()
		listedAt2000.Add(2_000)
		enc, err := lane.EncodeListed(listedAt2000)
		require.NoError(t, err)
		require.NoError(t, store.InsertLaneFloors(ctx, a1.id, 0, []lane.Floor{{Lane: 7, Position: 3_000, Listed: enc}}))

		a2 := c.minedLine(a1, 2)

		got := computeFloors(t, c.store, a2)
		require.Equal(t, uint64(3_000), got[7].Position)
		require.Equal(t, []uint64{2_000}, listed(t, got[7].Floor))
		require.False(t, got[7].Changed)
	})
}

// A lane with no valid floor, met in the walk, is folded over the whole chain, below the other
// lanes' anchors too.
func TestComputeFloorsWalksToGenesisForALaneWithNoFloor(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.mined(nil, takes(t, 7, span(1, 100)...))
		b2 := c.mined(b1, takes(t, 9, span(1, 50)...))
		a1 := c.minedLine(b2, 2)
		writeFloors(t, c.store, a1, map[uint8]ComputedFloor{7: computeFloors(t, c.store, a1)[7]})

		b3 := c.mined(a1, takes(t, 9, span(51, 80)...), takes(t, 7, span(101, 200)...))
		a2 := c.minedLine(b3, 2)

		got := computeFloors(t, c.store, a2)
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
		c := newChain(t, store)

		unfinishedBelow := c.add(nil)
		b1 := c.mined(unfinishedBelow, takes(t, 7, span(1, 100)...))
		a1 := c.minedLine(b1, 2)

		_, err := ComputeFloors(context.Background(), c.store, a1.hash, true)
		require.ErrorContains(t, err, "has not finished its mined step")

		require.NoError(t, store.SetBlockMinedSet(context.Background(), &unfinishedBelow.hash, nil))
		writeFloors(t, c.store, a1, computeFloors(t, c.store, a1))

		unfinished := c.add(a1, takes(t, 7, span(101, 200)...))
		a2 := c.minedLine(unfinished, 2)

		_, err = ComputeFloors(context.Background(), c.store, a2.hash, true)
		require.ErrorContains(t, err, "has not finished its mined step")

		require.NoError(t, store.SetBlockMinedSet(context.Background(), &unfinished.hash, nil))
		require.Equal(t, uint64(201), computeFloors(t, c.store, a2)[7].Position)

		for _, tc := range []struct {
			name      string
			mineAgain bool
		}{
			{name: "cleared during row read"},
			{name: "mined again during row read", mineAgain: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				old := c.addCoinbaseOnly(a2)
				anchor := c.mined(old, takes(t, lane.CoinbaseLane, uint64(old.id)+1))
				row := takes(t, lane.CoinbaseLane, uint64(old.id))
				source := &clearOnRowRead{Store: store, clear: old}
				if tc.mineAgain {
					source.mine = row
				}

				got, err := ComputeFloors(ctx, source, anchor.hash, true)
				require.ErrorContains(t, err, "mined step")
				require.Nil(t, got, "a stale row read must not produce a floor to store")

				if !tc.mineAgain {
					require.NoError(t, store.InsertLaneMapRows(ctx, old.id, row))
					require.NoError(t, store.SetBlockMinedSet(ctx, &old.hash, nil))
				}

				floors := computeFloors(t, store, anchor)
				require.NotContains(t, listed(t, floors[lane.CoinbaseLane].Floor), uint64(old.id))
				writeFloors(t, store, anchor, floors)
				next := c.mined(anchor)
				require.NotContains(t, listed(t, computeFloors(t, store, next)[lane.CoinbaseLane].Floor), uint64(old.id))
			})
		}
	})
}

// A mined step run again on a coinbase-only block below stored floors inserts the block's row late.
// The insert deletes the coinbase lane's floors from the block up, so the next calculation folds the
// row from an older floor, or from position 1, and the coinbase position leaves the list.
func TestComputeFloorsFoldsRowsInsertedBelowAStoredFloor(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		ctx := t.Context()
		c := newChain(t, store)

		old := c.addCoinbaseOnly(nil)
		b1 := c.mined(old, takes(t, lane.CoinbaseLane, uint64(old.id)+1))
		a1 := c.minedLine(b1, 2)

		first := computeFloors(t, store, a1)
		require.Contains(t, listed(t, first[lane.CoinbaseLane].Floor), uint64(old.id))
		writeFloors(t, store, a1, first)

		a2 := c.minedLine(a1, 2)
		second := computeFloors(t, store, a2)
		require.Equal(t, a1.id, second[lane.CoinbaseLane].Prev.AnchorBlockID)
		require.Contains(t, listed(t, second[lane.CoinbaseLane].Floor), uint64(old.id))
		require.NoError(t, store.InsertLaneFloors(ctx, a2.id, 0, []lane.Floor{second[lane.CoinbaseLane].Floor}))

		// Old is the settle depth deep when its mined step runs again and inserts its coinbase row.
		tip := c.minedLine(a2, int(testFoldDepth))
		rerunMinedStep(t, store, old, takes(t, lane.CoinbaseLane, uint64(old.id)))

		third := computeFloors(t, store, tip)
		require.Nil(t, third[lane.CoinbaseLane].Prev, "both floors stood above old and are gone")
		require.NotContains(t, listed(t, third[lane.CoinbaseLane].Floor), uint64(old.id))
	})
}

// A lane with rows at or below the anchor and no valid floor is folded from position 1 while other
// lanes keep their floors, and stored, so the next run starts from that floor and not from genesis.
func TestComputeFloorsRebuildsAnUnflooredLaneBesideFlooredOnes(t *testing.T) {
	for _, tc := range []struct {
		name string
		// lateRow deletes lane 9's floors with a late row; otherwise lane 9's only row is a fork's.
		lateRow bool
	}{
		{name: "a late row deleted every floor of the lane", lateRow: true},
		{name: "the lane's only row is on a fork"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engines(t, func(t *testing.T, store blockchainstore.Store) {
				ctx := t.Context()
				c := newChain(t, store)

				rows := [][]lane.MapRow{takes(t, 7, span(1, 10)...)}
				if tc.lateRow {
					rows = append(rows, takes(t, 9, span(1, 5)...))
				}

				if !tc.lateRow {
					// Lane 11's only row is a fork's when the first run, with no floor stored, walks to genesis.
					c.mined(nil, takes(t, 11, 1))
				}

				old := c.mined(c.mined(nil, rows...))
				a1 := c.minedLine(old, 2)
				first := computeFloors(t, store, a1)
				writeAllFloors(t, store, a1, first)

				if !tc.lateRow {
					require.NotContains(t, first, uint8(11), "a lane whose only row is a fork's gets no floor")
					c.mined(nil, takes(t, 9, 1))
				}

				tip := c.minedLine(a1, int(testFoldDepth))
				if tc.lateRow {
					rerunMinedStep(t, store, old, takes(t, 9, 6))
				}

				floors, err := store.NewestLaneFloors(ctx, tip.height)
				require.NoError(t, err)

				for _, f := range floors {
					require.NotEqual(t, uint8(9), f.Lane, "lane 9 has no floor")
				}

				got := computeFloors(t, store, tip)
				require.Equal(t, a1.id, got[7].Prev.AnchorBlockID)

				if !tc.lateRow {
					require.NotContains(t, got, uint8(9), "a lane whose only row is a fork's gets no floor")
					writeAllFloors(t, store, tip, got)

					// The next run reads only its own block and the floors' anchor: no fork row draws the walk down.
					next := c.mined(tip)
					src := &countingRowReads{FloorSource: store, read: map[uint32]bool{}}
					_, err = ComputeFloors(ctx, src, next.hash, false)
					require.NoError(t, err)
					require.Equal(t, map[uint32]bool{next.id: true, tip.id: true}, src.read)

					return
				}

				require.Nil(t, got[9].Prev)
				require.Equal(t, uint64(7), got[9].Position)
				require.Nil(t, listed(t, got[9].Floor))
				writeAllFloors(t, store, tip, got)

				next := c.mined(tip)
				got = computeFloors(t, store, next)
				require.Equal(t, tip.id, got[9].Prev.AnchorBlockID, "the next run starts from the stored floor")
			})
		})
	}
}

// With no floor stored, a run walks only once a lane has a row at or below the anchor: before that,
// as just after the migration is switched on, it reads no rows, asked about lanes with no floor or not.
func TestComputeFloorsWalksNothingUntilTheFirstRowsAreDeepEnough(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)
		anchor := c.minedLine(nil, 5)
		top := c.mined(anchor, takes(t, 7, 1))

		for _, ask := range []bool{false, true} {
			src := &countingRowReads{FloorSource: store, read: map[uint32]bool{}}
			got, err := ComputeFloors(t.Context(), src, anchor.hash, ask)
			require.NoError(t, err)
			require.Empty(t, got)
			require.Empty(t, src.read)
		}

		got, err := ComputeFloors(t.Context(), store, top.hash, false)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, lane.Floor{Lane: 7, Position: 2}, got[0].Floor)
	})
}

// writeAllFloors stores every computed floor at anchor, as the pruner does on every block.
func writeAllFloors(t *testing.T, store blockchainstore.Store, anchor *stored, floors map[uint8]ComputedFloor) {
	t.Helper()

	all := make([]lane.Floor, 0, len(floors))
	for _, f := range floors {
		all = append(all, f.Floor)
	}

	lateRows, err := store.LaneLateRows(context.Background())
	require.NoError(t, err)

	require.NoError(t, store.InsertLaneFloors(context.Background(), anchor.id, lateRows, all))
}

// rerunMinedStep runs a block's mined step again, as after its mined flag is cleared: the flag
// goes, the rows go in, the flag comes back.
func rerunMinedStep(t *testing.T, store blockchainstore.Store, b *stored, rows []lane.MapRow) {
	t.Helper()

	ctx := t.Context()

	require.NoError(t, store.ClearBlockMinedSet(ctx, &b.hash))
	require.NoError(t, store.InsertLaneMapRows(ctx, b.id, rows))
	require.NoError(t, store.SetBlockMinedSet(ctx, &b.hash, nil))
}

// A floor computed before rows went in late is refused, and the floor computed again settles the
// position. In one case the late insert deletes the floor the calculation read; in the other the
// calculation folded the block before it had rows.
func TestLaneFloorsComputedBeforeLateRowsAreRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		// belowPrev puts the late block at or below the previous floor's anchor, else above it.
		belowPrev bool
	}{
		{name: "late rows below the previous floor's anchor", belowPrev: true},
		{name: "late rows in the walked blocks"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engines(t, func(t *testing.T, store blockchainstore.Store) {
				ctx := t.Context()
				c := newChain(t, store)

				var old, a1 *stored

				if tc.belowPrev {
					old = c.addCoinbaseOnly(nil)
					a1 = c.minedLine(c.mined(old, takes(t, lane.CoinbaseLane, uint64(old.id)+1)), 2)
				} else {
					a1 = c.minedLine(c.mined(nil, takes(t, lane.CoinbaseLane, 1)), 2)
					old = c.addCoinbaseOnly(a1)
				}

				writeFloors(t, store, a1, computeFloors(t, store, a1))

				a2 := c.minedLine(c.mined(old, takes(t, lane.CoinbaseLane, uint64(old.id)+1)), int(testFoldDepth))

				lateRows, err := store.LaneLateRows(ctx)
				require.NoError(t, err)

				stale := computeFloors(t, store, a2)
				require.Contains(t, listed(t, stale[lane.CoinbaseLane].Floor), uint64(old.id))

				// The mined step runs again on old while the floor at a2 is on its way to the store.
				rerunMinedStep(t, store, old, takes(t, lane.CoinbaseLane, uint64(old.id)))

				require.Error(t, store.InsertLaneFloors(ctx, a2.id, lateRows, []lane.Floor{stale[lane.CoinbaseLane].Floor}))

				lateRows, err = store.LaneLateRows(ctx)
				require.NoError(t, err)

				fresh := computeFloors(t, store, a2)
				require.NotContains(t, listed(t, fresh[lane.CoinbaseLane].Floor), uint64(old.id))
				require.NoError(t, store.InsertLaneFloors(ctx, a2.id, lateRows, []lane.Floor{fresh[lane.CoinbaseLane].Floor}))
			})
		})
	}
}

func TestFloorAnchorIsTheSettleDepthBelowTheTip(t *testing.T) {
	c := newChain(t, newStore(t, "sqlite"))
	ctx := context.Background()

	tip := c.minedLine(nil, 12)

	anchor, ok, err := FloorAnchor(ctx, c.store, tip.hash, 10)
	require.NoError(t, err)
	require.True(t, ok)

	_, meta, err := c.store.GetBlockHeader(ctx, &anchor)
	require.NoError(t, err)
	require.Equal(t, uint32(2), meta.Height)

	_, ok, err = FloorAnchor(ctx, c.store, tip.hash, 13)
	require.NoError(t, err)
	require.False(t, ok)

	_, ok, err = FloorAnchor(ctx, c.store, chainhash.Hash{}, 10)
	require.Error(t, err)
	require.False(t, ok)
}

// otherChainHeaders answers a header read from one hash with another chain's headers, as a read
// that raced a reorg could.
type otherChainHeaders struct {
	FloorSource
	from, other chainhash.Hash
}

func (s otherChainHeaders) GetBlockHeaders(ctx context.Context, h *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if *h == s.from {
		h = &s.other
	}

	return s.FloorSource.GetBlockHeaders(ctx, h, n)
}

// Headers that do not link from the requested block fail the call, rather than fold another
// chain's rows under this anchor.
func TestComputeFloorsRefusesHeadersOfAnotherChain(t *testing.T) {
	c := newChain(t, newStore(t, "sqlite"))
	ctx := context.Background()

	tip := c.mined(c.mined(c.mined(nil, takes(t, 7, span(1, 100)...))))
	other := c.mined(c.mined(c.mined(nil, takes(t, 7, span(1, 200)...))))

	_, err := ComputeFloors(ctx, otherChainHeaders{c.store, tip.hash, other.hash}, tip.hash, true)
	require.ErrorContains(t, err, "breaks the walk")

	_, _, err = FloorAnchor(ctx, otherChainHeaders{c.store, tip.hash, other.hash}, tip.hash, 2)
	require.ErrorContains(t, err, "do not form a chain")

	_, _, err = FloorAnchor(ctx, splicedHeaders{c.store, tip.hash, other.hash}, tip.hash, 2)
	require.ErrorContains(t, err, "do not form a chain")
}

// splicedHeaders answers a header read from one hash with that block's header followed by
// another chain's older headers.
type splicedHeaders struct {
	FloorSource
	from, other chainhash.Hash
}

func (s splicedHeaders) GetBlockHeaders(ctx context.Context, h *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	headers, metas, err := s.FloorSource.GetBlockHeaders(ctx, h, n)
	if err != nil || *h != s.from {
		return headers, metas, err
	}

	others, otherMetas, err := s.FloorSource.GetBlockHeaders(ctx, &s.other, n)
	if err != nil {
		return nil, nil, err
	}

	return append(headers[:1], others[1:]...), append(metas[:1], otherMetas[1:]...), nil
}

// countingRowReads records which blocks' rows were read.
type countingRowReads struct {
	FloorSource
	mu   sync.Mutex
	read map[uint32]bool
}

func (s *countingRowReads) LaneMapRows(ctx context.Context, id uint32) ([]lane.MapRow, error) {
	s.mu.Lock()
	s.read[id] = true
	s.mu.Unlock()

	return s.FloorSource.LaneMapRows(ctx, id)
}

// A fork's row ending above a floor walks the chain down only to the fork's height, never to
// genesis, and a fork at the walked heights walks no further.
func TestComputeFloorsWalksDownOnlyToAForkRowsHeight(t *testing.T) {
	engines(t, func(t *testing.T, store blockchainstore.Store) {
		c := newChain(t, store)

		b1 := c.mined(nil, takes(t, 7, span(1, 100)...))
		b2 := c.mined(b1)
		b4 := c.minedLine(b2, 2)
		b5 := c.mined(b4)
		writeFloors(t, store, b5, computeFloors(t, store, b5))

		a := c.minedLine(c.mined(b5, takes(t, 7, span(101, 140)...)), 2)
		c.mined(b4, takes(t, 7, span(150, 160)...))
		c.mined(b1, takes(t, 7, span(170, 180)...))

		src := &countingRowReads{FloorSource: store, read: map[uint32]bool{}}
		got := computeFloors(t, src, a)
		require.Equal(t, b5.id, got[7].Prev.AnchorBlockID)
		require.Equal(t, uint64(141), got[7].Position)
		require.Nil(t, listed(t, got[7].Floor))
		require.True(t, src.read[b2.id])
		require.False(t, src.read[b1.id])
	})
}

// inFlightRows records the most row reads running at once, and the largest sum of their
// estimates, by block ID from weights.
type inFlightRows struct {
	FloorSource
	weights            map[uint32]int64
	mu                 sync.Mutex
	now, max           int
	nowWeight, maxSeen int64
}

func (s *inFlightRows) LaneMapRows(ctx context.Context, id uint32) ([]lane.MapRow, error) {
	s.mu.Lock()
	s.now++
	s.nowWeight += s.weights[id]
	s.max, s.maxSeen = max(s.max, s.now), max(s.maxSeen, s.nowWeight)
	s.mu.Unlock()

	time.Sleep(20 * time.Millisecond)

	s.mu.Lock()
	s.now--
	s.nowWeight -= s.weights[id]
	s.mu.Unlock()

	return s.FloorSource.LaneMapRows(ctx, id)
}

// Row reads run together only while their estimates fit the read budget and the concurrency cap:
// small blocks together, at most floorReadConcurrency of them, blocks over half the budget one at
// a time, and a block at the full budget alone.
func TestComputeFloorsKeepsRowReadsWithinTheBudget(t *testing.T) {
	c := newChain(t, newStore(t, "sqlite"))
	ctx := context.Background()
	weights := map[uint32]int64{}

	var parent *stored
	for i := range 3 * floorReadConcurrency {
		var rows [][]lane.MapRow
		if i == 0 {
			// A row in the first block, so the run with no floor stored walks every block.
			rows = append(rows, takes(t, 7, 1))
		}

		parent = c.mined(parent, rows...)
		weights[parent.id] = rowBytesEstimate(2)
	}

	src := &inFlightRows{FloorSource: c.store, weights: weights}
	_, err := ComputeFloors(ctx, src, parent.hash, true)
	require.NoError(t, err)
	require.Greater(t, src.max, 1)
	require.LessOrEqual(t, src.max, floorReadConcurrency)

	require.Equal(t, int64(floorReadBudget), rowBytesEstimate(floorReadBudget/64))

	for _, tc := range []struct {
		txCount uint64
		overlap bool
	}{
		{txCount: floorReadBudget * 4 / 10 / 64, overlap: true},
		{txCount: floorReadBudget * 6 / 10 / 64},
		{txCount: floorReadBudget / 64},
	} {
		txCount := tc.txCount

		// A floor anchored at the last block keeps the walk to the new blocks and that one.
		require.NoError(t, c.store.InsertLaneFloors(ctx, parent.id, 0, []lane.Floor{{Lane: 7, Position: 2}}))

		for range 4 {
			parent = c.addBlock(parent, txCount)
			require.NoError(t, c.store.SetBlockMinedSet(ctx, &parent.hash, nil))
			weights[parent.id] = rowBytesEstimate(txCount)
		}

		src = &inFlightRows{FloorSource: c.store, weights: weights}
		_, err = ComputeFloors(ctx, src, parent.hash, true)
		require.NoError(t, err)
		require.LessOrEqual(t, src.maxSeen, int64(floorReadBudget), "blocks of %d transactions", txCount)
		require.Equal(t, tc.overlap, src.max > 1, "blocks of %d transactions", txCount)
	}
}
