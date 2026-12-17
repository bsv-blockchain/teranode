package audit

import (
	"testing"

	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// A block takes repair positions from its containment rows when any names it, and otherwise from
// coins stored at it 1,440 or more below the best block; only main-chain blocks and lanes 0 to 253.
func TestRepairs(t *testing.T) {
	// Block 2 is 1,450 deep, block 3 exactly 1,440, block 4 1,439; the tip is block 5. Block 6's
	// mined step has not run. Genesis has ID 0, which a seeded record names too.
	chain := NewChain([]Block{
		{ID: 0, Height: 0, MinedSet: true}, {ID: 2, Height: 10, MinedSet: true}, {ID: 6, Height: 15},
		{ID: 3, Height: 20, MinedSet: true}, {ID: 4, Height: 21, MinedSet: true}, {ID: 5, Height: 1_460, MinedSet: true},
	}, 0)

	type note struct {
		coin    bool
		blockID uint32
		own     uint64
	}

	cases := []struct {
		name  string
		notes []note
		want  map[uint32]map[uint8][]uint64
	}{
		{"a containment row", []note{{blockID: 5, own: lane.Pack(8, 7)}}, map[uint32]map[uint8][]uint64{5: {8: {7}}}},
		{"a containment row off the main chain", []note{{blockID: 99, own: lane.Pack(8, 7)}}, nil},
		{"reserved lanes and no position add nothing", []note{
			{blockID: 5, own: lane.CoinbasePosition(5)}, {blockID: 5, own: lane.Pack(lane.BackfillLane, 9)}, {blockID: 5, own: lane.None},
		}, nil},
		{"a deep coin", []note{{coin: true, blockID: 2, own: lane.Pack(8, 3)}, {coin: true, blockID: 3, own: lane.Pack(9, 4)}}, map[uint32]map[uint8][]uint64{2: {8: {3}}, 3: {9: {4}}}},
		{"a coin less than 1,440 deep", []note{{coin: true, blockID: 4, own: lane.Pack(8, 3)}}, nil},
		{"a coin's reserved lane", []note{{coin: true, blockID: 2, own: lane.CoinbasePosition(2)}}, nil},
		{"a seeded coin or record, at block ID 0", []note{{coin: true, blockID: 0, own: lane.Pack(8, 3)}, {blockID: 0, own: lane.Pack(8, 4)}}, nil},
		{"a block whose mined step has not run", []note{{coin: true, blockID: 6, own: lane.Pack(8, 3)}, {blockID: 6, own: lane.Pack(8, 4)}}, nil},
		{"containment rows win, even holding no position", []note{
			{coin: true, blockID: 2, own: lane.Pack(8, 3)}, {blockID: 2, own: lane.None},
			{coin: true, blockID: 3, own: lane.Pack(8, 4)}, {blockID: 3, own: lane.Pack(8, 5)},
		}, map[uint32]map[uint8][]uint64{3: {8: {5}}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tally := NewTally(chain)

			for _, n := range tc.notes {
				if n.coin {
					tally.RepairFromCoin(n.blockID, n.own)
				} else {
					tally.RepairFromRecord(n.blockID, n.own)
				}
			}

			got := map[uint32]map[uint8][]uint64{}
			for id, lanes := range tally.Repairs() {
				got[id] = map[uint8][]uint64{}
				for l, bm := range lanes {
					got[id][l] = bm.ToArray()
				}
			}

			if tc.want == nil {
				tc.want = map[uint32]map[uint8][]uint64{}
			}

			require.Equal(t, tc.want, got)
		})
	}

	require.Empty(t, NewTally(chain).Repairs(), "nothing noted")
}
