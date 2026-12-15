package lane

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConversionSegmentCheck(t *testing.T) {
	require.NoError(t, ConversionSegment{ID: 1, First: 2, PrefixLast: 10, Last: 12}.Check())
	require.NoError(t, ConversionSegment{ID: 1, First: 2, PrefixLast: 1, Last: 5}.Check(), "empty prefix")
	require.NoError(t, ConversionSegment{ID: 1, First: 2, PrefixLast: 5, Last: 5}.Check(), "empty suffix")
	require.NoError(t, ConversionSegment{ID: 1, First: 2, PrefixLast: 1, Last: 1}.Check(), "assigns no position")
	require.NoError(t, ConversionSegment{ID: 2, First: 9, PrefixLast: 8, Last: 8}.Check(), "assigns no position, above an earlier segment")

	require.Error(t, ConversionSegment{ID: 0, First: 2, PrefixLast: 5, Last: 5}.Check())
	require.Error(t, ConversionSegment{ID: 1, First: BackfillSlotSentinel, PrefixLast: 5, Last: 5}.Check(), "position 1 is the slot sentinel")
	require.Error(t, ConversionSegment{ID: 1, First: 2, PrefixLast: 6, Last: 5}.Check())
	require.Error(t, ConversionSegment{ID: 1, First: 5, PrefixLast: 2, Last: 5}.Check())
	require.Error(t, ConversionSegment{ID: 1, First: 2, PrefixLast: 5, Last: MaxPosition + 1}.Check())
	require.Error(t, ConversionSegment{ID: 1, First: 5, PrefixLast: 4, Last: 3}.Check(), "last two below first")
	require.Error(t, ConversionSegment{ID: 1, First: MaxPosition + 1, PrefixLast: MaxPosition, Last: MaxPosition}.Check(), "an empty segment past the lane")
	require.NoError(t, ConversionSegment{ID: 1, First: MaxPosition, PrefixLast: MaxPosition - 1, Last: MaxPosition - 1}.Check(), "an empty segment at the lane's last position")
	require.Error(t, ConversionSegment{ID: 1, First: 5, PrefixLast: 3, Last: 3}.Check(), "prefix two below first")
}

func TestCheckConversionBlocks(t *testing.T) {
	seg := ConversionSegment{ID: 1, First: 1_000_001, PrefixLast: 1_000_005, Last: 1_000_006}
	good := []ConversionBlock{
		{Seq: 0, BlockID: 7, Height: 700_000, First: 1_000_001, Count: 3},
		{Seq: 1, BlockID: 8, Height: 700_001, First: 1_000_004, Count: 0},
		{Seq: 2, BlockID: 9, Height: 700_002, First: 1_000_004, Count: 2},
	}
	require.NoError(t, CheckConversionBlocks(seg, good))

	mutate := func(f func(b []ConversionBlock) []ConversionBlock) []ConversionBlock {
		c := append([]ConversionBlock(nil), good...)
		return f(c)
	}

	for name, blocks := range map[string][]ConversionBlock{
		"short of the prefix": good[:2],
		"wrong seq":           mutate(func(b []ConversionBlock) []ConversionBlock { b[1].Seq = 5; return b }),
		"height not rising":   mutate(func(b []ConversionBlock) []ConversionBlock { b[2].Height = 700_001; return b }),
		"block twice":         mutate(func(b []ConversionBlock) []ConversionBlock { b[2].BlockID = 7; return b }),
		"gap":                 mutate(func(b []ConversionBlock) []ConversionBlock { b[2].First++; return b }),
		"past the prefix":     mutate(func(b []ConversionBlock) []ConversionBlock { b[2].Count = 3; return b }),
		"count wraps":         {{Seq: 0, BlockID: 1, Height: 1, First: 1_000_001, Count: ^uint64(0)}, {Seq: 1, BlockID: 2, Height: 2, First: 1_000_000, Count: 6}},
	} {
		require.Error(t, CheckConversionBlocks(seg, blocks), name)
	}

	require.NoError(t, CheckConversionBlocks(ConversionSegment{ID: 2, First: 2, PrefixLast: 1, Last: 3}, nil), "no prefix, no blocks")
	require.NoError(t, CheckConversionBlocks(ConversionSegment{ID: 2, First: 2, PrefixLast: 1, Last: 1}, nil), "an empty segment lists no blocks")
	require.Error(t, CheckConversionBlocks(ConversionSegment{ID: 2, First: 2, PrefixLast: 1, Last: 1}, []ConversionBlock{{Seq: 0, BlockID: 7, Height: 70, First: 2, Count: 1}}), "nor a block with positions")
	require.NoError(t, CheckConversionBlocks(ConversionSegment{ID: 2, First: 2, PrefixLast: 1, Last: 1}, []ConversionBlock{{Seq: 0, BlockID: 7, Height: 70, First: 2, Count: 0}}), "a block that assigns nothing is accepted, as in any segment")
}

// A coinbase's position is its block's ID in the coinbase lane, for every 32-bit ID; block ID 0 has
// none.
func TestCoinbasePosition(t *testing.T) {
	for _, id := range []uint32{1, 977_151, math.MaxUint32} {
		v := CoinbasePosition(id)
		l, p := Unpack(v)
		require.Equal(t, CoinbaseLane, l)
		require.Equal(t, uint64(id), p)
		require.True(t, InCoinbaseLane(v))

		bm := CoinbaseLaneBitmaps(id)
		require.Len(t, bm, 1)
		require.Equal(t, []uint64{uint64(id)}, bm[CoinbaseLane].ToArray())
	}

	require.Equal(t, None, CoinbasePosition(0))
	require.Nil(t, CoinbaseLaneBitmaps(0))
	require.NotEqual(t, CoinbasePosition(7), CoinbasePosition(8), "two blocks' coinbases never share a position")

	require.False(t, InCoinbaseLane(None))
	require.False(t, InCoinbaseLane(Pack(CoinbaseLane, 0)))
	require.False(t, InCoinbaseLane(Pack(9, 7)), "a leased position")
	require.False(t, InCoinbaseLane(Pack(BackfillLane, 7)))
}
