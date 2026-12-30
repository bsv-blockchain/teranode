package lane

import (
	"math/rand/v2"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/stretchr/testify/require"
)

func rowsTaking(t *testing.T, laneNum uint8, ranges ...[2]uint64) []MapRow {
	t.Helper()

	bm := roaring64.New()
	for _, r := range ranges {
		bm.AddRange(r[0], r[1]+1)
	}

	rows, err := BuildMapRows(laneNum, bm)
	require.NoError(t, err)

	return rows
}

func listedOf(t *testing.T, f Floor) []uint64 {
	t.Helper()

	listed, err := f.Check()
	require.NoError(t, err)

	if listed == nil {
		return nil
	}

	return listed.ToArray()
}

// The calculator's floor is the same whatever order its rows fold in, and a row folded twice
// changes nothing, so two runs at one anchor write identical floors.
func TestFloorBuilderIgnoresOrderAndRepeats(t *testing.T) {
	blocks := [][]MapRow{
		rowsTaking(t, 7, [2]uint64{1, 599}, [2]uint64{601, 1_000}),
		rowsTaking(t, 7, [2]uint64{1_001, 1_400}),
		rowsTaking(t, 7, [2]uint64{600, 600}),
		rowsTaking(t, 7, [2]uint64{1_500, 1_600}),
	}

	fold := func(order []int, twice bool) Floor {
		b, err := NewFloorBuilder(7, nil)
		require.NoError(t, err)

		for _, i := range order {
			for _, r := range blocks[i] {
				require.NoError(t, b.Fold(uint32(i+1), r)) //nolint:gosec // test block IDs are small

				if twice {
					require.NoError(t, b.Fold(uint32(i+1), r)) //nolint:gosec // test block IDs are small
				}
			}
		}

		f, err := b.Floor()
		require.NoError(t, err)

		return f
	}

	want := fold([]int{0, 1, 2, 3}, false)
	require.Equal(t, uint64(1_601), want.Position)
	require.Len(t, listedOf(t, want), 99)
	require.Equal(t, uint64(1_401), listedOf(t, want)[0])

	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // a fixed shuffle
	for range 20 {
		order := []int{0, 1, 2, 3}
		rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })

		got := fold(order, rng.IntN(2) == 1)
		same, err := SameFloor(want, got)
		require.NoError(t, err)
		require.True(t, same, "order %v", order)
	}
}

// A builder started from a stored floor keeps its listed positions until a row takes them, and
// lists the positions above it that no row took.
func TestFloorBuilderCarriesOnFromAStoredFloor(t *testing.T) {
	listed := roaring64.New()
	listed.AddMany([]uint64{600, 977})

	enc, err := EncodeListed(listed)
	require.NoError(t, err)

	b, err := NewFloorBuilder(7, &Floor{Lane: 7, Position: 1_001, Listed: enc})
	require.NoError(t, err)

	for _, r := range rowsTaking(t, 7, [2]uint64{977, 977}, [2]uint64{1_101, 1_200}) {
		require.NoError(t, b.Fold(40, r))
	}

	f, err := b.Floor()
	require.NoError(t, err)

	want := []uint64{600}
	for p := uint64(1_001); p <= 1_100; p++ {
		want = append(want, p)
	}

	require.Equal(t, uint64(1_201), f.Position)
	require.Equal(t, want, listedOf(t, f))
}

func TestFloorBuilderWithNoRowsSettlesNothing(t *testing.T) {
	b, err := NewFloorBuilder(3, nil)
	require.NoError(t, err)

	f, err := b.Floor()
	require.NoError(t, err)
	require.Equal(t, Floor{Lane: 3, Position: 1}, f)
}

func TestFloorBuilderRefusesAnotherLanesFloorOrRow(t *testing.T) {
	_, err := NewFloorBuilder(3, &Floor{Lane: 4, Position: 10})
	require.Error(t, err)

	_, err = NewFloorBuilder(3, &Floor{Lane: 3, Position: 0})
	require.Error(t, err)

	b, err := NewFloorBuilder(3, nil)
	require.NoError(t, err)
	require.Error(t, b.Fold(1, rowsTaking(t, 4, [2]uint64{1, 10})[0]))
	require.Error(t, b.Fold(2, rowsTaking(t, 3, [2]uint64{1, 10})[0]))

	_, err = b.Floor()
	require.ErrorContains(t, err, "row of lane 4")

	b, err = NewFloorBuilder(3, nil)
	require.NoError(t, err)
	require.ErrorContains(t, b.Fold(1, MapRow{Lane: 3, First: 10, Last: 5}), "is not a range")

	_, err = b.Floor()
	require.ErrorContains(t, err, "is not a range")
}

// A row ending so far above the floor the builder started from that the list it would hold could
// pass the list limit is refused, whichever rows folded before it.
func TestFloorBuilderRefusesARowPastTheWidestSpan(t *testing.T) {
	b, err := NewFloorBuilder(3, nil)
	require.NoError(t, err)
	require.NoError(t, b.Fold(1, rowsTaking(t, 3, [2]uint64{1, 10})[0]))

	far := 1 + maxFloorSpan
	require.ErrorContains(t, b.Fold(2, rowsTaking(t, 3, [2]uint64{far, far})[0]), "too far above it")
	require.ErrorContains(t, b.Fold(3, rowsTaking(t, 3, [2]uint64{11, 12})[0]), "too far above it")

	_, err = b.Floor()
	require.ErrorContains(t, err, "too far above it")
}
