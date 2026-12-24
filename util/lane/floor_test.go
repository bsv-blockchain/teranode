package lane

import (
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/stretchr/testify/require"
)

func listed(t *testing.T, positions ...uint64) []byte {
	t.Helper()

	out, err := EncodeListed(roaring64.BitmapOf(positions...))
	require.NoError(t, err)

	return out
}

// A floor checks its bounds and its listed positions: every listed position below the floor, in
// the canonical encoding.
func TestFloorCheck(t *testing.T) {
	for _, tc := range []struct {
		name  string
		floor Floor
		ok    bool
	}{
		{"nothing listed", Floor{Lane: 7, Position: 1_000}, true},
		{"positions listed", Floor{Lane: 7, Position: 1_000, Listed: listed(t, 1, 999)}, true},
		{"the widest floor", Floor{Lane: 255, Position: MaxPosition + 1, Listed: listed(t, MaxPosition)}, true},
		{"floor 0", Floor{Lane: 7}, false},
		{"floor past the lane", Floor{Lane: 7, Position: MaxPosition + 2}, false},
		{"listed at the floor", Floor{Lane: 7, Position: 1_000, Listed: listed(t, 1_000)}, false},
		{"listed and empty", Floor{Lane: 7, Position: 1_000, Listed: []byte{}}, false},
		{"listed not parsing", Floor{Lane: 7, Position: 1_000, Listed: []byte{1, 2, 3, 4, 5, 6, 7, 8, 9}}, false},
		{"listed past the limit", Floor{Lane: 7, Position: 1_000, Listed: make([]byte, MaxFloorListedBytes+1)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.floor.Check()
			if !tc.ok {
				require.Error(t, err)

				if tc.floor.Listed != nil && len(tc.floor.Listed) > MaxFloorListedBytes {
					require.ErrorContains(t, err, "over the limit")
				}

				return
			}

			require.NoError(t, err)

			if tc.floor.Listed == nil {
				require.Nil(t, got)
			} else {
				require.False(t, got.IsEmpty())
			}
		})
	}
}

func TestCheckFloorsRefusesTwoFloorsOfOneLane(t *testing.T) {
	require.NoError(t, CheckFloors([]Floor{{Lane: 7, Position: 10}, {Lane: 8, Position: 10}}))
	require.Error(t, CheckFloors([]Floor{{Lane: 7, Position: 10}, {Lane: 7, Position: 10}}))
	require.Error(t, CheckFloors([]Floor{{Lane: 7, Position: 10}, {Lane: 8}}))
}

// Two floors are the same when lane, floor and the listed positions match.
func TestSameFloor(t *testing.T) {
	a := Floor{Lane: 7, Position: 1_000, Listed: listed(t, 5, 6)}

	for name, c := range map[string]struct {
		b    Floor
		same bool
	}{
		"identical":        {Floor{Lane: 7, Position: 1_000, Listed: listed(t, 5, 6)}, true},
		"another lane":     {Floor{Lane: 8, Position: 1_000, Listed: listed(t, 5, 6)}, false},
		"another floor":    {Floor{Lane: 7, Position: 1_001, Listed: listed(t, 5, 6)}, false},
		"another list":     {Floor{Lane: 7, Position: 1_000, Listed: listed(t, 5)}, false},
		"no list":          {Floor{Lane: 7, Position: 1_000}, false},
		"list not parsing": {Floor{Lane: 7, Position: 1_000, Listed: []byte{1, 2, 3}}, false},
	} {
		same, err := SameFloor(a, c.b)
		if name == "list not parsing" {
			require.Error(t, err, name)
			continue
		}

		require.NoError(t, err, name)
		require.Equal(t, c.same, same, name)
	}

	same, err := SameFloor(Floor{Lane: 1, Position: 2}, Floor{Lane: 1, Position: 2})
	require.NoError(t, err)
	require.True(t, same, "neither lists anything")
}

// EncodeListed gives nil for nothing listed and the canonical form otherwise, leaving its input as it was.
func TestEncodeListed(t *testing.T) {
	none, err := EncodeListed(nil)
	require.NoError(t, err)
	require.Nil(t, none)

	none, err = EncodeListed(roaring64.New())
	require.NoError(t, err)
	require.Nil(t, none)

	bm := roaring64.New()
	bm.AddRange(1, 100_000)

	before := bm.GetSizeInBytes()

	out, err := EncodeListed(bm)
	require.NoError(t, err)
	require.Equal(t, before, bm.GetSizeInBytes(), "the input is not run-optimized in place")

	back, err := DecodeHoleData(out)
	require.NoError(t, err, "the canonical form")
	require.True(t, back.Equals(bm))
}

// The era heights are the last block before each activation: the floors there are kept for good.
func TestEraHeights(t *testing.T) {
	for _, tc := range []struct {
		name               string
		genesis, chronicle uint32
		want               []uint32
	}{
		{"mainnet", 620_538, 943_816, []uint32{620_537, 943_815}},
		{"chronicle first", 200, 100, []uint32{99, 199}},
		{"both at one height", 100, 100, []uint32{99}},
		{"an activation at block 1 has no block before it", 1, 2, []uint32{1}},
		{"never or at genesis", 0, 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := &chaincfg.Params{GenesisActivationHeight: tc.genesis, ChronicleActivationHeight: tc.chronicle}
			require.Equal(t, tc.want, EraHeights(params))
		})
	}

	require.Nil(t, EraHeights(nil))
}
