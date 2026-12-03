package utxo

import (
	"sync"
	"testing"

	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// The collection keeps what each route answered: positions by lane, a position answered twice
// counted twice, none, and unanswered, an invalid position included; a nil collection takes
// nothing; Routes hands out copies.
func TestMinedLanePositions(t *testing.T) {
	require.Nil(t, (*MinedLanePositions)(nil).Batch(MinedLaneRouteLua), "a nil collection gives a nil batch")

	var nilBatch *MinedLaneBatch
	nilBatch.Position(lane.Pack(1, 1))
	nilBatch.NoPosition()
	nilBatch.Unanswered()
	nilBatch.Flush()

	m := NewMinedLanePositions()

	var wg sync.WaitGroup

	for i := range 4 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			b := m.Batch(MinedLaneRouteLua)
			b.Position(lane.Pack(2, uint64(10+i)))
			b.Position(lane.Pack(2, 99))
			b.Position(lane.None)
			b.NoPosition()
			b.Flush()
			b.Flush()
		}()
	}

	wg.Wait()

	b := m.Batch(MinedLaneRouteUtxoset)
	b.Unanswered()
	b.Position(lane.Pack(5, 7))
	b.Position(lane.Pack(5, 7))
	b.Flush()

	routes := m.Routes()
	require.Len(t, routes, 2)

	lua := routes[MinedLaneRouteLua]
	require.Equal(t, uint64(8), lua.Positions)
	require.Equal(t, uint64(8), lua.LaneCounts[2], "a position answered twice counts twice")
	require.Equal(t, []uint64{10, 11, 12, 13, 99}, lua.Lanes[2].ToArray(), "within-lane positions")
	require.Equal(t, uint64(4), lua.NoPosition)
	require.Equal(t, uint64(4), lua.Unanswered, "an invalid position cannot say")
	require.Equal(t, uint64(1), routes[MinedLaneRouteUtxoset].Unanswered)
	require.Equal(t, []uint64{99}, lua.Shared[2].ToArray(), "a position answered in two batches is shared")
	require.Equal(t, []uint64{7}, routes[MinedLaneRouteUtxoset].Shared[5].ToArray(), "a position answered twice in one batch is shared")
	require.Nil(t, lua.Shared[5])

	lua.Lanes[2].Add(1_000)
	lua.Shared[2].Add(1_000)
	lua.LaneCounts[2] = 0
	require.False(t, m.Routes()[MinedLaneRouteLua].Lanes[2].Contains(1_000), "Routes returns a copy")
	require.False(t, m.Routes()[MinedLaneRouteLua].Shared[2].Contains(1_000), "Routes returns a copy")
	require.Equal(t, uint64(8), m.Routes()[MinedLaneRouteLua].LaneCounts[2], "Routes returns a copy")
}
