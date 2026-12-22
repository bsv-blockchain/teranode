package subtreeprocessor

import (
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// The counting map lets a reorg test assert how much map work a path does, by count rather than by
// wall time, so a complexity regression fails deterministically in CI.
func TestCountingTxMap_CountsEachOperation(t *testing.T) {
	m := newCountingTxMap(NewSplitTxInpointsMap(4))
	h1, h2, h3 := chainhash.Hash{1}, chainhash.Hash{2}, chainhash.Hash{3}
	p := voutZeroInpoints(chainhash.Hash{9})

	m.Set(h1, &p)
	_, inserted := m.SetIfNotExists(h1, &p)
	require.False(t, inserted)
	_, inserted = m.SetIfNotExists(h2, &p)
	require.True(t, inserted)

	var asInterface TxInpointsMap = m
	q := voutZeroInpoints(chainhash.Hash{8})
	got, inserted := asInterface.SetIfNotExistsAt(h3, &q, lane.TxPositions{Own: 7})
	require.True(t, inserted)
	require.Same(t, &q, got)
	got, inserted = asInterface.SetIfNotExistsAt(h3, &p, lane.TxPositions{Own: 8})
	require.False(t, inserted)
	require.Equal(t, q, *got)
	require.Equal(t, uint64(7), m.Position(h3))
	asInterface.SetAt(h2, &q, lane.TxPositions{Own: 5})
	require.Equal(t, uint64(5), asInterface.Position(h2))
	require.True(t, m.Exists(h1))
	_, ok := m.Get(h2)
	require.True(t, ok)
	require.True(t, m.Delete(h1))
	require.Equal(t, 2, m.Length())

	require.Equal(t, txMapOpCounts{set: 2, setIfNotExists: 4, inserted: 2, exists: 1, get: 1, delete: 1, position: 2}, m.counts())

	m.resetCounts()
	require.Equal(t, txMapOpCounts{}, m.counts())
}
