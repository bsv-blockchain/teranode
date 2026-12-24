package aerospike

import (
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

func laneTestSpendItem(lanePos uint64) *batchSpend {
	return &batchSpend{
		spend: &utxo.Spend{
			TxID:         &chainhash.Hash{0x01},
			Vout:         2,
			UTXOHash:     &chainhash.Hash{0xaa},
			SpendingData: spendpkg.NewSpendingData(&chainhash.Hash{0x09}, 1),
		},
		lanePos: lanePos,
	}
}

// With lane positions off a spend item is exactly what it was: no lanePos key, so neither
// teranode.lua nor the C module writes anything new. With a position the key carries it, signed bit
// for bit, as every lane integer bin does.
func TestSpendItemCarriesTheLanePositionOnlyWhenItHasOne(t *testing.T) {
	s := &Store{utxoBatchSize: 128}

	off := s.createSpendMapValue(0, laneTestSpendItem(lane.None))
	_, has := off[spendItemLanePos]
	require.False(t, has, "lane positions off: no lanePos key")
	require.Len(t, off, 5, "the five keys a spend item always had")

	position := lane.Pack(200, 41_000)
	on := s.createSpendMapValue(0, laneTestSpendItem(position))
	require.Equal(t, lane.ToSigned(position), on[spendItemLanePos])
	require.Less(t, on[spendItemLanePos].(int64), int64(0), "lane 200 travels as a negative integer")

	// The native path encodes the same map, so the key reaches the C module too.
	payload, err := encodeNativeOpPayload(subOpSpendMulti, []any{[]aerospike.MapValue{on}, false, false, uint32(1), uint32(288)})
	require.NoError(t, err)
	require.NotEmpty(t, payload)
}

// A parent list holding any position that is not valid is left out whole, so a record never gets a
// zero in its parentLanePos bin.
func TestValidParentLanes(t *testing.T) {
	good := []uint64{lane.Pack(1, 1), lane.Pack(2, 2)}

	require.Equal(t, good, validParentLanes(good))
	require.Nil(t, validParentLanes(nil))
	require.Nil(t, validParentLanes([]uint64{lane.Pack(1, 1), lane.None}))

	bins, err := withParentLanes([][]*aerospike.Bin{{}}, &BatchStoreItem{lanes: newBatchStoreLanes(lane.Pack(3, 3), good, nil)})
	require.NoError(t, err)
	require.Len(t, bins[0], 1)
	require.Equal(t, fields.ParentLanePositions.String(), bins[0][0].Name)

	bins, err = withParentLanes([][]*aerospike.Bin{{}}, &BatchStoreItem{})
	require.NoError(t, err)
	require.Empty(t, bins[0], "no positions, no bin")
}

// Owed slot moves go on the master beside a record's own position, and only there: a create with no
// position of its own has nowhere for its slots to move to, and a list over the bound is [-1].
func TestSlotMovesOwedBin(t *testing.T) {
	owed := []uint32{1, 7}

	bins, err := withParentLanes([][]*aerospike.Bin{{}, {}}, &BatchStoreItem{lanes: newBatchStoreLanes(lane.Pack(3, 3), nil, &owed)})
	require.NoError(t, err)
	require.Len(t, bins[0], 1)
	require.Equal(t, fields.SlotMovesOwed.String(), bins[0][0].Name)
	require.EqualValues(t, []int{1, 7}, bins[0][0].Value.GetObject(), "one integer per input")
	require.Equal(t, utxo.OwedSlotMoves{Inputs: owed}, decodeSlotMovesOwed([]interface{}{1, 7}), "as the server returns it")
	require.True(t, decodeSlotMovesOwed([]interface{}{1, -1}).None(), "a malformed list is none")
	require.True(t, decodeSlotMovesOwed(nil).None())
	require.Empty(t, bins[1], "never on a page")

	require.Nil(t, newBatchStoreLanes(lane.None, nil, &owed), "no position, no lanes")
	require.True(t, newBatchStoreLanes(lane.None, []uint64{lane.Pack(1, 1)}, &owed).owed.None(), "no position of its own, no debt")
	require.True(t, newBatchStoreLanes(lane.Pack(3, 3), nil, nil).owed.None())

	old := maxSlotMovesOwed
	maxSlotMovesOwed = 1

	t.Cleanup(func() { maxSlotMovesOwed = old })

	bins, err = withParentLanes([][]*aerospike.Bin{{}}, &BatchStoreItem{lanes: newBatchStoreLanes(lane.Pack(3, 3), nil, &owed)})
	require.NoError(t, err)
	require.Len(t, bins[0], 1)
	require.EqualValues(t, []int{-1}, bins[0][0].Value.GetObject(), "over the bound, every input is owed")
	require.Equal(t, utxo.OwedSlotMoves{All: true}, decodeSlotMovesOwed([]interface{}{-1}), "as the server returns it")

	require.NotNil(t, (&Store{}).prunerOptions().MoveOwedSlots, "the pruner gets the repair of owed moves")
}

// The default bound keeps the widest list the bin can hold within its byte limit, and the limit well
// under the server's default 8 MiB write block, so a create never fails on its parent list.
func TestParentLanePositionsBinFitsTheDefaultBound(t *testing.T) {
	const defaultWriteBlock = 8 << 20

	require.LessOrEqual(t, 4*parentLanePositionsBinLimit, defaultWriteBlock, "the limit is well under the write block")

	// The largest packed position is a 9-byte msgpack integer; check the arithmetic before building
	// the list, so a bound far too large fails here rather than allocating it.
	require.LessOrEqual(t, 9*maxParentLanePositions, parentLanePositionsBinLimit)

	widest := make([]uint64, maxParentLanePositions)
	for i := range widest {
		widest[i] = lane.Pack(255, lane.MaxPosition)
	}

	require.Equal(t, widest, validParentLanes(widest), "a list at the default bound is kept")

	bin, err := parentLanePositionsBin(widest)
	require.NoError(t, err)

	size, sizeErr := bin.Value.EstimateSize()
	require.NoError(t, sizeErr)
	require.LessOrEqual(t, size, parentLanePositionsBinLimit, "the encoded bin fits the limit")
}

// Spends of one record batched together share one reply; only a spend that carried the spender's
// position asked for the record's. Only a reply that says the record holds none, from a master
// record, tells the spend so; a reply that says nothing tells it nothing.
func TestSetParentLanePositionsOnlyForSpendsThatAsked(t *testing.T) {
	master := func(uint32) bool { return true }

	for _, tc := range []struct {
		name     string
		reply    *LuaMapResponse
		onMaster func(uint32) bool
		position uint64
		none     bool
	}{
		{name: "a reply with the position", reply: &LuaMapResponse{LanePosition: lane.Pack(7, 7), HasLanePosition: true}, onMaster: master, position: lane.Pack(7, 7)},
		{name: "a reply that the record holds none", reply: &LuaMapResponse{NoLanePosition: true}, onMaster: master, none: true},
		{name: "a reply that says nothing", reply: &LuaMapResponse{}, onMaster: master},
		{name: "a page that holds none", reply: &LuaMapResponse{NoLanePosition: true}, onMaster: func(uint32) bool { return false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			asked, quiet := laneTestSpendItem(lane.Pack(4, 4)), laneTestSpendItem(lane.None)
			byKey := []aerospike.MapValue{{"idx": 0}, {"idx": 1}}

			setParentLanePositions(tc.reply, byKey, []*batchSpend{asked, quiet}, tc.onMaster)

			require.Equal(t, tc.position, asked.spend.ParentLanePosition)
			require.Equal(t, tc.none, asked.spend.ParentHasNoLanePosition)
			require.Equal(t, lane.None, quiet.spend.ParentLanePosition, "a spend that asked nothing learns nothing")
			require.False(t, quiet.spend.ParentHasNoLanePosition)
		})
	}
}
