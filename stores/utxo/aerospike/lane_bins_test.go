package aerospike

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

func TestLaneBinNamesFitAerospike(t *testing.T) {
	// Aerospike refuses a bin name longer than 15 bytes.
	for _, f := range []fields.FieldName{fields.LanePosition, fields.SpendingLanePositions, fields.ParentLanePositions} {
		require.LessOrEqual(t, len(f.String()), 15, f)
	}
}

func TestParentLanePositionsBinRoundTrip(t *testing.T) {
	parents := []uint64{lane.Pack(200, 5), lane.Pack(0, 1), lane.Pack(255, lane.MaxPosition)}

	bin, err := parentLanePositionsBin(parents)
	require.NoError(t, err)
	require.Equal(t, fields.ParentLanePositions.String(), bin.Name)

	list, ok := bin.Value.GetObject().([]interface{})
	require.True(t, ok)
	require.Less(t, list[0].(int64), int64(0), "lane 200 is stored negative, bit for bit")

	got, err := decodeParentLanePositions(list, 3)
	require.NoError(t, err)
	require.Equal(t, parents, got)

	// The client hands integers back as int.
	asInt := []interface{}{int(lane.ToSigned(parents[0])), int(lane.ToSigned(parents[1])), int(lane.ToSigned(parents[2]))}
	got, err = decodeParentLanePositions(asInt, 3)
	require.NoError(t, err)
	require.Equal(t, parents, got)

	_, err = parentLanePositionsBin([]uint64{lane.Pack(3, 0)})
	require.Error(t, err)
}

func TestDecodeParentLanePositionsRejects(t *testing.T) {
	for name, v := range map[string]interface{}{
		"not a list":    int64(5),
		"short":         []interface{}{int64(lane.Pack(1, 1))},
		"zero":          []interface{}{int64(lane.Pack(1, 1)), int64(0)},
		"nil entry":     []interface{}{int64(lane.Pack(1, 1)), nil},
		"lane only":     []interface{}{int64(lane.Pack(1, 1)), lane.ToSigned(lane.Pack(9, 0))},
		"wrong type":    []interface{}{int64(lane.Pack(1, 1)), "x"},
		"absent bin":    nil,
		"too long list": []interface{}{int64(1), int64(2), int64(3)},
	} {
		_, err := decodeParentLanePositions(v, 2)
		require.Error(t, err, name)
	}

	// With no parents expected, only the list type rule refuses a bin of another type.
	_, err := decodeParentLanePositions(int64(5), 0)
	require.Error(t, err)

	got, err := decodeParentLanePositions([]interface{}{}, 0)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestSpendingLanePositionsBytes(t *testing.T) {
	got, err := decodeSpendingLanePositions(nil, 3)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 0, 0}, got, "no bin: no output has a position")

	// Grown only to output 1, the last one spent with a position; lane 254 sets the top bit.
	b := appendSlotLanePositions(nil, []uint64{0, lane.Pack(254, 77)})
	require.Len(t, b, 16)

	got, err = decodeSpendingLanePositions(b, 3)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, lane.Pack(254, 77), 0}, got, "an output past the end has none")

	for name, v := range map[string]interface{}{
		"not whole":  []byte{1, 2, 3},
		"too long":   appendSlotLanePositions(nil, []uint64{0, 0, 0, 0}),
		"lane only":  appendSlotLanePositions(nil, []uint64{lane.Pack(9, 0)}),
		"wrong type": []interface{}{int64(1)},
		"not bytes":  "spent",
	} {
		_, err := decodeSpendingLanePositions(v, 3)
		require.Error(t, err, name)
	}
}

// A spend counts as carrying its position only on a route that records it, on a server the probe
// passed: the expression route, one output per record, records none.
func TestCountLaneSpendsOnlyOnARouteThatRecords(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Aerospike.EnableSpendFilterExpressions = true

	for _, tc := range []struct {
		name          string
		utxoBatchSize int
		probe         bool
		carried       float64
	}{
		{name: "lua route, probe passed", utxoBatchSize: 128, probe: true, carried: 2},
		{name: "lua route, probe failed", utxoBatchSize: 128, probe: false, carried: 0},
		{name: "expression route, probe passed", utxoBatchSize: 1, probe: true, carried: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Store{settings: tSettings, utxoBatchSize: tc.utxoBatchSize}
			s.laneSlotWrites.Store(tc.probe)

			yes, no := laneSpendCount(t, "yes"), laneSpendCount(t, "no")
			s.countLaneSpends(2, true)
			require.InDelta(t, yes+tc.carried, laneSpendCount(t, "yes"), 0)
			require.InDelta(t, no+2-tc.carried, laneSpendCount(t, "no"), 0)
		})
	}
}

// A spend that did not answer the parent's position is counted under the first reason that
// explains it: no spender position sent, a server that does not report it, then an old page.
func TestCountLaneParentPositionsReasons(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	pageVout := uint32(130) //nolint:gosec // past the batch size below

	for _, tc := range []struct {
		name           string
		carried, reply bool
		noPosition     bool
		want           string
	}{
		{name: "no spender position sent", carried: false, reply: true, want: utxo.LaneParentPositionUnasked},
		{name: "a server that does not report it", carried: true, reply: false, want: utxo.LaneParentPositionServer},
		{name: "a page that answered none", carried: true, reply: true, want: utxo.LaneParentPositionPage},
		{name: "a record that holds none", carried: true, reply: true, noPosition: true, want: utxo.LaneParentPositionRecord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Store{settings: tSettings, utxoBatchSize: 128}
			s.laneParentReplies.Store(tc.reply)

			before := laneParentReasonCount(t, tc.want)
			s.countLaneParentPositions([]*utxo.Spend{{Vout: pageVout, ParentHasNoLanePosition: tc.noPosition}}, tc.carried)
			require.InDelta(t, 1, laneParentReasonCount(t, tc.want)-before, 0)
		})
	}
}

func TestRepairParentLanePositionsNeedsACopyPerRecord(t *testing.T) {
	s := &Store{settings: test.CreateBaseTestSettings(t)}

	require.Error(t, s.RepairParentLanePositions(t.Context(), []chainhash.Hash{{1}}, []uint64{lane.Pack(1, 1)}, nil, nil))
	require.Error(t, s.RepairParentLanePositions(t.Context(), []chainhash.Hash{{1}}, nil, [][]uint64{{lane.Pack(1, 1)}}, nil))
}

// A node refuses a batch over its batch-max-requests (5,000 by default) whole, so a large repair is
// sent in chunks under it. A chunk that fails fails the repair, naming the send error, and the later
// chunks are still sent while the deadline allows.
func TestRepairParentLanePositionsSendsChunks(t *testing.T) {
	const n, batchMaxRequests = 6_010, 5_000

	for _, tc := range []struct {
		name     string
		failCall int
	}{
		{name: "every chunk written"},
		{name: "the second chunk fails", failCall: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sizes []int

			s := &Store{settings: test.CreateBaseTestSettings(t), namespace: "test", setName: "txs",
				batchOperateFn: func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					sizes = append(sizes, len(records))

					// A node refuses an oversized batch whole.
					if len(records) > batchMaxRequests || len(sizes) == tc.failCall {
						return aerospike.ErrNetwork
					}

					return nil
				}}

			txids := make([]chainhash.Hash, n)
			own := make([]uint64, n)
			parents := make([][]uint64, n)

			for i := range txids {
				txids[i] = chainhash.Hash{byte(i), byte(i >> 8), 1}
				own[i] = lane.Pack(2, uint64(i)) //nolint:gosec // a small test index
				parents[i] = []uint64{lane.Pack(1, 1)}
			}

			err := s.RepairParentLanePositions(t.Context(), txids, own, parents, nil)

			total := 0
			for _, size := range sizes {
				require.LessOrEqual(t, size, batchMaxRequests)
				total += size
			}

			require.Equal(t, n, total, "every chunk is sent")

			if tc.failCall == 0 {
				require.NoError(t, err)
				return
			}

			require.ErrorIs(t, err, errors.ErrStorageError)
			require.ErrorContains(t, err, "writing 6010 parent lane copies", "the error names the failed send")
		})
	}
}

// The repair and the read of a list's stored records are sent with their batch timeouts cut to the
// caller's deadline, so a stalled server cannot hold a list past it.
func TestListLaneBatchesRunUnderTheDeadline(t *testing.T) {
	var sent *aerospike.BatchPolicy

	s := &Store{settings: test.CreateBaseTestSettings(t), namespace: "test", setName: "txs",
		batchOperateFn: func(policy *aerospike.BatchPolicy, _ []aerospike.BatchRecordIfc) aerospike.Error {
			sent = policy
			return nil
		}}

	for name, send := range map[string]func(ctx context.Context) error{
		"repair": func(ctx context.Context) error {
			return s.RepairParentLanePositions(ctx, []chainhash.Hash{{1}}, []uint64{lane.Pack(2, 2)}, [][]uint64{{lane.Pack(1, 1)}}, nil)
		},
		"read": func(ctx context.Context) error {
			_, err := s.ReadListLanes(ctx, []chainhash.Hash{{1}})
			return err
		},
	} {
		// 10 s is the deadline the list's read and repair run under.
		for _, deadline := range []time.Duration{300 * time.Millisecond, 2 * time.Second, 10 * time.Second} {
			t.Run(name+" "+deadline.String(), func(t *testing.T) {
				sent = nil

				ctx, cancel := context.WithTimeout(t.Context(), deadline)
				defer cancel()

				end, _ := ctx.Deadline()
				before := time.Until(end)

				require.NoError(t, send(ctx))

				after := time.Until(end)

				require.NotNil(t, sent)
				// Both timeouts are the time left when the batch was sent: no more, and no
				// fixed cap below it.
				for _, sentTimeout := range []time.Duration{sent.TotalTimeout, sent.SocketTimeout} {
					require.LessOrEqual(t, sentTimeout, before)
					require.GreaterOrEqual(t, sentTimeout, after)
				}
			})
		}
	}
}
