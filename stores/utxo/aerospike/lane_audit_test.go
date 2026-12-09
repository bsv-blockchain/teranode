package aerospike_test

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// One record of every kind the audit counts, in a set of its own, plus one record the store's own
// create wrote, so the audit reads the bin formats the store writes. Block 11 is the main chain.
func TestAuditLaneCoverageCountsEveryKind(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	client, _, ctx, cleanup, sharedURL := initAerospikeWithURL(t, tSettings, ulogger.TestLogger{}, nil)
	t.Cleanup(cleanup)

	set := fmt.Sprintf("laneaudit%d", time.Now().UnixNano()%1_000_000_000)

	storeURL := *sharedURL
	query := storeURL.Query()
	query.Set("set", set)
	storeURL.RawQuery = query.Encode()

	store, err := teranode_aerospike.New(ctx, ulogger.TestLogger{}, tSettings, &storeURL)
	require.NoError(t, err)
	store.SetExternalStore(memory.New())
	store.LeaveSharedClientOpenOnClose()

	fixtures := newTxFixtures(t)
	_, err = store.Create(ctx, fixtures.tx, 100,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100}),
		utxo.WithLanePosition(lane.Pack(3, 77)))
	require.NoError(t, err)

	unspent := bytes.Repeat([]byte{1}, 32)
	spent := append(bytes.Repeat([]byte{2}, 32), bytes.Repeat([]byte{3}, 36)...)
	frozen := append(bytes.Repeat([]byte{4}, 32), bytes.Repeat([]byte{0xFF}, 36)...)

	slots := func(vs ...uint64) []byte { return lane.AppendPositions(nil, vs) }
	signed := func(v uint64) int64 { return lane.ToSigned(v) }

	txA, txB, txC, txD := chainhash.Hash{0xA}, chainhash.Hash{0xB}, chainhash.Hash{0xC}, chainhash.Hash{0xD}

	put := func(keySource []byte, bins aerospike.BinMap) {
		key, err := aerospike.NewKey(aerospikeNamespace, set, keySource)
		require.NoError(t, err)
		require.NoError(t, client.Put(nil, key, bins))
	}

	put(txA[:], aerospike.BinMap{
		fields.TxID.String():                  txA[:],
		fields.IsCoinbase.String():            false,
		fields.BlockIDs.String():              []interface{}{11},
		fields.LanePosition.String():          signed(lane.Pack(3, 5)),
		fields.ParentLanePositions.String():   []interface{}{signed(lane.Pack(2, 1))},
		fields.Utxos.String():                 []interface{}{unspent, spent, spent, frozen},
		fields.SpendingLanePositions.String(): slots(0, lane.Pack(4, 9), lane.CheckpointSpender),
		fields.SlotMovesOwed.String():         []interface{}{1, 2},
	})
	put(uaerospike.CalculateKeySourceInternal(&txA, 1), aerospike.BinMap{
		fields.TxID.String():                  txA[:],
		fields.LanePosition.String():          signed(lane.Pack(3, 5)),
		fields.Utxos.String():                 []interface{}{spent},
		fields.SpendingLanePositions.String(): slots(lane.Pack(4, 10)),
	})
	put(txB[:], aerospike.BinMap{
		fields.TxID.String():       txB[:],
		fields.IsCoinbase.String(): false,
		fields.BlockIDs.String():   []interface{}{11},
		fields.Utxos.String():      []interface{}{spent},
	})
	put(uaerospike.CalculateKeySourceInternal(&txB, 1), aerospike.BinMap{
		fields.TxID.String():  txB[:],
		fields.Utxos.String(): []interface{}{unspent},
	})
	put(uaerospike.CalculateKeySourceInternal(&txB, 2), aerospike.BinMap{
		fields.TxID.String():         txB[:],
		fields.LanePosition.String(): "not an integer",
	})
	put(txC[:], aerospike.BinMap{
		fields.TxID.String():         txC[:],
		fields.IsCoinbase.String():   true,
		fields.BlockIDs.String():     []interface{}{11},
		fields.LanePosition.String(): signed(lane.CoinbasePosition(11)),
	})
	put(txD[:], aerospike.BinMap{
		fields.TxID.String():                  txD[:],
		fields.IsCoinbase.String():            false,
		fields.BlockIDs.String():              []interface{}{99},
		fields.LanePosition.String():          signed(lane.Pack(3, 6)),
		fields.ParentLanePositions.String():   []interface{}{0},
		fields.Utxos.String():                 []interface{}{spent},
		fields.SpendingLanePositions.String(): make([]byte, 7),
	})
	// The scan names its bins, so a record holding none of them never reaches the audit.
	put([]byte("not a transaction"), aerospike.BinMap{"other": 1})
	put([]byte("no txid"), aerospike.BinMap{"other": 1, fields.BlockIDs.String(): []interface{}{11}})

	partitions := make([]int, 4096)
	for i := range partitions {
		partitions[i] = i
	}

	namespace, gotSet := teranode_aerospike.LaneAuditTarget(&storeURL)
	require.Equal(t, set, gotSet)

	var progressed int

	tally, err := teranode_aerospike.AuditLaneCoverage(ctx, client, namespace, set,
		audit.NewChain([]audit.Block{{ID: 11, Height: 100, MinedSet: true}}, 0),
		teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 8, Progress: func(int, int64) { progressed++ }})
	require.NoError(t, err)
	require.Equal(t, 4096, progressed)

	require.Equal(t, map[audit.Count]int64{
		audit.OwnLane:              3, // A, D and the created record
		audit.OwnNone:              1, // B
		audit.OwnCoinbaseLane:      1, // C
		audit.CoverQueued:          3, // A, C and the created record
		audit.CoverNoOwn:           1, // B
		audit.CoverOffMain:         1, // D
		audit.ParentsPresent:       1, // A
		audit.ParentsMissing:       2, // B and the created record
		audit.ParentsNotApplicable: 1, // C
		audit.ParentsMalformed:     1, // D
		audit.SlotPosition:         2, // A and its page
		audit.SlotCheckpoint:       1,
		audit.SlotFrozen:           1,
		audit.SlotEmpty:            1, // B
		audit.SlotUnreadable:       1, // D
		audit.OwedMoves:            2,
		audit.PageWithOwn:          1,
		audit.PageWithoutOwn:       1,
		audit.PageInvalidOwn:       1,
		audit.Unrecognised:         1,
	}, tally.Counts)
	require.Equal(t, map[string]int64{"aerospike master record": 5}, tally.Kinds)
	require.Equal(t, map[uint8]int64{3: 3, lane.CoinbaseLane: 1}, tally.Lanes)
	require.Equal(t, int64(3), tally.Faults())
}

func TestLaneAuditTargetDefaultsTheSet(t *testing.T) {
	u, err := url.Parse("aerospike://host:3000/utxo-store")
	require.NoError(t, err)

	namespace, set := teranode_aerospike.LaneAuditTarget(u)
	require.Equal(t, "utxo-store", namespace)
	require.Equal(t, "txmeta", set)
}

func TestAuditLaneCoverageRefusesBadPartitions(t *testing.T) {
	chain := audit.NewChain(nil, 0)

	for _, partitions := range [][]int{{-1}, {4096}, {4, 4}} {
		_, err := teranode_aerospike.AuditLaneCoverage(context.Background(), nil, "test", "txmeta", chain, teranode_aerospike.LaneAuditOptions{Partitions: partitions})
		require.ErrorContains(t, err, "out of range or listed twice", "partitions %v", partitions)
	}
}

// A store written at shadow by its own creates, spends and mined step needs nothing numbered, so an
// empty segment may complete it. A conflict restore unspends and spends again without the
// spender's position, which leaves the slot empty and blocks completion.
func TestAuditLaneCoverageOfAStoreSyncedAtShadow(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	client, _, ctx, cleanup, sharedURL := initAerospikeWithURL(t, tSettings, ulogger.TestLogger{}, nil)
	t.Cleanup(cleanup)

	set := fmt.Sprintf("lanecomplete%d", time.Now().UnixNano()%1_000_000_000)

	storeURL := *sharedURL
	query := storeURL.Query()
	query.Set("set", set)
	storeURL.RawQuery = query.Encode()

	store, err := teranode_aerospike.New(ctx, ulogger.TestLogger{}, tSettings, &storeURL)
	require.NoError(t, err)
	store.SetExternalStore(memory.New())
	store.LeaveSharedClientOpenOnClose()

	parent := laneParent(t, 61, 2)
	_, err = store.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(3, 5)), utxo.WithParentLanePositions([]uint64{lane.Pack(2, 1)}))
	require.NoError(t, err)

	child := laneChild(t, parent, 0, 1)
	_, err = store.Create(ctx, child, 101, utxo.WithLanePosition(lane.Pack(3, 6)), utxo.WithParentLanePositions([]uint64{lane.Pack(3, 5)}))
	require.NoError(t, err)

	spends, err := store.SpendWithLanePosition(ctx, child, 101, lane.Pack(3, 6), utxo.IgnoreFlags{})
	require.NoError(t, err)

	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{parent.TxIDChainHash(), child.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)

	partitions := make([]int, 4096)
	for i := range partitions {
		partitions[i] = i
	}

	namespace, _ := teranode_aerospike.LaneAuditTarget(&storeURL)

	gaps := func() (*audit.Tally, []audit.Gap) {
		tally, err := teranode_aerospike.AuditLaneCoverage(ctx, client, namespace, set,
			audit.NewChain([]audit.Block{{ID: 1, Height: 0}, {ID: 11, Height: 100, MinedSet: true}}, 0),
			teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 8})
		require.NoError(t, err)

		_, err = audit.Compare(ctx, laneAuditRowSource{11: {3: {5, 6}}}, tally, 0)
		require.NoError(t, err)

		found, err := tally.EmptySegmentGaps(false)
		require.NoError(t, err)

		return tally, found
	}

	tally, found := gaps()
	require.Empty(t, found, "counts %v", tally.Counts)
	require.Equal(t, int64(2), tally.Counts[audit.SlotPosition], "both spent slots hold the spender's position")
	require.Equal(t, int64(2), tally.Counts[audit.CoverCovered])

	// The conflict restore: unspend, then spend again without the spender's position.
	require.NoError(t, store.Unspend(ctx, spends))
	_, err = store.Spend(ctx, child, 101)
	require.NoError(t, err)

	tally, found = gaps()
	require.Equal(t, []audit.Gap{{What: audit.SlotEmpty, N: 2}}, found, "counts %v", tally.Counts)
}

// laneAuditRowSource lists, per block ID, the positions in each lane that the block's map rows hold.
type laneAuditRowSource map[uint32]map[uint8][]uint64

func (r laneAuditRowSource) LaneMapRows(_ context.Context, blockID uint32) ([]lane.MapRow, error) {
	var rows []lane.MapRow

	for l, positions := range r[blockID] {
		built, err := lane.BuildMapRows(l, roaring64.BitmapOf(positions...))
		if err != nil {
			return nil, err
		}

		rows = append(rows, built...)
	}

	return rows, nil
}
