package aerospike_test

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"testing"
	"time"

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

	txA, txB, txC, txD, txE := chainhash.Hash{0xA}, chainhash.Hash{0xB}, chainhash.Hash{0xC}, chainhash.Hash{0xD}, chainhash.Hash{0xE}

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
		fields.Utxos.String():                 []interface{}{spent, spent},
		fields.SpendingLanePositions.String(): slots(lane.Pack(4, 10), lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)),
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
	// E's slot bin covers more outputs than it holds and its parent copy is not a list; D's page
	// holds a slot bin that is not bytes.
	put(txE[:], aerospike.BinMap{
		fields.TxID.String():                  txE[:],
		fields.IsCoinbase.String():            false,
		fields.BlockIDs.String():              []interface{}{99},
		fields.LanePosition.String():          signed(lane.Pack(3, 7)),
		fields.ParentLanePositions.String():   signed(lane.Pack(2, 1)),
		fields.Utxos.String():                 []interface{}{spent},
		fields.SpendingLanePositions.String(): slots(lane.Pack(4, 11), lane.Pack(4, 12)),
	})
	put(uaerospike.CalculateKeySourceInternal(&txD, 1), aerospike.BinMap{
		fields.TxID.String():                  txD[:],
		fields.Utxos.String():                 []interface{}{spent},
		fields.SpendingLanePositions.String(): "not bytes",
	})
	// The scan names its bins, so a record holding none of them never reaches the audit.
	put([]byte("not a transaction"), aerospike.BinMap{"other": 1})
	put([]byte("no txid"), aerospike.BinMap{"other": 1, fields.BlockIDs.String(): []interface{}{11}})

	partitions := make([]int, 4096)
	for i := range partitions {
		partitions[i] = i
	}

	namespace, gotSet, err := teranode_aerospike.LaneAuditTarget(&storeURL)
	require.NoError(t, err)
	require.Equal(t, set, gotSet)

	var progressed int

	tally, err := teranode_aerospike.AuditLaneCoverage(ctx, client, namespace, set,
		audit.NewChain([]audit.Block{{ID: 11, Height: 100, MinedSet: true}}, 0),
		teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 8, Progress: func(int, int64) { progressed++ }})
	require.NoError(t, err)
	require.Equal(t, 4096, progressed)

	require.Equal(t, map[audit.Count]int64{
		audit.OwnLane:              4, // A, D, E and the created record
		audit.OwnNone:              1, // B
		audit.OwnCoinbaseLane:      1, // C
		audit.CoverQueued:          3, // A, C and the created record
		audit.CoverNoOwn:           1, // B
		audit.CoverOffMain:         2, // D and E
		audit.ParentsPresent:       1, // A
		audit.ParentsMissing:       2, // B and the created record
		audit.ParentsNotApplicable: 1, // C
		audit.ParentsMalformed:     2, // D and E
		audit.SlotPosition:         2, // A and its page
		audit.SlotCheckpoint:       1,
		audit.SlotConversionMarker: 1, // A's page
		audit.SlotFrozen:           1,
		audit.SlotEmpty:            1, // B
		audit.SlotUnreadable:       3, // D, its page and E
		audit.OwedMoves:            2,
		audit.PageWithOwn:          1,
		audit.PageWithoutOwn:       2,
		audit.PageInvalidOwn:       1,
		audit.Unrecognised:         1,
	}, tally.Counts)
	require.Equal(t, map[string]int64{"aerospike master record": 6}, tally.Kinds)
	require.Equal(t, map[uint8]int64{3: 4, lane.CoinbaseLane: 1}, tally.Lanes)
	require.Equal(t, int64(6), tally.Faults())

	// A scan that fails in a worker fails the audit.
	_, err = teranode_aerospike.AuditLaneCoverage(ctx, client, "no-such-namespace", set, audit.NewChain(nil, 0),
		teranode_aerospike.LaneAuditOptions{Partitions: partitions[:8], Workers: 2})
	require.ErrorContains(t, err, "partition")
	require.NotErrorIs(t, err, context.Canceled, "the worker's own error, not the cancel it caused")
}

func TestLaneAuditTargetDefaultsTheSet(t *testing.T) {
	u, err := url.Parse("aerospike://host:3000/utxo-store")
	require.NoError(t, err)

	namespace, set, err := teranode_aerospike.LaneAuditTarget(u)
	require.NoError(t, err)
	require.Equal(t, "utxo-store", namespace)
	require.Equal(t, "txmeta", set)

	// A URL naming no namespace is refused, not read past its end.
	for _, noNamespace := range []string{"aerospike://host:3000", "aerospike://host:3000/"} {
		u, err = url.Parse(noNamespace)
		require.NoError(t, err)

		_, _, err = teranode_aerospike.LaneAuditTarget(u)
		require.ErrorContains(t, err, "names no namespace", noNamespace)
	}
}

func TestAuditLaneCoverageRefusesBadPartitions(t *testing.T) {
	chain := audit.NewChain(nil, 0)

	for _, partitions := range [][]int{{-1}, {4096}, {4, 4}} {
		_, err := teranode_aerospike.AuditLaneCoverage(context.Background(), nil, "test", "txmeta", chain, teranode_aerospike.LaneAuditOptions{Partitions: partitions})
		require.ErrorContains(t, err, "out of range or listed twice", "partitions %v", partitions)
	}
}
