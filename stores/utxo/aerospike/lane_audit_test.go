package aerospike_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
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
	store.LeaveSharedClientOpenOnClose()

	blobs := memory.New()
	store.SetExternalStore(blobs)

	fixtures := newTxFixtures(t)
	parent := lane.Pack(3, 77)
	mined := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100})
	_, err = store.Create(ctx, fixtures.tx, 100, mined, utxo.WithLanePosition(parent))
	require.NoError(t, err)

	// Children of fixtures.tx, each with its parent copy, through every store shape the audit
	// counts parents from: the inputs bin, the external transaction, the trimmed record's input
	// references, and a record stored without its body, which it cannot count.
	var made uint64

	child := func(on *teranode_aerospike.Store, spends *bt.Tx, outputs int, copied []uint64, opts ...utxo.CreateOption) *bt.Tx {
		made++

		tx := bt.NewTx()
		require.NoError(t, tx.From(spends.TxIDChainHash().String(), 0, spends.Outputs[0].LockingScript.String(), spends.Outputs[0].Satoshis))
		// Long enough that a trimmed copy, the outputs alone, is smaller than the transaction.
		tx.Inputs[0].UnlockingScript = bscript.NewFromBytes(bytes.Repeat([]byte{0x51}, 200))

		for i := 0; i < outputs; i++ {
			tx.AddOutput(&bt.Output{Satoshis: made, LockingScript: spends.Outputs[0].LockingScript})
		}

		opts = append(opts, mined, utxo.WithLanePosition(lane.Pack(3, 78)), utxo.WithParentLanePositions(copied))
		_, err := on.Create(ctx, tx, 100, opts...)
		require.NoError(t, err)

		return tx
	}

	belowCheckpoint := func(adjust func(*settings.Settings)) *teranode_aerospike.Store {
		below := test.CreateBaseTestSettings(t)
		params := *below.ChainCfgParams
		params.Checkpoints = []chaincfg.Checkpoint{{Height: 1000, Hash: &chainhash.Hash{}}}
		below.ChainCfgParams = &params
		adjust(below)

		other, err := teranode_aerospike.New(ctx, ulogger.TestLogger{}, below, &storeURL)
		require.NoError(t, err)
		other.SetExternalStore(blobs)
		other.LeaveSharedClientOpenOnClose()

		return other
	}
	skipping := belowCheckpoint(func(s *settings.Settings) { s.UtxoStore.SkipTxBodyBelowCheckpoint = true })
	external := belowCheckpoint(func(s *settings.Settings) {
		s.UtxoStore.ExternalizeAllTransactions = true
		s.UtxoStore.TrimExternalBelowCheckpoint = true
	})

	second := child(store, fixtures.tx, 3, []uint64{parent})        // present, sampled match; position 3:78
	child(store, fixtures.tx, 3, []uint64{parent, parent})          // two entries for one parent
	child(store, fixtures.tx, 3, []uint64{lane.Pack(3, 99)})        // present, sampled wrong
	child(store, fixtures.coinbaseTx, 3, []uint64{lane.Pack(1, 1)}) // its parent has no record

	// Children of two inputs, with copies in the order the store's writers build them
	// (utxo.ParentLanePositions): one entry short of two parents, one parent spent twice, two parents
	// in order, and two parents swapped.
	type outpoint struct {
		tx   *bt.Tx
		vout uint32
	}

	family := func(inputLanes []uint64, swap bool, short []uint64, ins ...outpoint) {
		made++

		tx := bt.NewTx()
		for _, in := range ins {
			require.NoError(t, tx.From(in.tx.TxIDChainHash().String(), in.vout, in.tx.Outputs[in.vout].LockingScript.String(), in.tx.Outputs[in.vout].Satoshis))
		}

		tx.AddOutput(&bt.Output{Satoshis: made, LockingScript: fixtures.tx.Outputs[0].LockingScript})

		copied := utxo.ParentLanePositions(tx, inputLanes)
		if swap {
			copied[0], copied[1] = copied[1], copied[0]
		}

		if short != nil {
			copied = short
		}

		_, err := store.Create(ctx, tx, 100, mined, utxo.WithLanePosition(lane.Pack(3, 78)), utxo.WithParentLanePositions(copied))
		require.NoError(t, err)
	}

	secondPosition := lane.Pack(3, 78)
	family(nil, false, []uint64{parent}, outpoint{fixtures.tx, 4}, outpoint{second, 0})                 // one entry short
	family([]uint64{parent, parent}, false, nil, outpoint{fixtures.tx, 3}, outpoint{fixtures.tx, 4})    // one parent twice
	family([]uint64{secondPosition, parent}, false, nil, outpoint{second, 1}, outpoint{fixtures.tx, 2}) // in order
	family([]uint64{secondPosition, parent}, true, nil, outpoint{second, 2}, outpoint{fixtures.tx, 3})  // swapped

	// A parent stored before lane positions: its record holds none, so its child's copy is unchecked.
	unpositioned := bt.NewTx()
	require.NoError(t, unpositioned.From(fixtures.tx.TxIDChainHash().String(), 1, fixtures.tx.Outputs[1].LockingScript.String(), fixtures.tx.Outputs[1].Satoshis))
	unpositioned.AddOutput(&bt.Output{Satoshis: fixtures.tx.Outputs[1].Satoshis / 2, LockingScript: fixtures.tx.Outputs[1].LockingScript})
	_, err = store.Create(ctx, unpositioned, 100, mined)
	require.NoError(t, err)
	child(store, unpositioned, 3, []uint64{lane.Pack(1, 2)})
	child(store, fixtures.tx, 130, []uint64{parent})              // external with a page, sampled match
	blobGone := child(external, fixtures.tx, 3, []uint64{parent}) // external, stored copy gone
	trimmed := child(external, fixtures.tx, 3, []uint64{parent, parent}, utxo.WithCheckpointProven())
	noBody := child(skipping, fixtures.tx, 3, []uint64{parent}, utxo.WithCheckpointProven())
	require.NoError(t, blobs.Del(ctx, blobGone.TxIDChainHash()[:], fileformat.FileTypeTx))

	recordBins := func(tx *bt.Tx) aerospike.BinMap {
		key, err := aerospike.NewKey(aerospikeNamespace, set, tx.TxIDChainHash()[:])
		require.NoError(t, err)
		rec, err := client.Get(nil, key)
		require.NoError(t, err)

		return rec.Bins
	}
	require.NotNil(t, recordBins(trimmed)[fields.Inputs.String()], "the trimmed record keeps its input references")
	require.Equal(t, true, recordBins(noBody)["noBody"], "the record is stored without its body")

	unspent := bytes.Repeat([]byte{1}, 32)
	spent := append(bytes.Repeat([]byte{2}, 32), bytes.Repeat([]byte{3}, 36)...)
	frozen := append(bytes.Repeat([]byte{4}, 32), bytes.Repeat([]byte{0xFF}, 36)...)

	slots := func(vs ...uint64) []byte { return lane.AppendPositions(nil, vs) }
	signed := func(v uint64) int64 { return lane.ToSigned(v) }

	txA, txB, txC, txD, txE, txF := chainhash.Hash{0xA}, chainhash.Hash{0xB}, chainhash.Hash{0xC}, chainhash.Hash{0xD}, chainhash.Hash{0xE}, chainhash.Hash{0xF}

	put := func(keySource []byte, bins aerospike.BinMap) {
		key, err := aerospike.NewKey(aerospikeNamespace, set, keySource)
		require.NoError(t, err)
		require.NoError(t, client.Put(nil, key, bins))
	}

	put(txA[:], aerospike.BinMap{
		fields.TxID.String():                  txA[:],
		fields.IsCoinbase.String():            false,
		fields.BlockIDs.String():              []interface{}{11, int64(math.MaxUint32)}, // the largest block ID is readable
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
	// B's block IDs hold a value that is not an integer, and D's one past uint32.
	put(txB[:], aerospike.BinMap{
		fields.TxID.String():       txB[:],
		fields.IsCoinbase.String(): false,
		fields.BlockIDs.String():   []interface{}{11, "eleven"},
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
		fields.BlockIDs.String():              []interface{}{99, int64(1) << 40},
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
	// E's page holds a position its master does not; F's page has no master left.
	put(uaerospike.CalculateKeySourceInternal(&txE, 1), aerospike.BinMap{
		fields.TxID.String():         txE[:],
		fields.LanePosition.String(): signed(lane.Pack(3, 8)),
	})
	put(uaerospike.CalculateKeySourceInternal(&txF, 1), aerospike.BinMap{
		fields.TxID.String():         txF[:],
		fields.LanePosition.String(): signed(lane.Pack(3, 9)),
	})
	// G, H, I and J hold a parent copy beside inputs that cannot be read: an input that is not bytes,
	// one that does not parse, a trimmed reference of the wrong length, and an external copy that
	// does not parse.
	txG, txH, txI, txJ := chainhash.Hash{0x10}, chainhash.Hash{0x11}, chainhash.Hash{0x12}, chainhash.Hash{0x13}
	for i, unreadable := range []struct {
		txid     chainhash.Hash
		external bool
		inputs   interface{}
	}{
		{txG, false, []interface{}{"not bytes"}},
		{txH, false, []interface{}{[]byte{1, 2, 3}}},
		{txI, true, []interface{}{[]byte{1, 2, 3}}},
		{txJ, true, nil},
	} {
		bins := aerospike.BinMap{
			fields.TxID.String():                unreadable.txid[:],
			fields.IsCoinbase.String():          false,
			fields.BlockIDs.String():            []interface{}{11},
			fields.LanePosition.String():        signed(lane.Pack(3, uint64(30+i))),
			fields.ParentLanePositions.String(): []interface{}{signed(lane.Pack(3, 5))},
			fields.External.String():            unreadable.external,
		}
		if unreadable.inputs != nil {
			bins[fields.Inputs.String()] = unreadable.inputs
		}

		put(unreadable.txid[:], bins)
	}
	require.NoError(t, blobs.Set(ctx, txJ[:], fileformat.FileTypeTx, []byte{1, 2, 3}))

	// K, stored without its inputs (the noBody marker) and with no parent copy, needs none. B has no
	// inputs either but no marker, so its missing copy stays a gap.
	txK := chainhash.Hash{0x14}
	put(txK[:], aerospike.BinMap{
		fields.TxID.String():       txK[:],
		fields.IsCoinbase.String(): false,
		"noBody":                   true,
	})

	// The scan names its bins, so a record holding none of them never reaches the audit.
	put([]byte("not a transaction"), aerospike.BinMap{"other": 1})
	put([]byte("no txid"), aerospike.BinMap{"other": 1, fields.BlockIDs.String(): []interface{}{11}})
	// Numbering's bins are read only when numbering: without it this record holds none the scan names.
	put([]byte("heights only"), aerospike.BinMap{"other": 1, fields.BlockHeights.String(): []interface{}{100}, fields.SubtreeIdxs.String(): []interface{}{0}})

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
		teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 8, External: blobs, ParentSamples: 100, Progress: func(int, int64) { progressed++ }})
	require.NoError(t, err)
	require.Equal(t, 4096, progressed)

	require.Equal(t, map[audit.Count]int64{
		audit.OwnLane:                  21, // A, D, E, G to J and the created records with a position
		audit.OwnNone:                  3,  // B, K and the unpositioned parent
		audit.OwnCoinbaseLane:          1,  // C
		audit.CoverQueued:              20, // A, C, G to J and the created records with a position
		audit.CoverNoOwn:               3,  // B, K and the unpositioned parent
		audit.CoverOffMain:             2,  // D and E
		audit.ParentsPresent:           8,  // the children with one entry for each distinct parent, inline and external
		audit.ParentsUncounted:         3,  // A, whose record keeps no inputs, the child whose stored copy is gone, and the body-less child
		audit.ParentsMissing:           3,  // B and the two parents
		audit.ParentsNotNeededBodyless: 1,  // K
		audit.ParentsNotApplicable:     1,  // C
		audit.ParentsMalformed:         9,  // D, E, G to J, the inline and trimmed children with two entries for one parent, and the one short of a parent
		audit.ParentsSampleMatch:       4,
		audit.ParentsSampleWrong:       2,
		audit.ParentsSampleUnchecked:   2, // the children of a coinbase the store never held and of the unpositioned parent
		audit.SlotPosition:             2, // A and its page
		audit.SlotCheckpoint:           1,
		audit.SlotConversionMarker:     1, // A's page
		audit.SlotFrozen:               1,
		audit.SlotEmpty:                1, // B
		audit.SlotUnreadable:           3, // D, its page and E
		audit.OwedMoves:                2,
		audit.PageWithOwn:              4, // A's, the 130-output child's, E's and F's
		audit.PageOwnWrong:             1, // E's
		audit.PageNoMaster:             1, // F's
		audit.PageWithoutOwn:           2,
		audit.PageInvalidOwn:           1,
		audit.Unrecognised:             1,
		audit.BlockIDsUnreadable:       2, // B and D
	}, tally.Counts)
	require.Equal(t, map[string]int64{"aerospike master record": 25}, tally.Kinds)
	require.Equal(t, map[uint8]int64{3: 21, lane.CoinbaseLane: 1}, tally.Lanes)
	require.Equal(t, int64(18), tally.Faults())

	// A point read that fails is counted, and the scan goes on: with a read policy that times out
	// at once, given or as the client's default for a nil one, no page is compared with its master
	// and no sampled parent is checked.
	failing := aerospike.NewPolicy()
	failing.TotalTimeout = time.Nanosecond
	failing.MaxRetries = 0

	for _, policyFrom := range []struct {
		name          string
		given, client *aerospike.BasePolicy
	}{{"given", failing, client.DefaultPolicy}, {"client default", nil, failing}} {
		saved := client.DefaultPolicy
		client.DefaultPolicy = policyFrom.client

		unread, err := teranode_aerospike.AuditLaneCoverage(ctx, client, namespace, set,
			audit.NewChain([]audit.Block{{ID: 11, Height: 100, MinedSet: true}}, 0),
			teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 8, External: blobs, ParentSamples: 100, ReadPolicy: policyFrom.given})
		client.DefaultPolicy = saved
		require.NoError(t, err, policyFrom.name)

		for count, want := range map[audit.Count]int64{
			audit.PageMasterUnread: 4, audit.PageOwnWrong: 0, audit.PageNoMaster: 0,
			audit.ParentsSampleUnread: 8, audit.ParentsSampleMatch: 0, audit.ParentsSampleWrong: 0, audit.ParentsSampleUnchecked: 0,
		} {
			require.Equal(t, want, unread.Counts[count], policyFrom.name+": "+string(count))
		}

		require.Equal(t, int64(12), unread.Incomplete(), policyFrom.name)
		require.Contains(t, unread.ReadFailure, "could not read the record", policyFrom.name)
	}

	// An external transaction the audit cannot read stops it: with no store to read from, and with
	// a read that fails other than by finding nothing.
	for _, blobsFor := range []struct {
		name  string
		blobs teranode_aerospike.LaneAuditBlobs
		want  string
	}{
		{"none", nil, "no external store"},
		{"failing", failingBlobs{}, "could not read external transaction"},
		{"failing part way", failingBlobs{partWay: true}, "could not read external transaction"},
		{"corrupt", failingBlobs{corrupt: true}, ""},
	} {
		got, err := teranode_aerospike.AuditLaneCoverage(ctx, client, namespace, set, audit.NewChain(nil, 0),
			teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 8, External: blobsFor.blobs})
		if blobsFor.want == "" {
			// A stored copy the store reports as corrupt is counted as malformed, not a failed read:
			// every external copy without input references, so more than the run above.
			require.NoError(t, err, blobsFor.name)
			require.Greater(t, got.Counts[audit.ParentsMalformed], tally.Counts[audit.ParentsMalformed], blobsFor.name)

			continue
		}

		require.ErrorContains(t, err, blobsFor.want, blobsFor.name)
	}

	// A scan that fails in a worker fails the audit.
	_, err = teranode_aerospike.AuditLaneCoverage(ctx, client, "no-such-namespace", set, audit.NewChain(nil, 0),
		teranode_aerospike.LaneAuditOptions{Partitions: partitions[:8], Workers: 2})
	require.ErrorContains(t, err, "partition")
	require.NotErrorIs(t, err, context.Canceled, "the worker's own error, not the cancel it caused")
}

// One scan audits the store and writes its numbering. Each record without a position takes one in
// its block, by subtree then txid, or in the suffix; positioned records, coinbases and pages take
// none; and the reserved lanes hold only what a coinbase or a recorded conversion segment explains.
func TestAuditLaneCoverageNumbersTheStore(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	client, _, ctx, cleanup, sharedURL := initAerospikeWithURL(t, tSettings, ulogger.TestLogger{}, nil)
	t.Cleanup(cleanup)

	set := fmt.Sprintf("lanenumber%d", time.Now().UnixNano()%1_000_000_000)

	storeURL := *sharedURL
	query := storeURL.Query()
	query.Set("set", set)
	storeURL.RawQuery = query.Encode()

	put := func(keySource []byte, bins aerospike.BinMap) {
		key, err := aerospike.NewKey(aerospikeNamespace, set, keySource)
		require.NoError(t, err)
		require.NoError(t, client.Put(nil, key, bins))
	}

	spent := append(bytes.Repeat([]byte{2}, 32), bytes.Repeat([]byte{3}, 36)...)
	signed := func(v uint64) int64 { return lane.ToSigned(v) }
	slots := func(vs ...uint64) []byte { return lane.AppendPositions(nil, vs) }
	list := func(vs ...int) []interface{} {
		out := make([]interface{}, len(vs))
		for i, v := range vs {
			out[i] = v
		}

		return out
	}

	record := func(txid chainhash.Hash, coinbase bool, own uint64, ids, heights, subtrees []interface{}, more aerospike.BinMap) {
		bins := aerospike.BinMap{fields.TxID.String(): txid[:], fields.IsCoinbase.String(): coinbase}
		if ids != nil {
			bins[fields.BlockIDs.String()], bins[fields.BlockHeights.String()], bins[fields.SubtreeIdxs.String()] = ids, heights, subtrees
		}

		if own != lane.None {
			bins[fields.LanePosition.String()] = signed(own)
		}

		for k, v := range more {
			bins[k] = v
		}

		put(txid[:], bins)
	}

	// Block 11 at height 100, 12 at 101 and 13 at 102 are the main chain; 99 is off it.
	paged, second, third, seeded, unmined, offMain := chainhash.Hash{0x10}, chainhash.Hash{0x20}, chainhash.Hash{0x30}, chainhash.Hash{0x40}, chainhash.Hash{0x50}, chainhash.Hash{0x60}
	positioned, coinbase, coinbaseNoPosition, unreadable := chainhash.Hash{0x70}, chainhash.Hash{0x80}, chainhash.Hash{0x90}, chainhash.Hash{0xA0}
	numbered, outside, slotted, rewound := chainhash.Hash{0xB0}, chainhash.Hash{0xC0}, chainhash.Hash{0xD0}, chainhash.Hash{0x71}
	parentOutside := chainhash.Hash{0xE0}

	// The paged parent's spender was pruned: its slot is spent and holds no position. Its page is
	// not numbered again.
	record(paged, false, lane.None, list(11), list(100), list(1), aerospike.BinMap{fields.Utxos.String(): []interface{}{spent}})
	put(uaerospike.CalculateKeySourceInternal(&paged, 1), aerospike.BinMap{fields.TxID.String(): paged[:], fields.Utxos.String(): []interface{}{spent}})
	record(second, false, lane.None, list(11), list(100), list(0), nil)
	record(third, false, lane.None, list(12), list(101), list(0), nil)
	record(seeded, false, lane.None, list(0), list(101), list(0), nil) // a seeded record: block ID 0 at its height
	record(unmined, false, lane.None, nil, nil, nil, nil)
	record(offMain, false, lane.None, list(99), list(100), list(0), nil)
	record(positioned, false, lane.Pack(3, 5), list(11), list(100), list(0), nil)
	record(rewound, false, lane.Pack(3, 9), list(11), list(100, 101), list(0, 0), nil) // a rewind trimmed only its block IDs
	// The two 2010 coinbases: each is in two blocks; one holds its position at the second.
	record(coinbase, true, lane.CoinbasePosition(13), list(11, 13), list(100, 102), list(0, 0), nil)
	record(coinbaseNoPosition, true, lane.None, list(12, 13), list(101, 102), list(0, 0), nil)
	record(unreadable, false, lane.None, list(11), nil, nil, nil) // block IDs with no heights or subtrees
	// Lane 255 positions inside and outside segment 1, and spent slots in both reserved lanes.
	record(numbered, false, lane.Pack(lane.BackfillLane, 6), list(11), list(100), list(0), nil)
	record(outside, false, lane.Pack(lane.BackfillLane, 11), list(11), list(100), list(0), nil)
	record(slotted, false, lane.Pack(3, 7), list(11), list(100), list(0), aerospike.BinMap{
		fields.Utxos.String():                 []interface{}{spent, spent, spent, spent},
		fields.SpendingLanePositions.String(): slots(lane.Pack(lane.CoinbaseLane, 11), lane.Pack(lane.BackfillLane, 12), lane.Pack(lane.BackfillLane, 3), lane.CheckpointSpender),
	})
	// A parent copy naming 255:12, outside segment 1.
	record(parentOutside, false, lane.Pack(3, 8), list(11), list(100), list(0), aerospike.BinMap{
		fields.ParentLanePositions.String(): []interface{}{signed(lane.Pack(lane.BackfillLane, 12))},
	})

	chain := audit.NewChain([]audit.Block{{ID: 1, Height: 0}, {ID: 11, Height: 100, Hash: chainhash.Hash{11}}, {ID: 12, Height: 101, Hash: chainhash.Hash{12}}, {ID: 13, Height: 102, Hash: chainhash.Hash{13}}}, 0)
	chain.Namespace = &audit.Namespace{Segments: []lane.ConversionSegment{{ID: 1, First: 2, PrefixLast: 10, Last: 10}}}

	partitions := make([]int, 4096)
	for i := range partitions {
		partitions[i] = i
	}

	dir := t.TempDir()

	index, err := backfill.OpenSourceIndex(filepath.Join(dir, "index"))
	require.NoError(t, err)

	defer func() { require.NoError(t, index.Close()) }()

	tally, err := teranode_aerospike.AuditLaneCoverage(ctx, client, aerospikeNamespace, set, chain,
		teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 8, Numbering: index})
	require.NoError(t, err)

	for count, want := range map[audit.Count]int64{
		audit.NumberInBlock:        4, // the paged parent, second, third and the seeded record
		audit.NumberInSuffix:       2, // unmined and off the main chain
		audit.NumberCoinbase:       1,
		audit.NumberBinsUnreadable: 1,
		audit.OwnConversionLane:    1,
		audit.OwnConversionUnknown: 1,
		audit.SlotCoinbaseLane:     1,
		audit.SlotConversionOut:    1,
		audit.SlotPosition:         1, // the spender at 255:3, inside segment 1
		audit.SlotCheckpoint:       1,
		audit.SlotEmpty:            2, // the paged parent and its page: the spender was pruned
		audit.ParentsConversionOut: 1,
		audit.PageWithoutOwn:       1,
	} {
		require.Equal(t, want, tally.Counts[count], "%s; counts %v", count, tally.Counts)
	}

	tip := backfill.Header{Segment: 2, First: 11, SourceTipBlockID: 13, SourceTipHash: chainhash.Hash{13}}
	path := filepath.Join(dir, "manifest")

	m, err := backfill.CreateManifest(path, tip)
	require.NoError(t, err)

	seg, err := index.Number(ctx, m, chain, backfill.MemorySeen{})
	require.NoError(t, err)
	require.Equal(t, uint64(14), seg.PrefixLast)
	require.Equal(t, uint64(16), seg.Last)

	require.Equal(t, []lane.ConversionBlock{
		{Seq: 0, BlockID: 11, Height: 100, First: 11, Count: 2},
		{Seq: 1, BlockID: 12, Height: 101, First: 13, Count: 2},
	}, m.Blocks())

	inBlock11, err := m.BlockTxIDs(0)
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{second, paged}, inBlock11, "subtree 0 before subtree 1")

	inBlock12, err := m.BlockTxIDs(1)
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{third, seeded}, inBlock12, "txid order within a subtree")

	suffix, _, err := m.SuffixTxIDs()
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{unmined, offMain}, suffix)
	require.NoError(t, m.Close())

	// A run cut while writing a block record continues it to the same file.
	whole, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(path, int64(len(whole)/2)))

	m, err = backfill.ResumeManifest(path)
	require.NoError(t, err)

	_, err = index.Number(ctx, m, chain, backfill.MemorySeen{})
	require.NoError(t, err)
	require.NoError(t, m.Close())

	again, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, whole, again)

	t.Run("final numbering commit failure", func(t *testing.T) {
		failed, err := backfill.OpenSourceIndex(filepath.Join(dir, "failed-index"))
		require.NoError(t, err)
		t.Cleanup(func() { require.Error(t, failed.Close()) })

		failed.FailWritesForTest(syscall.ENOSPC)
		_, err = teranode_aerospike.AuditLaneCoverage(ctx, client, aerospikeNamespace, set, chain,
			teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 8, Numbering: failed})
		require.ErrorContains(t, err, "no space left on device")
	})
}

// failingBlobs is an external store whose every read fails: at the open, partWay through the
// stream, or on a corrupt stored copy.
type failingBlobs struct{ partWay, corrupt bool }

func (f failingBlobs) GetIoReader(context.Context, []byte, fileformat.FileType, ...options.FileOption) (io.ReadCloser, error) {
	if f.corrupt {
		return nil, errors.NewStorageError("missing or invalid header", errors.NewBlobCorruptError("header unreadable"))
	}

	if f.partWay {
		return io.NopCloser(io.MultiReader(bytes.NewReader([]byte{1, 0}), iotest.ErrReader(io.ErrClosedPipe))), nil
	}

	return nil, errors.NewStorageError("the disk is gone")
}

func TestLaneAuditTargetDefaultsTheSet(t *testing.T) {
	u, err := url.Parse("aerospike://host:3000/utxo-store")
	require.NoError(t, err)

	// The external store is the one the URL names, opened as New opens it.
	for query, wantErr := range map[string]string{"?externalStore=memory://": "", "?externalStore=nosuch://x": "nosuch"} {
		withExternal, err := url.Parse(u.String() + query)
		require.NoError(t, err)

		blobs, err := teranode_aerospike.LaneAuditExternalStore(ulogger.TestLogger{}, withExternal, test.CreateBaseTestSettings(t))
		if wantErr != "" {
			require.ErrorContains(t, err, wantErr)
			continue
		}

		require.NoError(t, err)
		require.NoError(t, blobs.Close(context.Background()))
	}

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

// A store written at shadow by its own creates, spends and mined step needs nothing numbered, so an
// empty segment may complete it. A spend made without the spender's position, as one at off is,
// leaves the slot empty and blocks completion.
func TestAuditLaneCoverageOfAStoreSyncedAtShadow(t *testing.T) {
	client, store, ctx, storeURL := initAerospikeOnOwnSet(t, test.CreateBaseTestSettings(t))
	set := store.GetName()

	parent := laneParent(t, 61, 2)
	_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(3, 5)), utxo.WithParentLanePositions([]uint64{lane.Pack(2, 1)}))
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

	namespace, _, err := teranode_aerospike.LaneAuditTarget(storeURL)
	require.NoError(t, err)

	gaps := func() (*audit.Tally, []audit.Gap) {
		dir := t.TempDir()

		index, err := backfill.OpenSourceIndex(filepath.Join(dir, "index"))
		require.NoError(t, err)

		defer func() { require.NoError(t, index.Close()) }()

		chain := audit.NewChain([]audit.Block{{ID: 1, Height: 0}, {ID: 11, Height: 100, MinedSet: true}}, 0)
		tally, err := teranode_aerospike.AuditLaneCoverage(ctx, client, namespace, set, chain,
			teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 8, ParentSamples: 20, Numbering: index})
		require.NoError(t, err)

		// The store numbers nothing: its manifest is an empty segment's.
		m, err := backfill.CreateManifest(filepath.Join(dir, "m"), backfill.Header{Segment: 1, First: lane.BackfillFirstPosition, SourceTipBlockID: 11})
		require.NoError(t, err)

		seg, err := index.Number(ctx, m, chain, backfill.MemorySeen{})
		require.NoError(t, err)
		require.Equal(t, lane.BackfillFirstPosition-1, seg.Last, "an empty segment")
		require.NoError(t, m.Close())

		_, err = audit.Compare(ctx, laneAuditRowSource{11: {3: {5, 6}}}, tally, 0)
		require.NoError(t, err)

		found, err := tally.EmptySegmentGaps()
		require.NoError(t, err)

		return tally, found
	}

	tally, found := gaps()
	require.Empty(t, found, "counts %v", tally.Counts)
	require.Equal(t, int64(2), tally.Counts[audit.SlotPosition], "both spent slots hold the spender's position")
	require.Equal(t, int64(2), tally.Counts[audit.CoverCovered])

	// Unspend, then spend again without the spender's position.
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

// A scan starts as many workers as it is given, at least one, and no more than its partitions: none
// for an empty list.
func TestLaneAuditWorkerCount(t *testing.T) {
	for _, c := range []struct{ workers, partitions, want int }{
		{workers: 8, partitions: 4096, want: 8},
		{workers: 10_000, partitions: 1, want: 1},
		{workers: 0, partitions: 3, want: 1},
		{workers: -2, partitions: 3, want: 1},
		{workers: 8, partitions: 0, want: 0},
	} {
		require.Equal(t, c.want, teranode_aerospike.LaneAuditWorkerCount(c.workers, c.partitions), "%+v", c)
	}
}

// A node's answer counts only when it says how many objects the set holds: a missing or error answer,
// or a set answer without a valid count, is an error rather than an empty set.
func TestCountSetReadsEachNodesAnswer(t *testing.T) {
	const stableCommand, setCommand, nsCommand = "cluster-stable:size=2;ignore-migrations=false;namespace=test", "sets/test/utxos", "namespace/test"

	node := func(set, ns string) map[string]string {
		return map[string]string{stableCommand: "C4B26F9C1E8A", setCommand: set, nsCommand: ns}
	}
	one := func(info map[string]string) []map[string]string { return []map[string]string{info} }

	for _, tc := range []struct {
		name       string
		answers    []map[string]string
		wantErr    bool
		wantCount  int
		wantCopies int
	}{
		{name: "objects and copies", answers: one(node("objects=3:tombstones=0;", "effective_replication_factor=2;x=1")), wantCount: 3, wantCopies: 2},
		{name: "a set never written", answers: one(node("", "effective_replication_factor=1")), wantCopies: 1},
		{name: "a set never written, answered with a semicolon", answers: one(node(";", "effective_replication_factor=1")), wantCopies: 1},
		{name: "pairs split by semicolons", answers: one(node("tombstones=0;objects=4", "effective_replication_factor=1")), wantCount: 4, wantCopies: 1},
		{name: "no replication factor", answers: one(node("objects=1", "x=1")), wantCount: 1, wantCopies: 1},
		{name: "nodes summed, the smallest replication factor kept", answers: []map[string]string{node("objects=2", "effective_replication_factor=2"), node("objects=1", "effective_replication_factor=1")}, wantCount: 3, wantCopies: 1},
		{name: "the smallest replication factor kept whichever node answers first", answers: []map[string]string{node("objects=1", "effective_replication_factor=1"), node("objects=2", "effective_replication_factor=2")}, wantCount: 3, wantCopies: 1},
		{name: "a node migrating", answers: []map[string]string{node("objects=2", "effective_replication_factor=2"), {stableCommand: "ERROR::unstable-cluster", setCommand: "objects=0", nsCommand: "effective_replication_factor=2"}}, wantErr: true},
		{name: "a node with no settled answer", answers: one(map[string]string{setCommand: "objects=0", nsCommand: "effective_replication_factor=1"}), wantErr: true},
		{name: "a node with an empty settled answer", answers: one(map[string]string{stableCommand: " ", setCommand: "objects=0", nsCommand: "effective_replication_factor=1"}), wantErr: true},
		{name: "no set answer", answers: one(map[string]string{stableCommand: "C4", nsCommand: "effective_replication_factor=1"}), wantErr: true},
		{name: "an error set answer", answers: one(node("ERROR:80:not authenticated", "effective_replication_factor=1")), wantErr: true},
		{name: "no namespace answer", answers: one(map[string]string{stableCommand: "C4", setCommand: "objects=1"}), wantErr: true},
		{name: "an error namespace answer", answers: one(node("objects=1", "ERROR:81:role violation")), wantErr: true},
		{name: "a set answer without a count", answers: one(node("tombstones=0", "effective_replication_factor=1")), wantErr: true},
		{name: "a negative count", answers: one(node("objects=-1", "effective_replication_factor=1")), wantErr: true},
		{name: "a count that is not a number", answers: one(node("objects=many", "effective_replication_factor=1")), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			count, copies, err := teranode_aerospike.CountSet(tc.answers, stableCommand, setCommand, nsCommand)
			if tc.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.wantCount, count)
			require.Equal(t, tc.wantCopies, copies)
		})
	}
}

// A node starting from nothing needs the UTXO set shown empty from its object count alone: the
// health check's own record does not count, a transaction record does.
func TestHoldsNoRecordsCountsTheSet(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	client, store, ctx, _ := initAerospikeOnOwnSet(t, tSettings)
	teranode_aerospike.ShortenHoldsNoRecordsWait(t, 3, 10*time.Millisecond)

	empty, err := store.HoldsNoRecords(ctx)
	require.NoError(t, err)
	require.True(t, empty, "a set never written holds nothing")

	bounded, cancelBounded := context.WithTimeout(ctx, time.Minute)
	defer cancelBounded()

	empty, err = store.HoldsNoRecords(bounded)
	require.NoError(t, err)
	require.True(t, empty, "the same within a deadline")

	// A cancelled check sends nothing to the cluster, and one cancelled mid-count stops there.
	var steps []string

	teranode_aerospike.OnHoldsNoRecordsStep(t, func(step string) { steps = append(steps, step) })

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	_, err = store.HoldsNoRecords(cancelled)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, steps, "no count started")

	midCount, cancelMidCount := context.WithCancel(ctx)
	defer cancelMidCount()

	teranode_aerospike.OnHoldsNoRecordsStep(t, func(step string) {
		if step == "counting" {
			cancelMidCount()
		}
	})

	_, err = store.HoldsNoRecords(midCount)
	require.ErrorIs(t, err, context.Canceled)

	teranode_aerospike.OnHoldsNoRecordsStep(t, func(string) {})

	// A starting process's probe record, gone by the next read, is no transaction.
	namespace, set := store.NamespaceAndSet()
	probe, err := aerospike.NewKey(namespace, set, "probe")
	require.NoError(t, err)
	require.NoError(t, client.Put(nil, probe, aerospike.BinMap{"probe": 1}))

	teranode_aerospike.BetweenHoldsNoRecordsReads(t, func() {
		_, _ = client.Delete(nil, probe)
	})

	empty, err = store.HoldsNoRecords(ctx)
	require.NoError(t, err)
	require.True(t, empty, "the probe record went before the next read")

	_, _, err = store.Health(ctx, false)
	require.NoError(t, err)

	empty, err = store.HoldsNoRecords(ctx)
	require.NoError(t, err)
	require.True(t, empty, "the health check's record is no transaction")

	_, err = store.Create(ctx, laneParent(t, 62, 1), 100)
	require.NoError(t, err)

	empty, err = store.HoldsNoRecords(ctx)
	require.NoError(t, err)
	require.False(t, empty)

	// A health record gone before the count is not allowed for the transaction the count finds.
	health, err := aerospike.NewKey(namespace, set, "key")
	require.NoError(t, err)

	teranode_aerospike.OnHoldsNoRecordsStep(t, func(step string) {
		if step == "counting" {
			_, _ = client.Delete(nil, health)
		}
	})

	empty, err = store.HoldsNoRecords(ctx)
	require.NoError(t, err)
	require.False(t, empty, "the health record went before the count")

	// With no health record, one transaction record is not allowed for it, nor for one written
	// after the count.
	bareClient, bare, ctx, _ := initAerospikeOnOwnSet(t, tSettings)

	_, err = bare.Create(ctx, laneParent(t, 62, 1), 100)
	require.NoError(t, err)

	teranode_aerospike.OnHoldsNoRecordsStep(t, func(string) {})

	empty, err = bare.HoldsNoRecords(ctx)
	require.NoError(t, err)
	require.False(t, empty)

	teranode_aerospike.OnHoldsNoRecordsStep(t, func(step string) {
		if step == "counted" {
			_, _, _ = bare.Health(ctx, false)
		}
	})

	empty, err = bare.HoldsNoRecords(ctx)
	require.NoError(t, err)
	require.False(t, empty, "the health record came after the count")

	// Far more objects than probe records could explain answer on the first read.
	teranode_aerospike.OnHoldsNoRecordsStep(t, func(string) {})

	bareNamespace, bareSet := bare.NamespaceAndSet()
	for i := range 20 {
		key, keyErr := aerospike.NewKey(bareNamespace, bareSet, fmt.Sprintf("record-%d", i))
		require.NoError(t, keyErr)
		require.NoError(t, bareClient.Put(nil, key, aerospike.BinMap{"n": i}))
	}

	waits := 0
	teranode_aerospike.BetweenHoldsNoRecordsReads(t, func() { waits++ })

	empty, err = bare.HoldsNoRecords(ctx)
	require.NoError(t, err)
	require.False(t, empty)
	require.Zero(t, waits, "no second read")

	// A wait between reads that ends in cancellation ends the check.
	slackClient, slack, ctx, _ := initAerospikeOnOwnSet(t, tSettings)

	slackNamespace, slackSet := slack.NamespaceAndSet()
	lingering, err := aerospike.NewKey(slackNamespace, slackSet, "lingering")
	require.NoError(t, err)
	require.NoError(t, slackClient.Put(nil, lingering, aerospike.BinMap{"n": 1}))

	teranode_aerospike.FailBetweenHoldsNoRecordsReads(t, context.Canceled)

	_, err = slack.HoldsNoRecords(ctx)
	require.ErrorIs(t, err, context.Canceled)
}
