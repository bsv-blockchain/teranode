package pruner

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	aeroTest "github.com/bsv-blockchain/testcontainers-aerospike-go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// laneMetric reads one series of a lane pruner counter from the default registry, 0 when absent.
func laneMetric(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != name {
			continue
		}

	metrics:
		for _, m := range f.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}

			for k, v := range labels {
				if got[k] != v {
					continue metrics
				}
			}

			return m.GetCounter().GetValue()
		}
	}

	return 0
}

func laneVerdicts(t *testing.T, today, lanes, reason string) float64 {
	return laneMetric(t, "teranode_lane_pruner_verdicts_total", map[string]string{
		"store": lanereader.PruneStoreAerospike, "today": today, "lanes": lanes, "reason": reason})
}

func lanePageReads(t *testing.T) float64 {
	return laneMetric(t, "teranode_lane_pruner_extra_reads_total", map[string]string{"store": lanereader.PruneStoreAerospike, "kind": "page"})
}

// laneTestIndex is a main chain of heights 1 to 300, block ID = height, each block taking one filler
// position in lane 250 so no block lacks rows, and block h also taking took[h]; and for each height h
// in forks a block off the main chain, ID 10,000 + h, on block h-1, taking forks[h]. Settle depth 100,
// so blocks at or below 200 are folded into the floors.
func laneTestIndex(t testing.TB, took, forks map[uint32][]uint64) *lane.Index {
	t.Helper()

	hash := func(id uint32) chainhash.Hash {
		var h chainhash.Hash
		binary.LittleEndian.PutUint32(h[:], id)
		h[31] = 3

		return h
	}

	idx := lane.NewIndex(100)

	for h := uint32(1); h <= 300; h++ {
		byLane := map[uint8]*roaring64.Bitmap{250: roaring64.BitmapOf(uint64(h))}

		for _, p := range took[h] {
			l, pos := lane.Unpack(p)
			if byLane[l] == nil {
				byLane[l] = roaring64.New()
			}

			byLane[l].Add(pos)
		}

		var rows []lane.MapRow

		for l, bm := range byLane {
			r, err := lane.BuildMapRows(l, bm)
			require.NoError(t, err)

			rows = append(rows, r...)
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: h, Height: h, Hash: hash(h), Parent: hash(h - 1)}, rows))
	}

	for h, positions := range forks {
		bm := roaring64.New()

		var rows []lane.MapRow

		for _, p := range positions {
			l, pos := lane.Unpack(p)
			bm.Clear()
			bm.Add(pos)

			r, err := lane.BuildMapRows(l, bm)
			require.NoError(t, err)

			rows = append(rows, r...)
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 10_000 + h, Height: h, Hash: hash(10_000 + h), Parent: hash(h - 1)}, rows))
	}

	require.NoError(t, idx.SetTip(hash(300)))

	return idx
}

// spentUtxo is a utxos-bin entry spent by spender's input 0; unspentUtxo one not spent.
func spentUtxo(seed string, spender chainhash.Hash) []byte {
	h := chainhash.HashH([]byte(seed))

	b := make([]byte, 0, 68)
	b = append(b, h[:]...)
	b = append(b, spender[:]...)

	return append(b, 0, 0, 0, 0)
}

func slotPositions(positions ...uint64) []byte {
	return lane.AppendPositions(nil, positions)
}

func installLaneIndex(t testing.TB, idx *lane.Index) {
	t.Helper()

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })
}

// Positions: parents in lane 7, spenders in lane 9.
var (
	laneSettledParent = lane.Pack(7, 500) // block 150: below the floor
	laneSettled       = lane.Pack(9, 40)  // block 190: below the floor
	laneShallow       = lane.Pack(9, 41)  // block 250: 50 deep
	laneUnmined       = lane.Pack(9, 99)  // no block
	laneUnminedParent = lane.Pack(7, 900) // no block
	laneForkOnly      = lane.Pack(9, 77)  // only fork block 10,250
)

func laneIndexForTests(t testing.TB) *lane.Index {
	return laneTestIndex(t, map[uint32][]uint64{
		150: {laneSettledParent},
		190: {laneSettled},
		250: {laneShallow},
		// Lane 7 and 9 also hold positions above the ones judged unmined, so those are unmined, not
		// older than the index.
		260: {lane.Pack(7, 1000), lane.Pack(9, 1000)},
	}, map[uint32][]uint64{250: {laneForkOnly}})
}

// TestLaneShadowJudgesEveryDecisionOnAerospike runs the pruner over real records at shadow and checks
// each record's verdict is counted beside today's decision, a paged parent once with its page's slots.
func TestLaneShadowJudgesEveryDecisionOnAerospike(t *testing.T) {
	ctx := context.Background()

	container, err := aeroTest.RunContainer(ctx, aeroTest.WithImage(test.AerospikeImage))
	test.SkipIfContainerUnavailable(t, err)

	t.Cleanup(func() { require.NoError(t, container.Terminate(ctx)) })

	host, err := container.Host(ctx)
	require.NoError(t, err)

	port, err := container.ServicePort(ctx)
	require.NoError(t, err)

	client, err := uaerospike.NewClient(host, port)
	require.NoError(t, err)

	namespace, set := "test", "test"

	tSettings := createTestSettings()
	tSettings.GlobalBlockHeightRetention = 288
	// One worker and one chunk, so the paged parent's page is still there when its master is judged.
	// With several workers, another may delete the page first, and the master counts spender_unread
	// (TestLaneShadowUnreadPage).
	tSettings.Pruner.UTXOPartitionQueries = 1
	tSettings.Pruner.UTXOChunkSize = 1000

	var (
		movesMu sync.Mutex
		moves   []OwedSlot
	)

	service, err := NewService(tSettings, Options{
		Logger:        ulogger.New("test"),
		Client:        client,
		ExternalStore: memory.New(),
		Namespace:     namespace,
		Set:           set,
		IndexWaiter:   &MockIndexWaiter{Client: client, Namespace: namespace, Set: set},
		MoveOwedSlots: func(_ context.Context, owed []OwedSlot) error {
			movesMu.Lock()
			defer movesMu.Unlock()

			moves = append(moves, owed...)

			return nil
		},
	})
	require.NoError(t, err)

	service.Start(ctx)
	require.Eventually(t, service.indexReady.Load, 30*time.Second, 100*time.Millisecond, "delete_at_height index not ready")

	installLaneIndex(t, laneIndexForTests(t))

	const pruneHeight = 5

	writePolicy := aerospike.NewWritePolicy(0, 0)

	put := func(name string, num uint32, bins aerospike.BinMap) *aerospike.Key {
		txID := chainhash.HashH([]byte(name))
		key, kerr := aerospike.NewKey(namespace, set, uaerospike.CalculateKeySourceInternal(&txID, num))
		require.NoError(t, kerr)

		bins[fields.TxID.String()] = txID.CloneBytes()
		bins[fields.DeleteAtHeight.String()] = pruneHeight
		require.NoError(t, client.Put(writePolicy, key, bins))

		return key
	}

	signed := func(p uint64) int { return int(lane.ToSigned(p)) }

	spenderA := chainhash.HashH([]byte("spender a"))
	spenderB := chainhash.HashH([]byte("spender b"))

	utxos, slots, lanePos, spent := fields.Utxos.String(), fields.SpendingLanePositions.String(), fields.LanePosition.String(), fields.SpentUtxos.String()
	totalExtra, unmined, conflicting := fields.TotalExtraRecs.String(), fields.UnminedSince.String(), fields.Conflicting.String()

	// Both rules delete: parent and spender below the floor.
	put("settled", 0, aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 1,
		utxos: []interface{}{spentUtxo("s0", spenderA)}, slots: slotPositions(laneSettled)})
	// A zero-output parent, mined deep: both delete.
	put("zero-output", 0, aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 0, utxos: []interface{}{nil}})
	// Today deletes, lanes keeps: the spender is 50 deep.
	put("shallow", 0, aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 2,
		utxos: []interface{}{spentUtxo("sh0", spenderA), spentUtxo("sh1", spenderB)}, slots: slotPositions(laneSettled, laneShallow)})
	// Today keeps it (unmined), lanes would delete: the dangerous direction, counted.
	unminedKey := put("unmined", 0, aerospike.BinMap{totalExtra: 0, unmined: 3, lanePos: signed(laneSettledParent), spent: 1,
		utxos: []interface{}{spentUtxo("u0", spenderA)}, slots: slotPositions(laneSettled)})
	// A spender with no position: cannot judge.
	put("no-position", 0, aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 1,
		utxos: []interface{}{spentUtxo("np0", spenderA)}})
	// A paged parent: the master's spender is settled, the page's is unmined, so lanes keeps.
	put("paged", 0, aerospike.BinMap{totalExtra: 1, lanePos: signed(laneSettledParent), spent: 1,
		utxos: []interface{}{spentUtxo("p0", spenderA)}, slots: slotPositions(laneSettled)})
	put("paged", 1, aerospike.BinMap{spent: 1, utxos: []interface{}{spentUtxo("p1", spenderB)}, slots: slotPositions(laneUnmined)})
	// A spender only a fork block took: today deletes, lanes keeps.
	put("fork-spender", 0, aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 1,
		utxos: []interface{}{spentUtxo("f0", spenderA)}, slots: slotPositions(laneForkOnly)})
	// A conflict loser: today deletes it by its delete-at height, lanes keeps it, never mined.
	put("conflicting", 0, aerospike.BinMap{totalExtra: 0, unmined: 3, conflicting: true, lanePos: signed(laneUnminedParent), spent: 0})
	// A coinbase parent no row takes, with a settled spender: lanes cannot judge it, counted apart.
	put("coinbase", 0, aerospike.BinMap{totalExtra: 0, fields.IsCoinbase.String(): true, lanePos: signed(laneUnminedParent), spent: 1,
		utxos: []interface{}{spentUtxo("cb0", spenderA)}, slots: slotPositions(laneSettled)})

	// Two parents today keeps whose spender's slot no block takes: the slot is checked against the
	// spender's own record, which holds another position (a race left the slot at a burnt one) or the
	// same. The paged parent above is checked too, but today deleted it first.
	spenderRecord := func(name string, position uint64, owed ...interface{}) chainhash.Hash {
		txID := chainhash.HashH([]byte(name))
		key, kerr := aerospike.NewKey(namespace, set, uaerospike.CalculateKeySourceInternal(&txID, 0))
		require.NoError(t, kerr)

		bins := aerospike.BinMap{fields.TxID.String(): txID.CloneBytes(), lanePos: signed(position)}
		if len(owed) > 0 {
			bins[fields.SlotMovesOwed.String()] = owed
		}

		require.NoError(t, client.Put(writePolicy, key, bins))

		return txID
	}

	staleSpender := spenderRecord("stale spender", lane.Pack(9, 1000))
	agreeingSpender := spenderRecord("agreeing spender", laneUnmined)
	// A pod killed before its last slot move: the spender's record lists input 3 as owed, the input
	// the owed slot's entry names.
	owingSpender := spenderRecord("owing spender", lane.Pack(9, 1001), 3)
	owedEntry := spentUtxo("os0", owingSpender)
	binary.LittleEndian.PutUint32(owedEntry[2*chainhash.HashSize:], 3)

	put("stale-slot", 0, aerospike.BinMap{totalExtra: 0, unmined: 3, lanePos: signed(laneSettledParent), spent: 1,
		utxos: []interface{}{spentUtxo("ss0", staleSpender)}, slots: slotPositions(laneUnmined)})
	put("agreeing-slot", 0, aerospike.BinMap{totalExtra: 0, unmined: 3, lanePos: signed(laneSettledParent), spent: 1,
		utxos: []interface{}{spentUtxo("as0", agreeingSpender)}, slots: slotPositions(laneUnmined)})
	put("owed-slot", 0, aerospike.BinMap{totalExtra: 0, unmined: 3, lanePos: signed(laneSettledParent), spent: 1,
		utxos: []interface{}{owedEntry}, slots: slotPositions(laneUnmined)})

	// The same, for a spender whose record owes every input's move.
	allOwingSpender := spenderRecord("all owing spender", lane.Pack(9, 1002), -1)
	allOwedEntry := spentUtxo("ao0", allOwingSpender)
	binary.LittleEndian.PutUint32(allOwedEntry[2*chainhash.HashSize:], 7)

	put("all-owed-slot", 0, aerospike.BinMap{totalExtra: 0, unmined: 3, lanePos: signed(laneSettledParent), spent: 1,
		utxos: []interface{}{allOwedEntry}, slots: slotPositions(laneUnmined)})

	slotChecks := func(outcome string) float64 {
		return laneMetric(t, "teranode_lane_pruner_slot_checks_total", map[string]string{"store": lanereader.PruneStoreAerospike, "outcome": outcome})
	}

	checksBefore := map[string]float64{}
	for _, outcome := range []string{lanereader.SlotCheckMatch, lanereader.SlotCheckMismatch, lanereader.SlotCheckOwed, lanereader.SlotCheckParentDeleted, lanereader.SlotCheckUnread} {
		checksBefore[outcome] = slotChecks(outcome)
	}

	before := map[string]float64{
		"both delete": laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled),
		"shallow":     laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow),
		"lanes only":  laneVerdicts(t, lanereader.PruneKeep, lanereader.PruneDelete, lanereader.ReasonSettled),
		"no position": laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonNoPosition),
		"paged":       laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderUnmined),
		"conflicting": laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonConflicting),
		"fork":        laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderOffChain),
		"coinbase":    laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonCoinbase),
		"page reads":  lanePageReads(t),
	}

	wouldPush := map[string]float64{}
	for _, reason := range []string{lanereader.ReasonSpenderShallow, lanereader.ReasonSpenderUnmined, lanereader.ReasonSpenderOffChain, lanereader.ReasonNoPosition, lanereader.ReasonCoinbase, lanereader.ReasonConflicting} {
		wouldPush[reason] = lanePushbacks(t, reason, lanereader.PushbackWould)
	}

	pruneCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	passStart := time.Now()
	_, err = service.Prune(pruneCtx, pruneHeight, "<test-hash>")
	require.NoError(t, err)

	deadline := service.laneJudgeDeadline.Load()
	require.NotNil(t, deadline)
	require.False(t, deadline.Before(passStart.Add(2*time.Minute)), "a pass starts a two-minute judging budget")
	require.False(t, deadline.After(time.Now().Add(2*time.Minute)), "a pass starts a two-minute judging budget")

	require.Equal(t, before["both delete"]+2, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled), "settled and zero-output")
	require.Equal(t, before["shallow"]+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow))
	require.Equal(t, before["lanes only"]+1, laneVerdicts(t, lanereader.PruneKeep, lanereader.PruneDelete, lanereader.ReasonSettled), "the unmined record today keeps")
	require.Equal(t, before["no position"]+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonNoPosition))
	require.Equal(t, before["paged"]+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderUnmined), "the paged parent, once, by its page's slot")
	require.Equal(t, before["conflicting"]+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonConflicting))
	require.Equal(t, before["fork"]+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderOffChain))
	require.Equal(t, before["coinbase"]+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonCoinbase))
	require.Equal(t, before["page reads"]+1, lanePageReads(t))

	// What rows would push back is only counted: each record today deletes that the lane rule keeps,
	// or cannot judge for want of a position or as a coinbase. A conflict loser follows today's rule.
	for reason, n := range map[string]float64{lanereader.ReasonSpenderShallow: 1, lanereader.ReasonSpenderUnmined: 1,
		lanereader.ReasonSpenderOffChain: 1, lanereader.ReasonNoPosition: 1, lanereader.ReasonCoinbase: 1, lanereader.ReasonConflicting: 0} {
		require.Equal(t, wouldPush[reason]+n, lanePushbacks(t, reason, lanereader.PushbackWould), reason)
	}

	require.Equal(t, checksBefore[lanereader.SlotCheckMismatch]+1, slotChecks(lanereader.SlotCheckMismatch), "the stale slot")
	require.Equal(t, checksBefore[lanereader.SlotCheckOwed]+2, slotChecks(lanereader.SlotCheckOwed), "the owed slots")

	// Only the owed slots are handed over, from the slot's position to its spender record's; the stale
	// slot its spender's record does not list stays as it is.
	movesMu.Lock()
	require.ElementsMatch(t, []OwedSlot{
		{Parent: chainhash.HashH([]byte("owed-slot")), Output: 0, Entry: owedEntry, From: laneUnmined, To: lane.Pack(9, 1001)},
		{Parent: chainhash.HashH([]byte("all-owed-slot")), Output: 0, Entry: allOwedEntry, From: laneUnmined, To: lane.Pack(9, 1002)},
	}, moves)
	movesMu.Unlock()

	allOwedParent := chainhash.HashH([]byte("all-owed-slot"))
	allOwedKey, kErr := aerospike.NewKey(namespace, set, uaerospike.CalculateKeySourceInternal(&allOwedParent, 0))
	require.NoError(t, kErr)

	exists, kErr := client.Exists(nil, allOwedKey)
	require.NoError(t, kErr)
	require.True(t, exists, "a parent whose child owes every move is kept")

	staleTx := chainhash.HashH([]byte("stale-slot"))

	staleKey, kErr := aerospike.NewKey(namespace, set, uaerospike.CalculateKeySourceInternal(&staleTx, 0))
	require.NoError(t, kErr)

	staleRec, kErr := client.Get(nil, staleKey, slots)
	require.NoError(t, kErr)
	require.Equal(t, slotPositions(laneUnmined), staleRec.Bins[slots], "a mismatch with no owed move is left alone")
	require.Equal(t, checksBefore[lanereader.SlotCheckMatch]+1, slotChecks(lanereader.SlotCheckMatch), "the agreeing slot")
	require.Equal(t, checksBefore[lanereader.SlotCheckParentDeleted]+1, slotChecks(lanereader.SlotCheckParentDeleted), "the paged parent today deleted")
	require.Equal(t, checksBefore[lanereader.SlotCheckUnread], slotChecks(lanereader.SlotCheckUnread))

	// A pass whose budget is spent still deletes a paged parent and its page, and judges nothing.
	spend := laneJudgePassBudget
	laneJudgePassBudget = -time.Second
	t.Cleanup(func() { laneJudgePassBudget = spend })

	master := put("past budget", 0, aerospike.BinMap{totalExtra: 1, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneSettled)})
	page := put("past budget", 1, aerospike.BinMap{spent: 1, slots: slotPositions(laneSettled)})

	budget := laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "budget"})
	pageReads := lanePageReads(t)

	_, err = service.Prune(pruneCtx, pruneHeight, "<test-hash>")
	require.NoError(t, err)

	for _, key := range []*aerospike.Key{master, page} {
		exists, eerr := client.Exists(nil, key)
		require.NoError(t, eerr)
		require.False(t, exists, "today's delete goes on past the budget")
	}

	require.Greater(t, laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "budget"}), budget)
	require.Equal(t, pageReads, lanePageReads(t), "no page read past the budget")

	// A worker goes on deleting while its judger holds a chunk, and its pass ends only once the judger
	// has judged every chunk: the first disagreement line holds the judger until released.
	laneJudgePassBudget = spend
	service.chunkSize, service.chunkGroupLimit = 1, 1

	_, err = client.Delete(nil, unminedKey)
	require.NoError(t, err)

	hold := &laneHoldingLogger{held: make(chan struct{}), release: make(chan struct{})}
	free := sync.OnceFunc(func() { close(hold.release) })
	t.Cleanup(free)
	lanereader.InstallIndex(hold, laneIndexForTests(t))

	heldKeys := []*aerospike.Key{
		put("held a", 0, aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneShallow)}),
		put("held b", 0, aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneShallow)}),
	}
	shallow := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow)

	pruned := make(chan error, 1)

	go func() {
		_, perr := service.Prune(pruneCtx, pruneHeight, "<test-hash>")
		pruned <- perr
	}()

	select {
	case <-hold.held:
	case <-time.After(10 * time.Second):
		t.Fatal("no chunk reached its judgment")
	}

	require.Eventually(t, func() bool {
		for _, key := range heldKeys {
			if exists, eerr := client.Exists(nil, key); eerr != nil || exists {
				return false
			}
		}

		return true
	}, 10*time.Second, 50*time.Millisecond, "the worker deletes the next chunk while its judger holds one")
	require.Never(t, func() bool { return len(pruned) > 0 }, 500*time.Millisecond, 10*time.Millisecond, "the pass waits for its judger")

	free()
	require.NoError(t, <-pruned)
	require.Equal(t, shallow+2, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow))
}

// laneHoldingLogger holds the first warning until release closes.
type laneHoldingLogger struct {
	ulogger.TestLogger
	once    sync.Once
	held    chan struct{}
	release chan struct{}
}

func (l *laneHoldingLogger) Warnf(string, ...interface{}) {
	l.once.Do(func() {
		close(l.held)
		<-l.release
	})
}

// pagedMasterChunk is a chunk of one mined master with one page, which today deletes.
func pagedMasterChunk(t *testing.T, s *Service) []*aerospike.Result {
	t.Helper()

	txID := chainhash.HashH([]byte("paged master"))
	key, err := aerospike.NewKey(s.namespace, s.set, uaerospike.CalculateKeySourceInternal(&txID, 0))
	require.NoError(t, err)

	return []*aerospike.Result{{Record: &aerospike.Record{Key: key, Bins: aerospike.BinMap{
		s.fieldTxID:                           txID.CloneBytes(),
		s.fieldExternal:                       false,
		s.fieldTotalExtraRecs:                 1,
		fields.LanePosition.String():          int(lane.ToSigned(laneSettledParent)),
		fields.SpentUtxos.String():            1,
		fields.SpendingLanePositions.String(): slotPositions(laneSettled),
	}}}}
}

// TestLaneShadowAtOffAddsNothing: at off the query reads exactly today's bins, the chunk makes no
// extra call, and nothing is counted.
func TestLaneShadowAtOffAddsNothing(t *testing.T) {
	lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
	require.Nil(t, lanereader.Current())

	svc := newTestService(t)
	svc.fieldConflicting = fields.Conflicting.String()

	require.Equal(t, []string{svc.fieldTxID, svc.fieldExternal, svc.fieldTotalExtraRecs, svc.fieldUnminedSince, svc.fieldConflicting},
		svc.queryBinNames(), "today's bins exactly")

	svc.defensiveEnabled, svc.verifyChildren = true, true
	require.Equal(t, []string{svc.fieldTxID, svc.fieldExternal, svc.fieldTotalExtraRecs, svc.fieldUnminedSince, svc.fieldConflicting, svc.fieldUtxos},
		svc.queryBinNames())
	svc.defensiveEnabled, svc.verifyChildren = false, false

	calls := 0
	svc.batchOperateFn = func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) error {
		calls++

		return nil
	}

	before := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled)
	wouldPush := lanePushbacks(t, lanereader.ReasonSpenderUnmined, lanereader.PushbackWould)

	// A spender no block takes: at off nothing judges it, and today deletes the parent.
	chunk := pagedMasterChunk(t, svc)
	chunk[0].Record.Bins[fields.SpendingLanePositions.String()] = slotPositions(laneUnmined)

	processed, _, err := svc.processRecordChunk(context.Background(), 1000, chunk)
	require.NoError(t, err)
	require.Equal(t, 1, processed)
	require.Zero(t, calls, "no page read at off")
	require.Equal(t, before, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled))
	require.Equal(t, wouldPush, lanePushbacks(t, lanereader.ReasonSpenderUnmined, lanereader.PushbackWould))
}

// infoRecorder records the lines a service logs at info level.
type infoRecorder struct {
	ulogger.TestLogger
	mu    sync.Mutex
	lines []string
}

func (r *infoRecorder) Infof(format string, args ...interface{}) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.lines = append(r.lines, fmt.Sprintf(format, args...))
}

// NewService decides once whether defensive mode's child check runs, and the query asks for the bins
// that follow: unminedSince except at lanes, where it is stale, and the utxos bin only for the child
// check. At lanes with defensive mode on it logs one line saying the check is off.
func TestNewServiceDecidesTheChildCheckAndTheQueryBins(t *testing.T) {
	laneBins := []string{fields.LanePosition.String(), fields.SpendingLanePositions.String(), fields.IsCoinbase.String(), fields.SpentUtxos.String()}
	svcBins := func(withUnmined, withUtxos bool, extra ...string) []string {
		bins := []string{fields.TxID.String(), fields.External.String(), fields.TotalExtraRecs.String()}
		if withUnmined {
			bins = append(bins, fields.UnminedSince.String())
		}

		bins = append(bins, fields.Conflicting.String())
		if withUtxos {
			bins = append(bins, fields.Utxos.String())
		}

		return append(bins, extra...)
	}

	for _, tc := range []struct {
		step      settings.LaneMigration
		defensive bool
		verify    bool
		logs      int
		bins      []string
	}{
		{settings.LaneMigrationOff, false, false, 0, svcBins(true, false)},
		{settings.LaneMigrationOff, true, true, 0, svcBins(true, true)},
		{settings.LaneMigrationShadow, false, false, 0, svcBins(true, false, laneBins...)},
		{settings.LaneMigrationShadow, true, true, 0, svcBins(true, true, laneBins...)},
		{settings.LaneMigrationLanes, false, false, 0, svcBins(false, false, append(slices.Clone(laneBins), fields.DAHVersion.String())...)},
		{settings.LaneMigrationLanes, true, false, 1, svcBins(false, false, append(slices.Clone(laneBins), fields.DAHVersion.String())...)},
	} {
		t.Run(fmt.Sprintf("%s/defensive=%t", tc.step, tc.defensive), func(t *testing.T) {
			if tc.step == settings.LaneMigrationOff {
				lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
			} else {
				installLaneIndex(t, laneIndexForTests(t))
			}

			tSettings := createTestSettings()
			tSettings.UtxoStore.LaneMigration = tc.step
			tSettings.Pruner.UTXODefensiveEnabled = tc.defensive

			logger := &infoRecorder{}

			svc, err := NewService(tSettings, Options{
				Logger:        logger,
				Client:        &uaerospike.Client{},
				ExternalStore: memory.New(),
				Namespace:     "test",
				Set:           "test",
				IndexWaiter:   &MockIndexWaiter{},
			})
			require.NoError(t, err)

			require.Equal(t, tc.verify, svc.verifyChildren)
			require.Equal(t, tc.defensive, svc.defensiveEnabled, "conflict losers' parent references are cleared on defensive mode alone")
			require.Equal(t, tc.bins, svc.queryBinNames())
			require.Len(t, logger.lines, tc.logs)
		})
	}
}

// TestLaneShadowReadsPagesBeforeTheDeleteAndJudgesAfter: at shadow the query adds the lane bins and
// not the utxos bin, a paged master's page is read, once, before the delete batch, and the lane rule
// judges only after the delete batch, so the batch waits on nothing but the page read.
func TestLaneShadowReadsPagesBeforeTheDeleteAndJudgesAfter(t *testing.T) {
	installLaneIndex(t, laneIndexForTests(t))

	svc := newTestService(t)
	svc.fieldConflicting = fields.Conflicting.String()
	svc.laneDepth = 288

	require.Equal(t, []string{svc.fieldTxID, svc.fieldExternal, svc.fieldTotalExtraRecs, svc.fieldUnminedSince, svc.fieldConflicting,
		fields.LanePosition.String(), fields.SpendingLanePositions.String(), fields.IsCoinbase.String(), fields.SpentUtxos.String()}, svc.queryBinNames(),
		"no utxos bin outside defensive mode")

	svc.defensiveEnabled, svc.verifyChildren = true, true
	require.Equal(t, []string{svc.fieldTxID, svc.fieldExternal, svc.fieldTotalExtraRecs, svc.fieldUnminedSince, svc.fieldConflicting, svc.fieldUtxos,
		fields.LanePosition.String(), fields.SpendingLanePositions.String(), fields.IsCoinbase.String(), fields.SpentUtxos.String()}, svc.queryBinNames(),
		"defensive mode reads utxos for today's child check")
	svc.defensiveEnabled, svc.verifyChildren = false, false

	// Deletes run, so the order of the page read and the delete batch shows.
	svc.settings.Pruner.SkipDeletions = false
	svc.batchPolicy = aerospike.NewBatchPolicy()
	svc.batchPolicy.ConcurrentNodes = 7

	var (
		pageReads  []aerospike.BatchRecordIfc
		calls      []string
		readPolicy *aerospike.BatchPolicy
	)

	shallow := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow)

	svc.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		if _, isRead := records[0].(*aerospike.BatchRead); !isRead {
			calls = append(calls, "delete")

			require.Equal(t, shallow, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow),
				"nothing is judged before the delete batch")

			for _, r := range records {
				r.BatchRec().ResultCode = types.OK
			}

			return nil
		}

		calls = append(calls, "read")
		pageReads = append(pageReads, records...)

		readPolicy = policy

		for _, r := range records {
			br := r.BatchRec()
			require.Equal(t, []string{fields.SpentUtxos.String(), fields.SpendingLanePositions.String()}, r.(*aerospike.BatchRead).BinNames,
				"a page is read for its count and slots, not its utxos")
			br.Record = &aerospike.Record{Key: br.Key, Bins: aerospike.BinMap{
				fields.SpentUtxos.String():            1,
				fields.SpendingLanePositions.String(): slotPositions(laneShallow),
			}}
		}

		return nil
	}

	processed, _, err := svc.processRecordChunk(context.Background(), 1000, pagedMasterChunk(t, svc))
	require.NoError(t, err)
	require.Equal(t, 1, processed)
	require.Len(t, pageReads, 1, "one page read")
	require.Equal(t, []string{"read", "delete"}, calls, "the page is read before the delete batch")
	require.Equal(t, 7, readPolicy.ConcurrentNodes, "the page read keeps the configured batch policy")
	require.Equal(t, lanePageReadTimeout, readPolicy.TotalTimeout)
	require.Zero(t, readPolicy.MaxRetries)
	require.Equal(t, shallow+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow), "judged by the page's slot")

	// A paged master today keeps leaves its pages to outlive the delete batch, so they are read after it.
	kept := pagedMasterChunk(t, svc)
	kept[0].Record.Bins[svc.fieldUnminedSince] = 3

	plainID := chainhash.HashH([]byte("plain"))
	plainKey, err := aerospike.NewKey(svc.namespace, svc.set, uaerospike.CalculateKeySourceInternal(&plainID, 0))
	require.NoError(t, err)

	plain := &aerospike.Result{Record: &aerospike.Record{Key: plainKey, Bins: aerospike.BinMap{
		svc.fieldTxID: plainID.CloneBytes(), svc.fieldTotalExtraRecs: 0, fields.SpentUtxos.String(): 0,
	}}}

	calls, pageReads = nil, nil
	shallow = laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow)
	keptShallow := laneVerdicts(t, lanereader.PruneKeep, lanereader.PruneKeep, lanereader.ReasonSpenderShallow)

	processed, _, err = svc.processRecordChunk(context.Background(), 1000, append(kept, plain))
	require.NoError(t, err)
	require.Equal(t, 1, processed)
	require.Len(t, pageReads, 1, "one page read")
	require.Equal(t, "read", calls[len(calls)-1], "the kept master's page is read after the delete batch: %v", calls)
	require.Equal(t, keptShallow+1, laneVerdicts(t, lanereader.PruneKeep, lanereader.PruneKeep, lanereader.ReasonSpenderShallow))

	// A deleted record with no totalExtraRecs may be a page of a master the chunk keeps, so its delete
	// waits for the page read; a deleted master whose totalExtraRecs is 0 does not.
	page := pagedMasterChunk(t, svc)[0]
	delete(page.Record.Bins, svc.fieldTotalExtraRecs)

	for name, rec := range map[string]*aerospike.Result{"a page": page, "a master with totalExtraRecs 0": plain} {
		lanes := svc.newLaneShadow([]*aerospike.Result{rec}, 1000)
		lanes.markDeleted(rec)
		require.Equal(t, rec == page, lanes.deletesPages, name)
		lanes.abandon()
	}
}

// TestLaneShadowUnreadPage: a page that cannot be read leaves its master cannot_judge spender_unread.
func TestLaneShadowUnreadPage(t *testing.T) {
	installLaneIndex(t, laneIndexForTests(t))

	svc := newTestService(t)
	svc.fieldConflicting = fields.Conflicting.String()
	svc.laneDepth = 288

	svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		for _, r := range records {
			r.BatchRec().Err = aerospike.ErrKeyNotFound
		}

		return nil
	}

	unread := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread)

	_, _, err := svc.processRecordChunk(context.Background(), 1000, pagedMasterChunk(t, svc))
	require.NoError(t, err)
	require.Equal(t, unread+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread))
}

// TestLaneShadowNamesAPageSpenderByItsTransactionOutput: a spender on page 1 is named by the
// transaction's output index, past the master's utxoBatchSize outputs, in the disagreement log.
func TestLaneShadowNamesAPageSpenderByItsTransactionOutput(t *testing.T) {
	log := &laneWarnLogger{}
	lanereader.InstallIndex(log, laneIndexForTests(t))
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	svc := newTestService(t)
	svc.fieldConflicting = fields.Conflicting.String()
	svc.laneDepth = 288

	svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		for _, r := range records {
			if read, ok := r.(*aerospike.BatchRead); ok {
				read.Record = &aerospike.Record{Key: read.Key, Bins: aerospike.BinMap{
					fields.SpentUtxos.String():            1,
					fields.SpendingLanePositions.String(): slotPositions(lane.None, laneUnmined),
				}}
			}
		}

		return nil
	}

	chunk := pagedMasterChunk(t, svc)
	chunk[0].Record.Bins[fields.SpentUtxos.String()] = 0
	delete(chunk[0].Record.Bins, fields.SpendingLanePositions.String())

	_, _, err := svc.processRecordChunk(context.Background(), 1000, chunk)
	require.NoError(t, err)
	require.NotEmpty(t, log.warns)
	require.Contains(t, log.warns[len(log.warns)-1], fmt.Sprintf("decided by spender output %d at lane 9 position 99", svc.utxoBatchSize+1))
}

// laneWarnLogger keeps the lane reader's warnings.
type laneWarnLogger struct {
	ulogger.TestLogger
	mu    sync.Mutex
	warns []string
}

func (l *laneWarnLogger) Warnf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.warns = append(l.warns, fmt.Sprintf(format, args...))
}

// appendSlotSpendersFromUtxos is the rule's spender gather before it stopped reading the utxos bin,
// kept as the oracle appendSlotPositions must agree with: every spent output's spender, its slot's
// position or none.
func appendSlotSpendersFromUtxos(dst []lanereader.PruneSpender, utxos []interface{}, pos []byte) []lanereader.PruneSpender {
	valid := len(pos)%lane.PositionSize == 0 && len(pos)/lane.PositionSize <= len(utxos)

	for i, raw := range utxos {
		b, _ := raw.([]byte)
		if len(b) != 68 || chainhash.Hash(b[32:64]) == subtreepkg.FrozenBytesTxHash {
			continue
		}

		s := lanereader.PruneSpender{Output: uint32(i), Pos: lane.None} //nolint:gosec // a test output index

		if valid && (i+1)*lane.PositionSize <= len(pos) {
			if p := binary.LittleEndian.Uint64(pos[i*lane.PositionSize:]); lane.CheckSpenderPosition(p) == nil {
				s.Pos = p
			}
		}

		dst = append(dst, s)
	}

	return dst
}

func TestAppendSlotPositions(t *testing.T) {
	none := lanereader.PruneSpender{Output: lanereader.UnknownOutput, Pos: lane.None}

	for _, tc := range []struct {
		name      string
		first     uint32
		spent     interface{}
		positions interface{}
		want      []lanereader.PruneSpender
		ok        bool
	}{
		{"every spender has a position", 0, 2, slotPositions(laneSettled, laneShallow),
			[]lanereader.PruneSpender{{Output: 0, Pos: laneSettled}, {Output: 1, Pos: laneShallow}}, true},
		{"an unspent output between two spent ones", 0, 2, slotPositions(laneSettled, 0, laneShallow),
			[]lanereader.PruneSpender{{Output: 0, Pos: laneSettled}, {Output: 2, Pos: laneShallow}}, true},
		{"a spender with no position sits at the first empty slot", 0, 3, slotPositions(laneSettled, 0, laneShallow),
			[]lanereader.PruneSpender{{Output: 0, Pos: laneSettled}, none, {Output: 2, Pos: laneShallow}}, true},
		{"a spender with no position past the end of the slot bin", 0, 2, slotPositions(laneSettled),
			[]lanereader.PruneSpender{{Output: 0, Pos: laneSettled}, none}, true},
		{"spent with lane positions off: no slot bin", 0, 1, nil, []lanereader.PruneSpender{none}, true},
		{"an invalid position is no position", 0, 1, slotPositions(lane.Pack(0, 0) | 1<<63), []lanereader.PruneSpender{none}, true},
		{"the checkpoint marker is a spender's position, any other value at position 0 is none", 0, 2, slotPositions(lane.CheckpointSpender, lane.Pack(7, 0)),
			[]lanereader.PruneSpender{{Output: 0, Pos: lane.CheckpointSpender}, none}, true},
		{"nothing spent", 0, 0, nil, nil, true},
		{"nothing spent, an unspent output's slot zeroed", 0, 0, slotPositions(0), nil, true},
		{"a page's outputs are numbered from its first", 256, int64(1), slotPositions(0, laneSettled),
			[]lanereader.PruneSpender{{Output: 257, Pos: laneSettled}}, true},
		{"a slot bin that is not whole positions gives none", 0, 1, append(slotPositions(laneSettled), 0, 0, 0, 0), []lanereader.PruneSpender{none}, true},
		{"a slot bin that is not bytes gives none", 0, 1, "not bytes", []lanereader.PruneSpender{none}, true},
		{"no spentUtxos bin", 0, nil, slotPositions(laneSettled), nil, false},
		{"no spentUtxos bin and no slots", 0, nil, nil, nil, false},
		{"a spentUtxos bin that is not an integer, and no slots", 0, "1", nil, nil, false},
		{"a spentUtxos bin that is not an integer", 0, "1", slotPositions(laneSettled), nil, false},
		{"more positions than spent outputs", 0, 1, slotPositions(laneSettled, laneShallow), nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := appendSlotPositions(nil, tc.first, tc.spent, tc.positions)
			require.Equal(t, tc.ok, ok)

			if tc.ok {
				require.Equal(t, tc.want, got)
			}
		})
	}

	require.Equal(t, lane.None, binLanePosition(nil))
	require.Equal(t, laneSettled, binLanePosition(int(lane.ToSigned(laneSettled))))
	require.Equal(t, laneSettled, binLanePosition(lane.ToSigned(laneSettled)))
}

// TestLaneCountRuleMatchesTheUtxosRule judges generated records both ways: by the spent count and slots,
// and by the utxos bin as the rule did before. Every record a spend, unspend or freeze can leave gets
// the same verdict, except one reason the count cannot place (appendSlotPositions).
func TestLaneCountRuleMatchesTheUtxosRule(t *testing.T) {
	installLaneIndex(t, laneIndexForTests(t))

	judge := lanereader.Current().PruneJudge(lanereader.PruneStoreAerospike)
	require.True(t, judge.Ready())

	// laneNotLoaded is below everything the index saw of lane 9, so it cannot be judged.
	laneNotLoaded := lane.Pack(9, 1)
	spenderPositions := []uint64{laneSettled, laneShallow, laneUnmined, laneForkOnly, laneNotLoaded}
	parentPositions := []uint64{laneSettledParent, laneUnminedParent, lane.None}

	const (
		unspendable = iota
		unspent
		spentWithPosition
		spentWithout
		frozen
		states
	)

	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // a reproducible test sequence
	spender := chainhash.HashH([]byte("spender"))
	diverged := 0

	for n := range 20_000 {
		outputs := 1 + rng.IntN(5)
		utxos := make([]interface{}, outputs)
		slots := make([]uint64, outputs)
		cover, spent := 0, 0
		firstWithout, firstEmpty, notLoaded := -1, -1, false

		for i := range outputs {
			switch rng.IntN(states) {
			case unspendable:
			case unspent:
				utxos[i] = make([]byte, 32)
			case spentWithPosition:
				utxos[i] = spentUtxo("o", spender)
				slots[i] = spenderPositions[rng.IntN(len(spenderPositions))]
				notLoaded = notLoaded || slots[i] == laneNotLoaded
				cover, spent = i+1, spent+1
			case spentWithout:
				utxos[i] = spentUtxo("o", spender)
				spent++

				if firstWithout < 0 {
					firstWithout = i
				}
			case frozen:
				utxos[i] = spentUtxo("o", subtreepkg.FrozenBytesTxHash)
			}

			if slots[i] == 0 && firstEmpty < 0 {
				firstEmpty = i
			}
		}

		// An unspend leaves a zeroed slot behind, so the bin may cover outputs past the last position.
		cover += rng.IntN(outputs - cover + 1)
		positions := slotPositions(slots[:cover]...)

		parent := lanereader.PruneCandidate{ParentPos: parentPositions[rng.IntN(len(parentPositions))]}

		old := parent
		old.Spenders = appendSlotSpendersFromUtxos(nil, utxos, positions)

		counted := parent

		var ok bool

		counted.Spenders, ok = appendSlotPositions(nil, 0, spent, positions)
		require.True(t, ok)

		want, got := judge.Judge(lanereader.TodayDelete, &old), judge.Judge(lanereader.TodayDelete, &counted)
		require.Equal(t, want.Lanes, got.Lanes, "record %d: %v", n, utxos)

		if want.Reason != got.Reason {
			// The only difference: a spender with no position behind an empty slot that is not one,
			// beside a spender the index has not loaded, which comes first by output.
			require.Equal(t, lanereader.PruneCannotJudge, want.Lanes, "record %d", n)
			require.True(t, notLoaded && firstWithout > firstEmpty, "record %d: %s against %s", n, want.Reason, got.Reason)

			diverged++
		}
	}

	t.Logf("%d of 20,000 records differ only in their cannot_judge reason", diverged)
	judge.Done()
}

// TestLaneShadowJudgesAChunkTodayKeepsWhole: a chunk whose every record today keeps as unmined is
// judged too, the direction that must stay at zero.
func TestLaneShadowJudgesAChunkTodayKeepsWhole(t *testing.T) {
	installLaneIndex(t, laneIndexForTests(t))

	for _, pages := range []int{0, 1} {
		svc := newTestService(t)
		svc.fieldConflicting = fields.Conflicting.String()
		svc.laneDepth = 288

		var pageReads int

		svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
			for _, r := range records {
				if read, ok := r.(*aerospike.BatchRead); ok && len(read.BinNames) == 2 && read.BinNames[1] == fields.SpendingLanePositions.String() {
					pageReads++
					read.Record = &aerospike.Record{Key: read.Key, Bins: aerospike.BinMap{
						fields.SpentUtxos.String():            1,
						fields.SpendingLanePositions.String(): slotPositions(laneSettled),
					}}
				}
			}

			return nil
		}

		chunk := pagedMasterChunk(t, svc)
		chunk[0].Record.Bins[svc.fieldTotalExtraRecs] = pages
		chunk[0].Record.Bins[svc.fieldUnminedSince] = 3

		lanesOnly := laneVerdicts(t, lanereader.PruneKeep, lanereader.PruneDelete, lanereader.ReasonSettled)

		processed, _, err := svc.processRecordChunk(context.Background(), 1000, chunk)
		require.NoError(t, err)
		require.Zero(t, processed, "today keeps the unmined record")
		require.Equal(t, pages, pageReads, "a paged master's pages are read though nothing is deleted")
		require.Equal(t, lanesOnly+1, laneVerdicts(t, lanereader.PruneKeep, lanereader.PruneDelete, lanereader.ReasonSettled), "pages %d", pages)
	}
}

// TestLaneShadowCountsAFailedChunkUnjudged: a chunk that fails before its delete batch, here on an
// external record whose blob cannot be parsed, counts its records unjudged.
func TestLaneShadowCountsAFailedChunkUnjudged(t *testing.T) {
	installLaneIndex(t, laneIndexForTests(t))

	svc := newTestService(t)
	svc.fieldConflicting = fields.Conflicting.String()
	svc.laneDepth = 288
	svc.external = memory.New()

	chunk := pagedMasterChunk(t, svc)
	chunk[0].Record.Bins[svc.fieldTotalExtraRecs] = 0
	chunk[0].Record.Bins[svc.fieldExternal] = true

	txID := chainhash.Hash(chunk[0].Record.Bins[svc.fieldTxID].([]byte))
	require.NoError(t, svc.external.Set(context.Background(), txID.CloneBytes(), fileformat.FileTypeTx, []byte{0xff}))

	chunkErrors := laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "chunk_error"})

	_, _, err := svc.processRecordChunk(context.Background(), 1000, chunk)
	require.Error(t, err)
	require.Equal(t, chunkErrors+1, laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "chunk_error"}))
}

// laneShadowTestService is newTestService at shadow with the lane index installed.
func laneShadowTestService(t *testing.T) *Service {
	t.Helper()

	installLaneIndex(t, laneIndexForTests(t))

	svc := newTestService(t)
	svc.fieldConflicting = fields.Conflicting.String()
	svc.laneDepth = 288

	return svc
}

// TestLaneShadowSkipsARecordTheQueryReturnedWithAnError: a record that came with an error, or whose
// txid is not a hash, is counted unjudged and gets no page read, even when it carries bins.
func TestLaneShadowSkipsARecordTheQueryReturnedWithAnError(t *testing.T) {
	for name, spoil := range map[string]func(svc *Service, rec *aerospike.Result){
		"returned with an error": func(_ *Service, rec *aerospike.Result) { rec.Err = aerospike.ErrTimeout },
		"a txid of the wrong length": func(svc *Service, rec *aerospike.Result) {
			rec.Record.Bins[svc.fieldTxID] = make([]byte, chainhash.HashSize-1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			svc := laneShadowTestService(t)

			chunk := pagedMasterChunk(t, svc)
			spoil(svc, chunk[0])

			recordErrors := laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "record_error"})
			settled := laneVerdicts(t, lanereader.PruneKeep, lanereader.PruneDelete, lanereader.ReasonSettled)
			pages := lanePageReads(t)

			_, _, err := svc.processRecordChunk(context.Background(), 1000, chunk)
			require.NoError(t, err)
			require.Equal(t, recordErrors+1, laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "record_error"}))
			require.Equal(t, settled, laneVerdicts(t, lanereader.PruneKeep, lanereader.PruneDelete, lanereader.ReasonSettled), "not judged")
			require.Equal(t, pages, lanePageReads(t), "its pages are not read")
		})
	}
}

// TestLaneShadowJudgesAMasterWithoutTotalExtraRecs: a master from a writer that sets no
// totalExtraRecs bin, stored under the bare txid, is judged as a master.
func TestLaneShadowJudgesAMasterWithoutTotalExtraRecs(t *testing.T) {
	svc := laneShadowTestService(t)

	chunk := pagedMasterChunk(t, svc)
	delete(chunk[0].Record.Bins, svc.fieldTotalExtraRecs)

	settled := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled)

	processed, _, err := svc.processRecordChunk(context.Background(), 1000, chunk)
	require.NoError(t, err)
	require.Equal(t, 1, processed)
	require.Equal(t, settled+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled))
}

// TestLaneShadowCountsADeletedPageWithoutItsMaster: a page returned alone is deleted by today's
// rule, but cannot be judged as a transaction without its master.
func TestLaneShadowCountsADeletedPageWithoutItsMaster(t *testing.T) {
	svc := laneShadowTestService(t)
	svc.readMastersFn = func(keys []*aerospike.Key) ([]masterRead, error) {
		require.Len(t, keys, 1)
		return []masterRead{{err: aerospike.ErrKeyNotFound}}, nil
	}
	chunk := pagedMasterChunk(t, svc)
	txID := chainhash.Hash(chunk[0].Record.Bins[svc.fieldTxID].([]byte))
	pageKey, keyErr := aerospike.NewKey(svc.namespace, svc.set, uaerospike.CalculateKeySourceInternal(&txID, 1))
	require.NoError(t, keyErr)
	chunk[0].Record.Key = pageKey
	delete(chunk[0].Record.Bins, svc.fieldTotalExtraRecs)

	before := laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "page_without_master"})
	processed, _, err := svc.processRecordChunk(context.Background(), 1000, chunk)
	require.NoError(t, err)
	require.Equal(t, 1, processed)
	require.Equal(t, before+1, laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "page_without_master"}))

	svc.batchOperateFn = func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) error { return aerospike.ErrTimeout }
	withMaster := append(pagedMasterChunk(t, svc), chunk[0])
	shadow := svc.newLaneShadow(withMaster, 1000)
	for _, rec := range withMaster {
		shadow.markDeleted(rec)
	}
	shadow.run()
	require.Equal(t, before+1, laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "page_without_master"}),
		"a page returned with its master is not counted twice")

	svc.newLaneShadow(chunk, 1000).run()
	require.Equal(t, before+1, laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "page_without_master"}),
		"a page today keeps is not counted")
}

// TestLaneShadowCountsAFailedPageBatch: when the page-read batch fails, its master cannot be judged
// settled, and the failure is counted apart; a second failure within the minute logs no second warning.
func TestLaneShadowCountsAFailedPageBatch(t *testing.T) {
	svc := laneShadowTestService(t)
	svc.batchOperateFn = func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) error { return aerospike.ErrTimeout }

	log := &laneWarnLogger{}
	svc.logger = log

	lastPageReadWarn.Store(0)

	pageErrors := laneMetric(t, "teranode_lane_pruner_extra_reads_total", map[string]string{"store": lanereader.PruneStoreAerospike, "kind": "page_error"})
	unread := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread)

	_, _, err := svc.processRecordChunk(context.Background(), 1000, pagedMasterChunk(t, svc))
	require.NoError(t, err)
	require.Equal(t, pageErrors+1, laneMetric(t, "teranode_lane_pruner_extra_reads_total", map[string]string{"store": lanereader.PruneStoreAerospike, "kind": "page_error"}))
	require.Equal(t, unread+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread))

	_, _, err = svc.processRecordChunk(context.Background(), 1000, pagedMasterChunk(t, svc))
	require.NoError(t, err)
	require.Len(t, log.warns, 1, "a second failure within the minute does not warn")
	require.Contains(t, log.warns[0], "reading 1 pages failed")
}

// TestLaneShadowPageReadTimeoutDoesNotHoldDelete: a stalled optional read must leave the real
// delete batch free to run, and the incomplete page must make its master unread.
func TestLaneShadowPageReadTimeoutDoesNotHoldDelete(t *testing.T) {
	svc := laneShadowTestService(t)
	svc.settings.Pruner.SkipDeletions = false
	svc.batchPolicy = aerospike.NewBatchPolicy()
	svc.batchPolicy.TotalTimeout = 5 * time.Minute

	readDone := make(chan struct{}, 2)
	var readCalls atomic.Int32
	deleted := false
	var readTimeout, deleteTimeout time.Duration
	svc.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		if _, isRead := records[0].(*aerospike.BatchRead); isRead {
			defer func() { readDone <- struct{}{} }()
			readCalls.Add(1)
			readTimeout = policy.TotalTimeout
			time.Sleep(3 * time.Second)
			return aerospike.ErrTimeout
		}

		deleted = true
		deleteTimeout = policy.TotalTimeout
		for _, r := range records {
			r.BatchRec().ResultCode = types.OK
		}

		return nil
	}

	unread := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread)
	skipped := laneMetric(t, "teranode_lane_pruner_extra_reads_total", map[string]string{"store": lanereader.PruneStoreAerospike, "kind": "page_skipped"})
	start := time.Now()
	processed, _, err := svc.processRecordChunk(context.Background(), 1000, pagedMasterChunk(t, svc))
	elapsed := time.Since(start)
	processedAgain, _, secondErr := svc.processRecordChunk(context.Background(), 1000, pagedMasterChunk(t, svc))
	for i := int32(0); i < readCalls.Load(); i++ {
		<-readDone
	}

	require.Eventually(t, func() bool { return svc.lanePageReadsStale.Load() == 0 }, 2*time.Second, 10*time.Millisecond,
		"a stale read that returns stops blocking new reads")

	require.NoError(t, err)
	require.NoError(t, secondErr)
	require.Equal(t, 1, processed)
	require.Equal(t, 1, processedAgain)
	require.EqualValues(t, 1, readCalls.Load(), "a timed-out read cannot accumulate another background read")
	require.True(t, deleted, "the real delete batch ran")
	require.Equal(t, time.Second, readTimeout, "the optional read uses a short policy")
	require.Equal(t, 5*time.Minute, deleteTimeout, "the real delete retains its configured policy")
	require.Less(t, elapsed, 2*time.Second, "the optional read did not hold deletion")
	require.Equal(t, unread+2, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread))
	require.Equal(t, skipped+1, laneMetric(t, "teranode_lane_pruner_extra_reads_total", map[string]string{"store": lanereader.PruneStoreAerospike, "kind": "page_skipped"}),
		"the second chunk's page is skipped while the first read still runs")
}

// TestLaneShadowReadsPagesOfConcurrentChunksAtOnce: chunks run at once, and on a healthy Aerospike
// each chunk's page read runs; none counts as failed or skipped.
func TestLaneShadowReadsPagesOfConcurrentChunksAtOnce(t *testing.T) {
	svc := laneShadowTestService(t)

	var entered sync.WaitGroup

	entered.Add(2)

	both := make(chan struct{})

	go func() {
		entered.Wait()
		close(both)
	}()

	svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		entered.Done()

		select {
		case <-both:
		case <-time.After(500 * time.Millisecond):
			return aerospike.ErrTimeout
		}

		for _, r := range records {
			br := r.BatchRec()
			br.Record = &aerospike.Record{Key: br.Key, Bins: aerospike.BinMap{
				fields.SpentUtxos.String():            1,
				fields.SpendingLanePositions.String(): slotPositions(laneShallow),
			}}
		}

		return nil
	}

	metric := func(kind string) float64 {
		return laneMetric(t, "teranode_lane_pruner_extra_reads_total", map[string]string{"store": lanereader.PruneStoreAerospike, "kind": kind})
	}

	pageErrors, skipped := metric("page_error"), metric("page_skipped")
	shallow := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow)

	var done sync.WaitGroup

	for range 2 {
		chunk := pagedMasterChunk(t, svc)
		shadow := svc.newLaneShadow(chunk, 1000)
		shadow.markDeleted(chunk[0])

		done.Add(1)

		go func() {
			defer done.Done()
			shadow.readPages()
			shadow.run()
		}()
	}

	done.Wait()

	require.Equal(t, pageErrors, metric("page_error"))
	require.Equal(t, skipped, metric("page_skipped"))
	require.Equal(t, shallow+2, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow),
		"both masters judged by their page's slot")
}

// TestLaneShadowCountsAMiscountedRecordUnread: a master or page whose spent count is missing, or
// below its slots' positions, cannot be judged settled.
func TestLaneShadowCountsAMiscountedRecordUnread(t *testing.T) {
	for _, tc := range []struct {
		name   string
		master interface{}
		page   interface{}
	}{
		{"master without a count", nil, 1},
		{"master with fewer spent than positions", 0, 1},
		{"page without a count", 1, nil},
		{"page with fewer spent than positions", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := laneShadowTestService(t)
			svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
				for _, r := range records {
					br := r.BatchRec()
					br.Record = &aerospike.Record{Key: br.Key, Bins: aerospike.BinMap{fields.SpendingLanePositions.String(): slotPositions(laneSettled)}}

					if tc.page != nil {
						br.Record.Bins[fields.SpentUtxos.String()] = tc.page
					}
				}

				return nil
			}

			chunk := pagedMasterChunk(t, svc)
			delete(chunk[0].Record.Bins, fields.SpentUtxos.String())

			if tc.master != nil {
				chunk[0].Record.Bins[fields.SpentUtxos.String()] = tc.master
			}

			unread := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread)

			shadow := svc.newLaneShadow(chunk, 1000)
			shadow.markDeleted(chunk[0])
			shadow.readPages()
			shadow.run()

			require.Equal(t, unread+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread))
		})
	}
}

// TestLaneShadowStopsJudgingOnceThePassBudgetIsSpent: past the pass's budget a chunk is deleted as
// before, reads no page and is counted unjudged budget; with no pass started there is no budget.
func TestLaneShadowStopsJudgingOnceThePassBudgetIsSpent(t *testing.T) {
	svc := laneShadowTestService(t)
	svc.settings.Pruner.SkipDeletions = false

	var reads, deletes int

	svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		if _, isRead := records[0].(*aerospike.BatchRead); isRead {
			reads++

			return nil
		}

		deletes++

		for _, r := range records {
			r.BatchRec().ResultCode = types.OK
		}

		return nil
	}

	budget := laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "budget"})
	shallow := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow)
	unread := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread)

	spend := laneJudgePassBudget
	laneJudgePassBudget = -time.Second
	t.Cleanup(func() { laneJudgePassBudget = spend })

	svc.startLanePass()
	deadline := svc.laneJudgeDeadline.Load()
	require.NotNil(t, deadline)
	require.NotEqual(t, deadline.Round(0), *deadline, "the pass deadline retains its monotonic clock reading")

	for range 2 {
		processed, _, err := svc.processRecordChunk(context.Background(), 1000, pagedMasterChunk(t, svc))
		require.NoError(t, err)
		require.Equal(t, 1, processed, "today's delete goes on")
	}

	require.Zero(t, reads, "no page read once the budget is spent")
	require.Equal(t, 2, deletes, "today's delete batches are still sent")
	require.Equal(t, budget+2, laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "budget"}))
	require.Equal(t, unread, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread), "not judged")
	require.True(t, svc.laneBudgetLogged.Load())

	laneJudgePassBudget = time.Minute
	svc.startLanePass()
	require.False(t, svc.laneBudgetLogged.Load(), "a new pass logs its own budget")

	svc.laneJudgeDeadline.Store(nil)
	svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		for _, r := range records {
			br := r.BatchRec()
			br.ResultCode = types.OK
			br.Record = &aerospike.Record{Key: br.Key, Bins: aerospike.BinMap{
				fields.SpentUtxos.String():            1,
				fields.SpendingLanePositions.String(): slotPositions(laneShallow),
			}}
		}

		return nil
	}

	_, _, err := svc.processRecordChunk(context.Background(), 1000, pagedMasterChunk(t, svc))
	require.NoError(t, err)
	require.Equal(t, shallow+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow),
		"outside a pass a chunk is judged")

	// The budget runs out during the delete batch: the pages were read, the chunk is counted budget.
	svc.settings.Pruner.SkipDeletions = false
	svc.startLanePass()

	pageReads := 0
	svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		if _, isRead := records[0].(*aerospike.BatchRead); isRead {
			pageReads++

			return nil
		}

		deadline := time.Now().Add(-time.Second)
		svc.laneJudgeDeadline.Store(&deadline)

		for _, r := range records {
			r.BatchRec().ResultCode = types.OK
		}

		return nil
	}

	budget = laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "budget"})

	_, _, err = svc.processRecordChunk(context.Background(), 1000, pagedMasterChunk(t, svc))
	require.NoError(t, err)
	require.Equal(t, 1, pageReads, "read before the budget ran out")
	require.Equal(t, budget+1, laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "budget"}))
}

// TestLaneShadowCountsThePageKeyBuildAsTheRulesTime: readPages's scan and page keys are the lane
// rule's work, so they count in teranode_lane_pruner_judge_seconds_total; the page read's wait does not.
func TestLaneShadowCountsThePageKeyBuildAsTheRulesTime(t *testing.T) {
	svc := laneShadowTestService(t)

	const readWait = 500 * time.Millisecond

	svc.batchOperateFn = func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) error {
		time.Sleep(readWait)

		return nil
	}

	// 1,000 masters of 20 pages each: 20,000 page keys, a few milliseconds of hashing at least.
	chunk := make([]*aerospike.Result, 0, 1000)
	for range 1000 {
		chunk = append(chunk, pagedMasterChunk(t, svc)...)
	}

	for i, rec := range chunk {
		txID := chainhash.HashH([]byte(fmt.Sprintf("paged master %d", i)))
		rec.Record.Bins[svc.fieldTxID] = txID.CloneBytes()
		rec.Record.Bins[svc.fieldTotalExtraRecs] = 20
	}

	lanes := svc.newLaneShadow(chunk, 1000)
	before := lanes.judge.Elapsed()

	lanes.readPages()

	took := lanes.judge.Elapsed() - before
	require.Greater(t, took, time.Millisecond, "the scan and the page keys are the rule's time")
	require.Less(t, took, readWait, "the page read's wait is not the rule's time")
	lanes.abandon()
}

// TestLaneJudgerJudgesOffTheDeletePath: with a judger, a chunk returns once its delete batch is sent,
// before it is judged; a chunk handed to a full or closed judger counts unjudged behind.
func TestLaneJudgerJudgesOffTheDeletePath(t *testing.T) {
	svc := laneShadowTestService(t)
	svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		for _, r := range records {
			br := r.BatchRec()
			br.Record = &aerospike.Record{Key: br.Key, Bins: aerospike.BinMap{
				fields.SpentUtxos.String():            1,
				fields.SpendingLanePositions.String(): slotPositions(laneShallow),
			}}
		}

		return nil
	}

	shallow := func() float64 {
		return laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow)
	}
	behind := func() float64 {
		return laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "behind"})
	}

	// A judger whose goroutine has not started, holding one chunk.
	judger := &laneJudger{chunks: make(chan *laneShadow, 1), done: make(chan struct{})}
	judged, missed := shallow(), behind()

	for range 2 {
		processed, _, err := svc.processRecordChunkWith(context.Background(), 1000, pagedMasterChunk(t, svc), judger)
		require.NoError(t, err)
		require.Equal(t, 1, processed)
	}

	require.Equal(t, judged, shallow(), "nothing judged on the delete path")
	require.Equal(t, missed+1, behind(), "the chunk the full queue could not take")

	(<-judger.chunks).run()
	require.Equal(t, judged+1, shallow(), "the queued chunk is judged by the judger")

	close(judger.done)
	judger.close()

	_, _, err := svc.processRecordChunkWith(context.Background(), 1000, pagedMasterChunk(t, svc), judger)
	require.NoError(t, err)
	require.Equal(t, missed+2, behind(), "a closed judger takes nothing")

	// A started judger judges what it was handed before close returns, here a chunk with nothing to
	// delete, whose slow page read the judger makes itself.
	svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		time.Sleep(100 * time.Millisecond)

		for _, r := range records {
			br := r.BatchRec()
			br.Record = &aerospike.Record{Key: br.Key, Bins: aerospike.BinMap{
				fields.SpentUtxos.String():            1,
				fields.SpendingLanePositions.String(): slotPositions(laneShallow),
			}}
		}

		return nil
	}

	unmined := pagedMasterChunk(t, svc)
	unmined[0].Record.Bins[svc.fieldUnminedSince] = 3
	todayKeeps := laneVerdicts(t, lanereader.PruneKeep, lanereader.PruneKeep, lanereader.ReasonSpenderShallow)

	judger = svc.newLaneJudger()
	require.NotNil(t, judger, "at shadow a worker gets a judger")
	_, _, err = svc.processRecordChunkWith(context.Background(), 1000, unmined, judger)
	require.NoError(t, err)
	judger.close()
	require.Equal(t, todayKeeps+1, laneVerdicts(t, lanereader.PruneKeep, lanereader.PruneKeep, lanereader.ReasonSpenderShallow))
}

// TestLaneShadowCountsAFailedDeleteBatchUnjudged: a chunk whose delete batch fails is not judged.
func TestLaneShadowCountsAFailedDeleteBatchUnjudged(t *testing.T) {
	svc := laneShadowTestService(t)
	svc.settings.Pruner.SkipDeletions = false
	svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		if _, isRead := records[0].(*aerospike.BatchRead); isRead {
			return nil
		}

		return aerospike.ErrTimeout
	}

	chunk := pagedMasterChunk(t, svc)
	chunk[0].Record.Bins[svc.fieldTotalExtraRecs] = 0

	chunkErrors := laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "chunk_error"})
	settled := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled)

	_, _, err := svc.processRecordChunk(context.Background(), 1000, chunk)
	require.Error(t, err)
	require.Equal(t, chunkErrors+1, laneMetric(t, "teranode_lane_pruner_unjudged_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": "chunk_error"}))
	require.Equal(t, settled, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneDelete, lanereader.ReasonSettled))
}

// TestLaneShadowReadsNoPageBeforeTheIndexIsReady: before the index's first snapshot every verdict is
// not_ready, so a paged master's pages are not read for it, even when the index is ready by the time
// the chunk is judged.
func TestLaneShadowReadsNoPageBeforeTheIndexIsReady(t *testing.T) {
	idx := lane.NewIndex(100)
	installLaneIndex(t, idx)

	svc := newTestService(t)
	svc.fieldConflicting = fields.Conflicting.String()
	svc.laneDepth = 288
	svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		_, isRead := records[0].(*aerospike.BatchRead)
		require.False(t, isRead, "no page read before the index is ready")

		return nil
	}

	pages := laneMetric(t, "teranode_lane_pruner_extra_reads_total", map[string]string{"store": lanereader.PruneStoreAerospike, "kind": "page"})
	notReady := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonNotReady)
	unread := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread)

	chunk := pagedMasterChunk(t, svc)
	shadow := svc.newLaneShadow(chunk, 1000)
	shadow.markDeleted(chunk[0])
	shadow.readPages()

	// The index's first snapshot arrives before the chunk is judged.
	rows, err := lane.BuildMapRows(250, roaring64.BitmapOf(1))
	require.NoError(t, err)
	require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 1, Height: 1, Hash: laneTestHash(1), Parent: laneTestHash(0)}, rows))
	require.NoError(t, idx.SetTip(laneTestHash(1)))
	require.NotNil(t, lanereader.Current().Snapshot(), "the index is ready")

	shadow.run()

	require.Equal(t, notReady+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonNotReady))
	require.Equal(t, unread, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneCannotJudge, lanereader.ReasonSpenderUnread), "not judged without its pages")
	require.Equal(t, pages, laneMetric(t, "teranode_lane_pruner_extra_reads_total", map[string]string{"store": lanereader.PruneStoreAerospike, "kind": "page"}))
}

// An unmined spender's slot is checked against its record only for parents today keeps, or whose
// bins carried the spender; each failure of the two reads counts unread, a record with no position
// no_position, and a missing one no_record.
func TestLaneShadowChecksAnUnminedSpendersSlot(t *testing.T) {
	installLaneIndex(t, laneIndexForTests(t))

	parent := chainhash.HashH([]byte("parent"))
	stale, missing, old := chainhash.HashH([]byte("stale")), chainhash.HashH([]byte("missing")), chainhash.HashH([]byte("old"))

	checks := func() []laneSlotCheck {
		return []laneSlotCheck{
			{parent: parent, output: 0, pos: laneUnmined},                    // read the entry: stale
			{parent: parent, output: 1, pos: laneUnmined, spender: &missing}, // carried: no record
			{parent: parent, output: 2, pos: laneUnmined, spender: &old},     // carried: no position
			{parent: parent, output: 3, pos: laneUnmined},                    // entry unspent: unread
		}
	}

	slotChecks := func(outcome string) float64 {
		return laneMetric(t, "teranode_lane_pruner_slot_checks_total", map[string]string{"store": lanereader.PruneStoreAerospike, "outcome": outcome})
	}

	for _, tc := range []struct {
		name      string
		fail      int // the read that fails, 1 or 2; 0 for none
		cancelled bool
		want      map[string]float64
		calls     int
		// first runs during the first read, as a read outliving its bound or a spent budget would.
		first func(svc *Service)
	}{
		{name: "the pass is cancelled", cancelled: true, want: map[string]float64{lanereader.SlotCheckUnread: 4}},
		{name: "the first read leaves a read stale", calls: 1, want: map[string]float64{lanereader.SlotCheckUnread: 4},
			first: func(svc *Service) { svc.lanePageReadsStale.Add(1) }},
		{name: "the first read spends the budget", calls: 1, want: map[string]float64{lanereader.SlotCheckUnread: 4},
			first: func(svc *Service) {
				spent := time.Now().Add(-time.Second)
				svc.laneJudgeDeadline.Store(&spent)
			}},
		{name: "both reads answer", calls: 2, want: map[string]float64{
			lanereader.SlotCheckMismatch: 1, lanereader.SlotCheckNoRecord: 1, lanereader.SlotCheckNoPosition: 1, lanereader.SlotCheckUnread: 1}},
		{name: "the entry read fails", fail: 1, calls: 2, want: map[string]float64{
			lanereader.SlotCheckNoRecord: 1, lanereader.SlotCheckNoPosition: 1, lanereader.SlotCheckUnread: 2}},
		{name: "the record read fails", fail: 2, calls: 2, want: map[string]float64{lanereader.SlotCheckUnread: 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newTestService(t)
			calls := 0

			svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
				calls++
				if calls == tc.fail {
					return aerospike.ErrTimeout
				}

				if calls == 1 && tc.first != nil {
					tc.first(svc)
				}

				for _, r := range records {
					br := r.BatchRec()

					if calls == 1 {
						entry := spentUtxo("e", stale)
						if len(records) > 1 && r == records[1] {
							entry = entry[:32]
						}

						br.Record = &aerospike.Record{Key: br.Key, Bins: aerospike.BinMap{svc.fieldUtxos: entry}}

						continue
					}

					switch {
					case bytesEqualDigest(br.Key, missing):
						br.Err = aerospike.ErrKeyNotFound
					case bytesEqualDigest(br.Key, old):
						br.Record = &aerospike.Record{Key: br.Key, Bins: aerospike.BinMap{}}
					default:
						br.Record = &aerospike.Record{Key: br.Key, Bins: aerospike.BinMap{fields.LanePosition.String(): int(lane.ToSigned(lane.Pack(9, 1000)))}}
					}
				}

				return nil
			}

			before := map[string]float64{}
			for outcome := range tc.want {
				before[outcome] = slotChecks(outcome)
			}

			l := &laneShadow{s: svc, judge: lanereader.Current().PruneJudge(lanereader.PruneStoreAerospike)}

			if tc.cancelled {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				l.ctx = ctx
			}

			l.checkUnminedSlots(checks())
			l.judge.Done()

			require.Equal(t, tc.calls, calls, "the entry read, then the record read")

			for outcome, n := range tc.want {
				require.Equal(t, before[outcome]+n, slotChecks(outcome), outcome)
			}
		})
	}

	// A mismatch is moved only when the spender's record lists the slot's input as owed, and then to
	// the record's own position, within a bound, unless the pass's budget is spent.
	own := lane.Pack(9, 1000)

	for _, tc := range []struct {
		name    string
		owed    interface{} // the spender record's slotMovesOwed bin, nil for none
		spend   bool        // the record read spends the pass's budget
		moveErr error
		want    string
		moved   bool
	}{
		{name: "the record lists the input", owed: []interface{}{3, 0}, want: lanereader.SlotCheckOwed, moved: true},
		{name: "the record owes every input", owed: []interface{}{-1}, want: lanereader.SlotCheckOwed, moved: true},
		{name: "the record lists another input", owed: []interface{}{1}, want: lanereader.SlotCheckMismatch},
		{name: "the record lists nothing", want: lanereader.SlotCheckMismatch},
		{name: "the budget runs out before the move", owed: []interface{}{0}, spend: true, want: lanereader.SlotCheckOwed},
		{name: "a failed move waits for a later pass", owed: []interface{}{0}, moveErr: aerospike.ErrTimeout, want: lanereader.SlotCheckOwed, moved: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newTestService(t)
			calls := 0

			svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
				calls++

				br := records[0].BatchRec()

				if calls == 1 {
					br.Record = &aerospike.Record{Key: br.Key, Bins: aerospike.BinMap{svc.fieldUtxos: spentUtxo("e", stale)}}

					return nil
				}

				require.True(t, bytesEqualDigest(br.Key, stale), "the spender's master record")

				read, isRead := records[0].(*aerospike.BatchRead)
				require.True(t, isRead)
				require.Empty(t, read.BinNames, "the record read asks for the position and one input's count, not whole bins")
				require.Len(t, read.Ops, 2, "the record read asks for the position and one input's count, not whole bins")

				// The server counts, in the owed list, the checked input (0, from the entry) and the
				// mark of every input.
				bins := aerospike.BinMap{fields.LanePosition.String(): int(lane.ToSigned(own))}
				if list, isList := tc.owed.([]interface{}); isList {
					bins[fields.SlotMovesOwed.String()] = len(slices.DeleteFunc(slices.Clone(list), func(v interface{}) bool { return v != 0 && v != -1 }))
				}

				br.Record = &aerospike.Record{Key: br.Key, Bins: bins}

				if tc.spend {
					spent := time.Now().Add(-time.Second)
					svc.laneJudgeDeadline.Store(&spent)
				}

				return nil
			}

			var moved []OwedSlot

			svc.moveOwedSlots = func(ctx context.Context, owed []OwedSlot) error {
				_, bounded := ctx.Deadline()
				require.True(t, bounded, "the move is bounded")

				moved = owed

				return tc.moveErr
			}

			before := slotChecks(tc.want)

			l := &laneShadow{s: svc, judge: lanereader.Current().PruneJudge(lanereader.PruneStoreAerospike)}
			l.checkUnminedSlots([]laneSlotCheck{{parent: parent, output: 4, pos: laneUnmined}})
			l.judge.Done()

			require.Equal(t, 2, calls, "the two reads the check always made, and no other")
			require.Equal(t, before+1, slotChecks(tc.want))

			if tc.moved {
				require.Equal(t, []OwedSlot{{Parent: parent, Output: 4, Entry: spentUtxo("e", stale), From: laneUnmined, To: own}}, moved)
			} else {
				require.Nil(t, moved, "nothing moved")
			}
		})
	}

	t.Run("nothing to check reads nothing", func(t *testing.T) {
		svc := newTestService(t)
		svc.batchOperateFn = func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) error {
			t.Fatal("no read")

			return nil
		}

		l := &laneShadow{s: svc, judge: lanereader.Current().PruneJudge(lanereader.PruneStoreAerospike)}
		l.checkUnminedSlots(nil)
	})

	t.Run("a stale read skips the check", func(t *testing.T) {
		svc := newTestService(t)
		svc.lanePageReadsStale.Add(1)
		svc.batchOperateFn = func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) error {
			t.Fatal("no read")

			return nil
		}

		unread := slotChecks(lanereader.SlotCheckUnread)

		l := &laneShadow{s: svc, judge: lanereader.Current().PruneJudge(lanereader.PruneStoreAerospike)}
		l.checkUnminedSlots(checks())
		l.judge.Done()

		require.Equal(t, unread+4, slotChecks(lanereader.SlotCheckUnread))
	})

	t.Run("defensive bins carry the spender", func(t *testing.T) {
		svc := newTestService(t)

		l := &laneShadow{s: svc}
		rec := &aerospike.Result{Record: &aerospike.Record{Bins: aerospike.BinMap{svc.fieldUtxos: []interface{}{spentUtxo("e", stale), make([]byte, 32)}}}}

		require.Equal(t, spentUtxo("e", stale), l.entryFromBins(rec, 0))
		require.Equal(t, &stale, spenderOfEntry(l.entryFromBins(rec, 0)))
		require.Nil(t, l.entryFromBins(rec, 1), "unspent")
		require.Nil(t, l.entryFromBins(rec, 2), "past the list")
		require.Nil(t, l.entryFromBins(rec, uint32(svc.utxoBatchSize)), "on a page") //nolint:gosec // a test batch size

		delete(rec.Record.Bins, svc.fieldUtxos)
		require.Nil(t, l.entryFromBins(rec, 0), "the query did not carry the bin")
	})
}

// bytesEqualDigest reports whether key is txID's master record key.
func bytesEqualDigest(key *aerospike.Key, txID chainhash.Hash) bool {
	want, err := aerospike.NewKey(key.Namespace(), key.SetName(), uaerospike.CalculateKeySourceInternal(&txID, 0))

	return err == nil && string(want.Digest()) == string(key.Digest())
}
