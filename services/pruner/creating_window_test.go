package pruner

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/stretchr/testify/require"
)

// windowStore files creating records at unminedSince heights for the lanes window, on top of the
// sweep's fake store, and records every range read.
type windowStore struct {
	*fakeSweepStore

	filed      map[chainhash.Hash]uint32
	ranges     [][2]uint32
	batchReads int
	maxBatch   int
	// rangeErrs is popped once per range read; a nil entry or an empty list reads.
	rangeErrs []error
	batchErr  error
}

func newWindowStore(t *testing.T) *windowStore {
	t.Helper()

	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	return &windowStore{
		fakeSweepStore: &fakeSweepStore{NullStore: ns, getResp: map[chainhash.Hash]*meta.Data{}},
		filed:          map[chainhash.Hash]uint32{},
	}
}

// file adds a creating record at height whose re-spend fails on a locked parent, so no pass heals it.
func (w *windowStore) file(height uint32, vout uint32) chainhash.Hash {
	tx := oneOutputTx(vout)
	hash := *tx.TxIDChainHash()

	w.filed[hash] = height
	w.getResp[hash] = &meta.Data{Tx: tx, Creating: true, Attempt: sweepToken, UnminedSince: height}
	w.spendErr = errors.NewTxLockedError("parent locked")

	return hash
}

func (w *windowStore) QueryCreatingTxsInRange(_ context.Context, from, before uint32) ([]utxo.CreatingTx, error) {
	w.ranges = append(w.ranges, [2]uint32{from, before})

	if len(w.rangeErrs) > 0 {
		err := w.rangeErrs[0]
		w.rangeErrs = w.rangeErrs[1:]

		if err != nil {
			return nil, err
		}
	}

	var found []utxo.CreatingTx

	for hash, height := range w.filed {
		md, ok := w.getResp[hash]
		if ok && (md.Creating || md.Hold) && height >= max(from, 1) && height < before {
			found = append(found, utxo.CreatingTx{Hash: hash, UnminedSince: height})
		}
	}

	slices.SortFunc(found, func(a, b utxo.CreatingTx) int { return cmp.Compare(a.UnminedSince, b.UnminedSince) })

	return found, nil
}

func (w *windowStore) BatchDecorate(_ context.Context, items []*utxo.UnresolvedMetaData, _ ...fields.FieldName) error {
	w.batchReads += len(items)
	w.maxBatch = max(w.maxBatch, len(items))

	for _, item := range items {
		md, ok := w.getResp[item.Hash]
		if !ok {
			item.Err = errors.NewTxNotFoundError("not found")

			continue
		}

		snapshot := *md
		item.Data = &snapshot
	}

	return w.batchErr
}

func newWindowServer(t *testing.T, store utxo.Store) *Server {
	t.Helper()

	s := newSweepServer(t, store)
	s.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

	return s
}

// pass runs one sweep pass at height and returns the window range it read and what it took.
func pass(t *testing.T, s *Server, w *windowStore, height uint32) (window [2]uint32, taken []chainhash.Hash) {
	t.Helper()

	before := len(w.ranges)
	hashes, err := s.staleCreatingTxs(t.Context(), height, s.settings.Pruner.CreatingTxSweepMinAgeBlocks, 1000)
	require.NoError(t, err)
	require.Greater(t, len(w.ranges), before, "the pass read its window")

	return w.ranges[before], hashes
}

// The first pass after a start reads exactly the 36 heights below its top. Each later pass reads the
// heights since the last pass's top less a margin of 3, so a record at the newest height is found and a
// skipped stretch is read once.
func TestCreatingWindowReadsEachHeightOnce(t *testing.T) {
	w := newWindowStore(t)
	s := newWindowServer(t, w)

	lowest := w.file(981_401, 3)
	below := w.file(981_400, 4)

	newest := w.file(981_437, 1)
	skipped := w.file(981_441, 2)

	window, taken := pass(t, s, w, 981_439)
	require.Equal(t, [2]uint32{981_401, 981_437}, window, "the first pass after a start looks back 36 heights")
	require.Equal(t, [][2]uint32{{981_401, 981_437}, {1, 981_401}}, w.ranges, "and the band reads below its start")
	require.Equal(t, []chainhash.Hash{lowest, below}, taken)

	window, taken = pass(t, s, w, 981_440)
	require.Equal(t, [2]uint32{981_434, 981_438}, window, "one new height and a margin of 3")
	require.Equal(t, []chainhash.Hash{newest, lowest, below}, taken)

	// Notifications for 981,441 to 981,445 were skipped.
	window, taken = pass(t, s, w, 981_446)
	require.Equal(t, [2]uint32{981_435, 981_444}, window)
	require.Contains(t, taken, skipped)
}

// The first pass after a start reaches back from the lowest block the pruner was told of, though it
// skipped that block's passes. Its window reads at most the look-back (0 means 36) below its top, and
// the band starts at the reach, so a long catch-up never makes one wide read.
func TestCreatingWindowFirstPassReachesBackFromTheFirstNotification(t *testing.T) {
	for _, tc := range []struct {
		name     string
		lookBack uint32
		notified []uint32
		want     [2]uint32
		start    uint32
		late     uint32
		recorded uint32
		// firstSlice is where the band's slice on the pass after the first begins; gap is a record
		// between the recorded start and the reach, read once the first cycle wraps.
		firstSlice uint32
		gap        uint32
	}{
		{name: "990 replaced in the queue before a pass ran", lookBack: 36, notified: []uint32{990, 995}, want: [2]uint32{962, 998}, start: 952, late: 955},
		{name: "a long catch-up from 100", lookBack: 36, notified: []uint32{100}, want: [2]uint32{962, 998}, start: 62},
		{name: "look-back 0", lookBack: 0, want: [2]uint32{962, 998}, start: 962},
		{name: "900 after a restart with the band start recorded at 500", lookBack: 36, notified: []uint32{900}, want: [2]uint32{962, 998}, start: 500, late: 870, recorded: 500, firstSlice: 862, gap: 600},
		{name: "an ordinary restart with the band start recorded at 500", lookBack: 36, want: [2]uint32{962, 998}, start: 500, recorded: 500, firstSlice: 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWindowStore(t)
			s := newWindowServer(t, w)
			s.settings.Pruner.CreatingTxSweepStartLookBack = tc.lookBack
			s.pruneNotify = make(chan pruneSignal, 1)

			for _, h := range tc.notified {
				s.replacePruneSignal(pruneSignal{blockHeight: h})
			}

			if len(tc.notified) > 0 {
				require.Equal(t, tc.notified[len(tc.notified)-1], (<-s.pruneNotify).blockHeight, "precondition: the queue kept the latest")
			}

			if tc.recorded != 0 {
				s.blockchainClient = newFloorChain(t, 0).client
				r := tc.recorded
				require.NoError(t, s.blockchainClient.SetState(t.Context(), creatingSweepBandStartKey, []byte{byte(r), byte(r >> 8), byte(r >> 16), byte(r >> 24)}))
			}

			var late, gap chainhash.Hash
			if tc.late != 0 {
				late = w.file(tc.late, 1)
			}

			if tc.gap != 0 {
				gap = w.file(tc.gap, 2)
			}

			window, taken := pass(t, s, w, 1_000)
			require.Equal(t, tc.want, window)
			require.Equal(t, tc.start, s.creatingWin.bandStart, "the band starts at the reach")

			var lateAt, gapAt uint32
			if slices.Contains(taken, late) {
				lateAt = 1_000
			}

			for height := uint32(1_001); height < 1_400; height++ {
				before := len(w.ranges)
				_, taken = pass(t, s, w, height)

				if height == 1_001 && tc.firstSlice != 0 {
					require.True(t, slices.ContainsFunc(w.ranges[before:], func(r [2]uint32) bool { return r[0] == tc.firstSlice }), "the first slice reads from %d: %v", tc.firstSlice, w.ranges[before:])
				}

				if lateAt == 0 && tc.late != 0 && slices.Contains(taken, late) {
					lateAt = height
				}

				if gapAt == 0 && tc.gap != 0 && slices.Contains(taken, gap) {
					gapAt = height
				}

				if (tc.late == 0 || lateAt != 0) && (tc.gap == 0 || gapAt != 0) && height > 1_001 {
					break
				}
			}

			if tc.late != 0 {
				require.True(t, lateAt != 0 && lateAt < 1_020, "the band reads the heights the window left out first, read at %d", lateAt)
			}

			if tc.gap != 0 {
				require.NotZero(t, gapAt, "the band reads the heights between its start and the reach once the first cycle wraps")
			}
		})
	}
}

// The startup pruning signal counts too, though a block notification replaces it in the queue.
func TestCreatingWindowCountsTheStartupSignal(t *testing.T) {
	w := newWindowStore(t)
	s := newWindowServer(t, w)
	s.blockchainClient = newFloorChain(t, 20).client
	s.settings.Pruner.BlockTrigger = settings.PrunerBlockTriggerOnBlockMined
	s.pruneNotify = make(chan pruneSignal, 1)

	s.triggerInitialPruning(t.Context())
	s.replacePruneSignal(pruneSignal{blockHeight: 25})

	require.Equal(t, uint32(20), s.lowestNotified.Load())
}

// A window whose read failed is read again from the same lower edge by the next pass.
func TestCreatingWindowReadsAFailedWindowAgain(t *testing.T) {
	w := newWindowStore(t)
	s := newWindowServer(t, w)

	missed := w.file(981_437, 1)

	pass(t, s, w, 981_439)

	w.rangeErrs = []error{errors.NewStorageError("the query failed")}
	window, _ := pass(t, s, w, 981_440)
	require.Equal(t, [2]uint32{981_434, 981_438}, window)

	window, taken := pass(t, s, w, 981_441)
	require.Equal(t, [2]uint32{981_434, 981_439}, window)
	require.Contains(t, taken, missed)
}

// A record the sweep cannot heal is listed and read by key on every later pass, though the window
// has moved past its height, until it is final or gone.
func TestCreatingWindowListsARecordUntilItIsFinalOrGone(t *testing.T) {
	for _, tc := range []struct {
		name   string
		settle func(w *windowStore, hash chainhash.Hash)
	}{
		{name: "final", settle: func(w *windowStore, hash chainhash.Hash) { w.getResp[hash].Creating = false }},
		{name: "gone", settle: func(w *windowStore, hash chainhash.Hash) { delete(w.getResp, hash) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWindowStore(t)
			s := newWindowServer(t, w)

			stuck := w.file(197, 1)

			s.sweepCreatingTxs(t.Context(), 200)
			require.Equal(t, []chainhash.Hash{stuck}, w.spends, "the window found it and the pass tried it")
			require.Contains(t, s.creatingWin.list, stuck)
			require.Zero(t, w.batchReads, "a record the window just found is not read again")

			s.sweepCreatingTxs(t.Context(), 210)

			reads := len(w.ranges)
			s.sweepCreatingTxs(t.Context(), 220)
			require.Equal(t, [2]uint32{205, 218}, w.ranges[reads], "the window no longer reaches its height")
			require.Equal(t, 2, w.batchReads, "it was read by key on each pass")
			require.Equal(t, []chainhash.Hash{stuck, stuck, stuck}, w.spends, "and tried again")

			tc.settle(w, stuck)

			s.sweepCreatingTxs(t.Context(), 221)
			require.Equal(t, 3, w.batchReads)
			require.Len(t, w.spends, 3, "a record that is %s is not tried", tc.name)
			require.NotContains(t, s.creatingWin.list, stuck)
		})
	}
}

// A hold keeps the creating state, so it stays listed until it is gone.
func TestCreatingWindowKeepsAHoldListed(t *testing.T) {
	for _, md := range []meta.Data{{Hold: true, Creating: true}, {Hold: true}} {
		t.Run(fmt.Sprintf("creating=%v", md.Creating), func(t *testing.T) {
			w := newWindowStore(t)
			s := newWindowServer(t, w)

			hold := w.file(97, 1)
			w.getResp[hold] = &meta.Data{Hold: true, Creating: true}

			_, taken := pass(t, s, w, 100)
			require.Equal(t, []chainhash.Hash{hold}, taken)

			w.getResp[hold] = &md

			pass(t, s, w, 120)
			require.Equal(t, 1, w.batchReads, "precondition: the pass read it by key")
			require.Contains(t, s.creatingWin.list, hold)

			delete(w.getResp, hold)
			pass(t, s, w, 121)
			require.NotContains(t, s.creatingWin.list, hold)
		})
	}
}

// With more listed records than the per-pass cap, each pass takes the ones that waited longest, so a
// record that stays stuck does not hold back the others.
func TestCreatingWindowTakesListedRecordsInTurn(t *testing.T) {
	w := newWindowStore(t)
	s := newWindowServer(t, w)

	a, b, c := w.file(97, 1), w.file(97, 2), w.file(97, 3)

	pass(t, s, w, 100)

	seen := map[chainhash.Hash]int{}

	for height := uint32(110); height < 113; height++ {
		taken, err := s.staleCreatingTxs(t.Context(), height, 2, 2)
		require.NoError(t, err)
		require.Len(t, taken, 2)

		for _, h := range taken {
			seen[h]++
		}
	}

	require.Equal(t, map[chainhash.Hash]int{a: 2, b: 2, c: 2}, seen)
}

// While records wait on the list, the records the window finds take at most half the pass, so a full
// list still has its entries read and retired.
func TestCreatingWindowKeepsHalfThePassForListedRecords(t *testing.T) {
	w := newWindowStore(t)
	s := newWindowServer(t, w)
	s.settings.Pruner.CreatingTxSweepListLimit = 1

	listed := w.file(97, 1)
	pass(t, s, w, 100)

	w.file(105, 2)
	w.file(106, 3)
	w.file(107, 4)

	taken, err := s.staleCreatingTxs(t.Context(), 110, 2, 2)
	require.NoError(t, err)
	require.Len(t, taken, 2)
	require.Contains(t, taken, listed, "the full list's entry is still read")
	require.Equal(t, 1, w.batchReads)

	// With a cap of 1 the one slot alternates between the listed record and those the window finds.
	tookListed := 0

	for height := uint32(111); height < 113; height++ {
		taken, err = s.staleCreatingTxs(t.Context(), height, 2, 1)
		require.NoError(t, err)
		require.Len(t, taken, 1)

		if taken[0] == listed {
			tookListed++
		}
	}

	require.Equal(t, 1, tookListed, "one of two passes takes the listed record")

	// So a listed record that went final is read and retired.
	w.getResp[listed].Creating = false

	for height := uint32(113); height < 115; height++ {
		_, err = s.staleCreatingTxs(t.Context(), height, 2, 1)
		require.NoError(t, err)
	}

	require.Equal(t, 3, w.batchReads)
	require.NotContains(t, s.creatingWin.list, listed)
}

// A full list and a stuck window prefix must not keep a later healable record out of every pass.
func TestCreatingWindowFullListEventuallyHealsLaterRecord(t *testing.T) {
	w := newWindowStore(t)
	s := newWindowServer(t, w)
	s.settings.Pruner.CreatingTxSweepListLimit = 1
	s.settings.Pruner.CreatingTxSweepMaxPerPass = 2

	listed := w.file(97, 1)
	w.getResp[listed].Tx = nil
	s.sweepCreatingTxs(t.Context(), 100)
	require.Contains(t, s.creatingWin.list, listed)

	prefix := w.file(105, 2)
	w.getResp[prefix].Tx = nil
	suffix := w.file(106, 3)
	w.getResp[suffix].Attempt = nil // It can be healed by clearing its creating state.

	for height := uint32(110); height < 114 && !slices.Contains(w.finalized, suffix); height++ {
		s.sweepCreatingTxs(t.Context(), height)
	}

	require.Contains(t, w.finalized, suffix, "the later record must reach the healing loop")

	// A store may return the same candidates in a different order on each pass.
	s.creatingWin.hasFreshAfter = false
	s.creatingWin.passes = 0
	s.creatingWin.list = map[chainhash.Hash]uint64{listed: 0}
	first := s.takeListed(t.Context(), 110, []chainhash.Hash{prefix, suffix}, 2)
	second := s.takeListed(t.Context(), 111, []chainhash.Hash{suffix, prefix}, 2)
	require.NotEqual(t, first[0], second[0], "both fresh records must get a turn despite a changed query order")
}

// Listed records are read by key in batches of at most 1,000, below Aerospike's batch limit.
func TestCreatingWindowReadsListedRecordsInBatches(t *testing.T) {
	w := newWindowStore(t)
	s := newWindowServer(t, w)

	for vout := range uint32(1_500) {
		w.file(97, vout)
	}

	pass(t, s, w, 100)
	require.Len(t, s.creatingWin.list, 1_500)

	taken, err := s.staleCreatingTxs(t.Context(), 110, 2, 3_000)
	require.NoError(t, err)
	require.Len(t, taken, 1_500)
	require.Equal(t, 1_500, w.batchReads)
	require.Equal(t, creatingListReadBatch, w.maxBatch)

	// A failed batch can carry partial results; none may retire a listed record.
	a, b := w.file(97, 1_501), w.file(97, 1_502)
	s.creatingWin.list = map[chainhash.Hash]uint64{a: 0, b: 1}
	delete(w.getResp, a)
	w.getResp[b].Creating = false
	w.batchErr = errors.NewStorageError("batch failed")
	taken = s.readListed(t.Context(), 110, []turnOf{{hash: a}, {hash: b}})
	require.ElementsMatch(t, []chainhash.Hash{a, b}, taken)
	require.Contains(t, s.creatingWin.list, a)
	require.Contains(t, s.creatingWin.list, b)
	w.batchErr = nil
	require.Empty(t, s.readListed(t.Context(), 111, []turnOf{{hash: a}, {hash: b}}))
	require.Empty(t, s.creatingWin.list)
}

// A record the window finds while the list is full is still tried, and the next window starts no
// higher than its height, so it is read again rather than lost.
func TestCreatingWindowKeepsItsEdgeAtARecordTheFullListLeftOut(t *testing.T) {
	w := newWindowStore(t)
	s := newWindowServer(t, w)
	s.settings.Pruner.CreatingTxSweepListLimit = 2

	w.file(105, 1)
	w.file(110, 2)
	w.file(120, 3)

	window, taken := pass(t, s, w, 140)
	require.Equal(t, [2]uint32{102, 138}, window)
	require.Len(t, taken, 3, "the record left off the list is still tried")
	require.Len(t, s.creatingWin.list, 2)

	window, _ = pass(t, s, w, 141)
	require.Equal(t, [2]uint32{120, 139}, window, "the window starts at the record left out")
}

// The band walks the heights between the first window at lanes, recorded in the blockchain state,
// and the window, so after a restart it reaches a record older than the look-back within its cycle.
func TestCreatingBandReachesAnOldRecordWithinItsCycle(t *testing.T) {
	chain := newFloorChain(t, 0)

	first := newWindowServer(t, newWindowStore(t))
	first.blockchainClient = chain.client

	window, _ := pass(t, first, first.utxoStore.(*windowStore), 1_000)
	require.Equal(t, uint32(962), window[0])

	recorded, err := chain.client.GetState(t.Context(), creatingSweepBandStartKey)
	require.NoError(t, err)
	require.Equal(t, []byte{0xc2, 0x03, 0, 0}, recorded, "height 962 was recorded")

	// The restart loses the list; the record filed at 1,000 is far below the new look-back, and one a
	// reorg window or a block validated below the start filed at 950 is below the band's start.
	w := newWindowStore(t)
	old := w.file(1_000, 1)
	belowStart := w.file(950, 2)

	restarted := newWindowServer(t, w)
	restarted.blockchainClient = chain.client

	_, taken := pass(t, restarted, w, 1_300)
	require.Equal(t, []chainhash.Hash{belowStart}, taken, "the first band read after a start reads below the start")

	found := 0

	for height := uint32(1_301); height < 1_301+defaultCreatingBandCycle; height++ {
		_, taken = pass(t, restarted, w, height)
		if slices.Contains(taken, old) {
			found = int(height)

			break
		}
	}

	require.NotZero(t, found, "the band reached the record within one cycle")
	require.Equal(t, uint32(962), restarted.creatingWin.bandStart, "the restart read the recorded start")

	again, err := chain.client.GetState(t.Context(), creatingSweepBandStartKey)
	require.NoError(t, err)
	require.Equal(t, recorded, again, "the start is recorded once")
}

// A record filed below the band's start after it was recorded, as by a block validated below it, is read
// when the band starts its next cycle, though the window moves up faster than the band's 18 heights a
// pass, since a cycle ends at the window's edge as it stood when the cycle began.
func TestCreatingBandReadsBelowItsStartEachCycle(t *testing.T) {
	for _, tc := range []struct {
		name string
		step uint32
	}{
		{name: "a height a pass", step: 1},
		{name: "30 heights a pass", step: 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWindowStore(t)
			s := newWindowServer(t, w)

			pass(t, s, w, 1_000)
			require.Equal(t, uint32(962), s.creatingWin.bandStart)

			late := w.file(900, 1)

			found := false

			for height := 1_000 + tc.step; height < 1_000+tc.step*2*defaultCreatingBandCycle && !found; height += tc.step {
				_, taken := pass(t, s, w, height)
				found = slices.Contains(taken, late)
			}

			require.True(t, found, "the band read below its start again")
		})
	}
}

// A band start that could not be recorded is recorded later at the lowest window edge read, so a
// record the first window found stays above it.
func TestCreatingBandStartIsTheFirstWindowEdge(t *testing.T) {
	chain := &failingChain{ClientI: newFloorChain(t, 0).client, fail: map[string]int{"SetState": 1}}

	w := newWindowStore(t)
	s := newWindowServer(t, w)
	s.blockchainClient = chain

	pass(t, s, w, 1_000)
	pass(t, s, w, 1_001)

	recorded, err := chain.GetState(t.Context(), creatingSweepBandStartKey)
	require.NoError(t, err)
	require.Equal(t, []byte{0xc2, 0x03, 0, 0}, recorded, "height 962, the first window's edge, not the second's")
}

// failingChain fails the next fail[name] calls of a blockchain method, then reads the real chain. For
// GetBlockHeadersByHeight it fails only reads that start at failHeight.
type failingChain struct {
	blockchain.ClientI

	fail       map[string]int
	failHeight uint32
}

func (f *failingChain) failing(name string) error {
	if f.fail[name] == 0 {
		return nil
	}

	f.fail[name]--

	return errors.NewServiceError("%s failed", name)
}

func (f *failingChain) SetState(ctx context.Context, key string, data []byte) error {
	if err := f.failing("SetState"); err != nil {
		return err
	}

	return f.ClientI.SetState(ctx, key, data)
}

func (f *failingChain) GetBlockHeadersByHeight(ctx context.Context, start, end uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if start == f.failHeight {
		if err := f.failing("GetBlockHeadersByHeight"); err != nil {
			return nil, nil, err
		}
	}

	return f.ClientI.GetBlockHeadersByHeight(ctx, start, end)
}

// A missing state key reaches the pruner through the blockchain service's gRPC error wrapping, and is
// still read as "nothing recorded"; any other failure is not.
func TestCreatingBandStartReadsAMissingKeyOverGRPC(t *testing.T) {
	require.True(t, isNoStateEntry(errors.UnwrapGRPC(errors.WrapGRPC(sql.ErrNoRows))))
	require.True(t, isNoStateEntry(sql.ErrNoRows))
	require.False(t, isNoStateEntry(errors.UnwrapGRPC(errors.WrapGRPC(errors.NewServiceError("connection refused")))))
}

// The band's slice is its range over the cycle, rounded up, never more than 18 heights, and never past
// the cycle's top.
func TestCreatingBandSlice(t *testing.T) {
	for _, tc := range []struct {
		below      uint32
		next       uint32
		cycle      uint32
		maxHeights uint32
		want       [2]uint32
	}{
		{below: 1_001, want: [2]uint32{1_000, 1_001}},
		{below: 1_145, want: [2]uint32{1_000, 1_002}},
		{below: 1_144, want: [2]uint32{1_000, 1_001}},
		{below: 100_000, want: [2]uint32{1_000, 1_018}},
		{below: 1_100, cycle: math.MaxUint32, want: [2]uint32{1_000, 1_001}},
		{below: 100_000, maxHeights: 1, want: [2]uint32{1_000, 1_001}},
		{below: 100_000, next: 99_990, want: [2]uint32{99_990, 100_000}},
	} {
		w := newWindowStore(t)
		s := newWindowServer(t, w)
		s.settings.Pruner.CreatingTxSweepBandCycleBlocks = tc.cycle
		s.settings.Pruner.CreatingTxSweepBandMaxHeights = tc.maxHeights
		s.creatingWin.bandStart, s.creatingWin.bandNext, s.creatingWin.bandEnd, s.creatingWin.bandFloorRead = 1_000, max(tc.next, 1_000), tc.below, true

		s.readCreatingBand(t.Context(), 0, tc.below)
		require.Equal(t, [][2]uint32{tc.want}, w.ranges, "below %d", tc.below)
	}

	w := newWindowStore(t)
	s := newWindowServer(t, w)
	s.creatingWin.bandStart, s.creatingWin.bandNext, s.creatingWin.bandEnd, s.creatingWin.bandFloorRead = 1_000, 1_000, 1_144, true
	w.rangeErrs = []error{errors.NewStorageError("band failed")}
	s.readCreatingBand(t.Context(), 0, 1_144)
	require.Equal(t, uint32(1_000), s.creatingWin.bandNext)
	s.readCreatingBand(t.Context(), 0, 1_144)
	require.Equal(t, [][2]uint32{{1_000, 1_001}, {1_000, 1_001}}, w.ranges)
	require.Equal(t, uint32(1_001), s.creatingWin.bandNext)
}

// A reorg moves the window's lower edge back to the height the chains forked at. If the pass after the
// reorg cannot read the block it compares against, the next pass finds the fork instead.
func TestCreatingWindowReachesBackToAFork(t *testing.T) {
	for _, tc := range []struct {
		name             string
		failedReads      int
		failHeight       uint32
		after, afterNext [2]uint32
	}{
		{name: "found at once", after: [2]uint32{10, 20}, afterNext: [2]uint32{17, 21}},
		{name: "found after a failed read", failedReads: 1, after: [2]uint32{15, 20}, afterNext: [2]uint32{10, 21}},
		{name: "current header read fails", failedReads: 1, failHeight: 22, after: [2]uint32{15, 20}, afterNext: [2]uint32{10, 21}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain := newFloorChain(t, 20)
			client := &failingChain{ClientI: chain.client, fail: map[string]int{}, failHeight: 20}

			w := newWindowStore(t)
			s := newWindowServer(t, w)
			s.blockchainClient = client

			window, _ := pass(t, s, w, 20)
			require.Equal(t, [2]uint32{1, 18}, window)

			// A longer chain forks off block 10 and becomes the main chain.
			extendFork(t, chain, 10, 23)

			client.fail["GetBlockHeadersByHeight"] = tc.failedReads
			if tc.failHeight != 0 {
				client.failHeight = tc.failHeight
			}

			window, _ = pass(t, s, w, 22)
			require.Equal(t, tc.after, window)

			window, _ = pass(t, s, w, 23)
			require.Equal(t, tc.afterNext, window)
		})
	}
}

// extendFork stores blocks from the main-chain block at forkHeight up to height on a new branch.
func extendFork(t *testing.T, c *floorChain, forkHeight, height uint32) {
	t.Helper()

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	prev := c.blocks[forkHeight]

	for h := forkHeight + 1; h <= height; h++ {
		blk := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				Timestamp:      1_729_259_727 + h,
				Nonce:          2_000_000 + h,
				HashPrevBlock:  &prev,
				HashMerkleRoot: &chainhash.Hash{},
				Bits:           *bits,
			},
			Height:           h,
			CoinbaseTx:       coinbase,
			TransactionCount: 1,
		}

		_, _, err := c.store.StoreBlock(t.Context(), blk, "")
		require.NoError(t, err)

		prev = *blk.Hash()
	}

	best, _, err := c.store.GetBestBlockHeader(t.Context())
	require.NoError(t, err)
	require.Equal(t, prev, *best.Hash(), "precondition: the fork is the main chain")
}

// On a real Aerospike: a record the window found and could not heal is read by key from the list, healed
// on a later pass once its parent unlocks, and dropped once the read finds it final.
func TestCreatingWindowHealsAListedRecordOnAerospike(t *testing.T) {
	ctx := t.Context()
	store := newSweepAerospikeStore(t)

	parent := bt.NewTx()
	require.NoError(t, parent.From(fmt.Sprintf("%064x", 9301), 0, "51", 5_000_000))
	require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000_000))

	_, err := store.Create(ctx, parent, 100)
	require.NoError(t, err)

	child := bt.NewTx()
	require.NoError(t, child.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), parent.Outputs[0].Satoshis))
	child.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 900_000))

	hash := *child.TxIDChainHash()

	_, err = store.Create(ctx, child, 997, utxo.WithCreating(true))
	require.NoError(t, err)
	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true))

	s := newWindowServer(t, store)

	s.sweepCreatingTxs(ctx, 1000)
	s.sweepCreatingTxs(ctx, 1010)
	require.Contains(t, s.creatingWin.list, hash, "the window found it and the locked parent kept it creating")
	require.Equal(t, uint32(1005), s.creatingWin.nextFrom, "precondition: the next window starts above its height")

	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, false))

	s.sweepCreatingTxs(ctx, 1020)

	done := &meta.Data{}
	require.NoError(t, store.GetMeta(ctx, &hash, done))
	require.False(t, done.Creating, "the pass took it from the list, past the window, and completed it")
	require.Contains(t, s.creatingWin.list, hash, "it leaves the list on the next read")

	s.sweepCreatingTxs(ctx, 1021)
	require.NotContains(t, s.creatingWin.list, hash)
}

// At off and shadow the sweep issues today's query over the whole range, with the per-pass cap.
func TestCreatingSweepOffAndShadowIssueTodaysQuery(t *testing.T) {
	for _, m := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow} {
		w := newWindowStore(t)
		s := newSweepServer(t, w)
		s.settings.UtxoStore.LaneMigration = m

		s.sweepCreatingTxs(t.Context(), 500)

		require.Equal(t, []uint32{498}, w.queryBefore, "%s", m)
		require.Equal(t, 1000, w.lastLimit, "%s", m)
		require.Empty(t, w.ranges, "%s reads no window", m)
	}
}
