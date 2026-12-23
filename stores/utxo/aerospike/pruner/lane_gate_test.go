package pruner

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// gateRecorder stands in for Aerospike in a unit test of the gate: it records the keys deleted and
// written, and answers page reads from pages, or fails them all with failPages.
type gateRecorder struct {
	mu        sync.Mutex
	deleted   map[string]bool
	written   map[string]bool
	pages     map[string]aerospike.BinMap
	failPages bool
	// writes is every write in order; failWrites the keys whose writes fail.
	writes     []string
	failWrites map[string]bool
	readSizes  []int
	// onWrite, when set, runs as each batch that writes arrives; onRead once each batch of reads answers.
	onWrite func()
	onRead  func()
}

func (g *gateRecorder) batchOperate(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	reads := 0

	for _, r := range records {
		if _, ok := r.(*aerospike.BatchRead); ok {
			reads++
		}
	}

	if g.onWrite != nil && len(records) > reads {
		g.onWrite()
	}

	if reads > 0 {
		g.readSizes = append(g.readSizes, reads)

		if g.onRead != nil {
			defer g.onRead()
		}

		// As the server refuses a batch over batch-max-requests.
		if reads > 5000 {
			return errors.NewStorageError("batch of %d keys over the server's limit", reads)
		}
	}

	for _, r := range records {
		switch op := r.(type) {
		case *aerospike.BatchDelete:
			g.deleted[string(op.Key.Digest())] = true
			op.ResultCode = types.OK
		case *aerospike.BatchWrite:
			digest := string(op.Key.Digest())
			g.writes = append(g.writes, digest)

			if g.failWrites[digest] {
				op.ResultCode = types.TIMEOUT
				op.Err = aerospike.ErrTimeout

				continue
			}

			g.written[digest] = true
			op.ResultCode = types.OK
		case *aerospike.BatchRead:
			if g.failPages {
				return errors.NewStorageError("page read failed")
			}

			if bins, ok := g.pages[string(op.Key.Digest())]; ok {
				op.Record = &aerospike.Record{Key: op.Key, Bins: bins}
			}
		}
	}

	return nil
}

// gateTestService is newTestService at rows: deletes and writes go to the returned recorder.
func gateTestService(t *testing.T) (*Service, *gateRecorder) {
	t.Helper()

	return gateTestServiceAt(t, settings.LaneMigrationRows)
}

// gateTestServiceAt is gateTestService at step, rows or lanes.
func gateTestServiceAt(t *testing.T, step settings.LaneMigration) (*Service, *gateRecorder) {
	t.Helper()

	svc := newTestService(t)
	svc.settings.Pruner.SkipDeletions = false
	svc.settings.UtxoStore.LaneMigration = step
	svc.fieldConflicting = fields.Conflicting.String()
	svc.laneDepth = 288
	// Below the lane depth. The recorder keeps which keys are written, not the delete height, so
	// TestLaneGatePushBackRacesAnUnspend, on Aerospike, is the test of the push-back's height.
	svc.blockHeightRetention = 8
	svc.laneGate = gatesOnLaneRule(step)
	svc.unminedSinceStale = stopsMinedWrite(step)

	rec := &gateRecorder{deleted: map[string]bool{}, written: map[string]bool{}, pages: map[string]aerospike.BinMap{}}
	svc.batchOperateFn = rec.batchOperate

	return svc, rec
}

// gateRecord is a record of the transaction named name, page num of it, carrying bins.
func gateRecord(t *testing.T, s *Service, name string, num uint32, bins aerospike.BinMap) *aerospike.Result {
	t.Helper()

	txID := chainhash.HashH([]byte(name))

	key, err := aerospike.NewKey(s.namespace, s.set, uaerospike.CalculateKeySourceInternal(&txID, num))
	require.NoError(t, err)

	bins[s.fieldTxID] = txID.CloneBytes()
	bins[s.fieldExternal] = false

	return &aerospike.Result{Record: &aerospike.Record{Key: key, Bins: bins}}
}

// laneTestHash is the hash laneTestIndex gives the block with id.
func laneTestHash(id uint32) chainhash.Hash {
	var h chainhash.Hash
	binary.LittleEndian.PutUint32(h[:], id)
	h[31] = 3

	return h
}

// extendLaneTestIndex adds main-chain block 301 to idx, taking positions, and moves the tip to it.
func extendLaneTestIndex(t *testing.T, idx *lane.Index, positions ...uint64) {
	t.Helper()
	require.NoError(t, extendLaneIndex(idx, positions...))
}

func extendLaneIndex(idx *lane.Index, positions ...uint64) error {
	var rows []lane.MapRow

	for _, p := range positions {
		l, pos := lane.Unpack(p)

		r, err := lane.BuildMapRows(l, roaring64.BitmapOf(pos))
		if err != nil {
			return err
		}

		rows = append(rows, r...)
	}

	if err := idx.AddBlock(lane.IndexBlock{ID: 301, Height: 301, Hash: laneTestHash(301), Parent: laneTestHash(300)}, rows); err != nil {
		return err
	}

	return idx.SetTip(laneTestHash(301))
}

func lanePushbacks(t *testing.T, reason, outcome string) float64 {
	return laneMetric(t, "teranode_lane_pruner_pushbacks_total", map[string]string{"store": lanereader.PruneStoreAerospike, "reason": reason, "outcome": outcome})
}

// At rows and lanes a record today deletes goes only when the lane rule deletes it too or it is a
// conflict loser; a keep moves its delete height back, a passing cannot-judge reason writes nothing.
func TestLaneGateDecidesEachRecordTodayDeletes(t *testing.T) {
	signed := func(p uint64) int { return int(lane.ToSigned(p)) }

	lanePos, slots, spent := fields.LanePosition.String(), fields.SpendingLanePositions.String(), fields.SpentUtxos.String()
	totalExtra, unmined, conflicting := fields.TotalExtraRecs.String(), fields.UnminedSince.String(), fields.Conflicting.String()

	spentBy := func(p uint64) aerospike.BinMap {
		return aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(p)}
	}

	const (
		fateDelete = "delete"
		fateRetry  = "retry"
		fatePush   = "push"
		fateBehind = "behind"
		fateFailed = "push failed"
		fateWould  = "would push"
		// fateKeptLoser: a conflict loser at lanes, taken out before the gate, its delete height cleared.
		fateKeptLoser = "kept loser"
	)

	backfillSentinel := lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)

	cases := []struct {
		name string
		// index is the lane index judged against, laneIndexForTests when nil; height the pass's
		// height, 300 (the index's tip) when 0.
		index     func(t *testing.T) *lane.Index
		height    uint32
		bins      aerospike.BinMap
		page      aerospike.BinMap
		failPages bool
		// failPageWrite fails the page's push-back write.
		failPageWrite bool
		// dryRun sets pruner_skipDeletions; cancel cancels the pass's context before the push-back.
		dryRun, cancel bool
		// step is the migration step, rows when empty. At lanes the records keep their create's
		// unminedSince, as once the mined write stops, and the lane rule alone judges it.
		step   settings.LaneMigration
		lanes  string
		reason string
		fate   string
	}{
		{name: "settled", bins: spentBy(laneSettled), lanes: lanereader.PruneDelete, reason: lanereader.ReasonSettled, fate: fateDelete},
		{name: "zero-output parent mined deep", bins: aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 0},
			lanes: lanereader.PruneDelete, reason: lanereader.ReasonSettled, fate: fateDelete},
		{name: "a spender quick validation stored no record for", bins: spentBy(lane.CheckpointSpender),
			lanes: lanereader.PruneDelete, reason: lanereader.ReasonSettled, fate: fateDelete},
		{name: "shallow spender", bins: spentBy(laneShallow), lanes: lanereader.PruneKeep, reason: lanereader.ReasonSpenderShallow, fate: fatePush},
		{name: "unmined spender", bins: spentBy(laneUnmined), lanes: lanereader.PruneKeep, reason: lanereader.ReasonSpenderUnmined, fate: fatePush},
		{name: "spender only a fork block took", bins: spentBy(laneForkOnly), lanes: lanereader.PruneKeep, reason: lanereader.ReasonSpenderOffChain, fate: fatePush},
		{name: "unmined zero-output parent", bins: aerospike.BinMap{totalExtra: 0, lanePos: signed(laneUnminedParent), spent: 0},
			lanes: lanereader.PruneKeep, reason: lanereader.ReasonParentUnmined, fate: fatePush},
		{name: "spender with no position", bins: aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 1},
			lanes: lanereader.PruneCannotJudge, reason: lanereader.ReasonNoPosition, fate: fatePush},
		{name: "coinbase no row takes", bins: aerospike.BinMap{totalExtra: 0, fields.IsCoinbase.String(): true, lanePos: signed(laneUnminedParent), spent: 1, slots: slotPositions(laneSettled)},
			lanes: lanereader.PruneCannotJudge, reason: lanereader.ReasonCoinbase, fate: fatePush},
		{name: "conflict loser", bins: aerospike.BinMap{totalExtra: 0, unmined: 3, conflicting: true, lanePos: signed(laneUnminedParent), spent: 0},
			lanes: lanereader.PruneKeep, reason: lanereader.ReasonConflicting, fate: fateDelete},
		{name: "conflict loser at lanes", step: settings.LaneMigrationLanes,
			bins:  aerospike.BinMap{totalExtra: 0, unmined: 3, conflicting: true, lanePos: signed(laneUnminedParent), spent: 0},
			lanes: lanereader.PruneKeep, reason: lanereader.ReasonConflicting, fate: fateKeptLoser},
		{name: "paged parent, page settled", bins: aerospike.BinMap{totalExtra: 1, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneSettled)},
			page: aerospike.BinMap{spent: 1, slots: slotPositions(laneSettled)}, lanes: lanereader.PruneDelete, reason: lanereader.ReasonSettled, fate: fateDelete},
		{name: "paged parent, page spender unmined", bins: aerospike.BinMap{totalExtra: 1, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneSettled)},
			page: aerospike.BinMap{spent: 1, slots: slotPositions(laneUnmined)}, lanes: lanereader.PruneKeep, reason: lanereader.ReasonSpenderUnmined, fate: fatePush},
		{name: "paged parent, its page's push-back fails", bins: aerospike.BinMap{totalExtra: 1, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneSettled)},
			page: aerospike.BinMap{spent: 1, slots: slotPositions(laneUnmined)}, failPageWrite: true,
			lanes: lanereader.PruneKeep, reason: lanereader.ReasonSpenderUnmined, fate: fateFailed},
		{name: "shallow spender on a dry run", bins: spentBy(laneShallow), dryRun: true,
			lanes: lanereader.PruneKeep, reason: lanereader.ReasonSpenderShallow, fate: fateWould},
		{name: "shallow spender on a cancelled dry run", bins: spentBy(laneShallow), dryRun: true, cancel: true,
			lanes: lanereader.PruneKeep, reason: lanereader.ReasonSpenderShallow, fate: fateWould},
		{name: "shallow spender, pass cancelled", bins: spentBy(laneShallow), cancel: true,
			lanes: lanereader.PruneKeep, reason: lanereader.ReasonSpenderShallow, fate: fateFailed},
		{name: "paged parent, page unread", bins: aerospike.BinMap{totalExtra: 1, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneSettled)},
			page: aerospike.BinMap{spent: 1, slots: slotPositions(laneSettled)}, failPages: true,
			lanes: lanereader.PruneCannotJudge, reason: lanereader.ReasonSpenderUnread, fate: fateRetry},
		{name: "spender in a lane the index never loaded", bins: spentBy(lane.Pack(11, 5)),
			lanes: lanereader.PruneCannotJudge, reason: lanereader.ReasonNotLoaded, fate: fateRetry},
		{name: "a main-chain block with no rows", index: func(t *testing.T) *lane.Index {
			idx := laneIndexForTests(t)
			extendLaneTestIndex(t, idx)

			return idx
		}, height: 301, bins: spentBy(laneUnmined), lanes: lanereader.PruneCannotJudge, reason: lanereader.ReasonNoRows, fate: fateRetry},
		{name: "index with no tip yet", index: func(*testing.T) *lane.Index { return lane.NewIndex(100) }, bins: spentBy(laneSettled),
			lanes: lanereader.PruneCannotJudge, reason: lanereader.ReasonNotReady, fate: fateRetry},
		{name: "index behind the pass, shallow", height: 301, bins: spentBy(laneShallow),
			lanes: lanereader.PruneKeep, reason: lanereader.ReasonSpenderShallow, fate: fateBehind},
		{name: "index behind the pass, settled", height: 301, bins: spentBy(laneSettled),
			lanes: lanereader.PruneDelete, reason: lanereader.ReasonSettled, fate: fateDelete},
		{name: "lane 255 position 1 with its genesis row", index: func(t *testing.T) *lane.Index {
			return laneTestIndex(t, map[uint32][]uint64{1: {backfillSentinel}, 150: {laneSettledParent}}, nil)
		}, bins: spentBy(backfillSentinel), lanes: lanereader.PruneDelete, reason: lanereader.ReasonSettled, fate: fateDelete},
		{name: "lane 255 position 1 without its genesis row", bins: spentBy(backfillSentinel),
			lanes: lanereader.PruneCannotJudge, reason: lanereader.ReasonNotLoaded, fate: fateRetry},
		{name: "settled parent still marked unmined, at lanes", step: settings.LaneMigrationLanes,
			bins:  aerospike.BinMap{totalExtra: 0, unmined: 3, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneSettled)},
			lanes: lanereader.PruneDelete, reason: lanereader.ReasonSettled, fate: fateDelete},
		{name: "unmined parent marked unmined, at lanes", step: settings.LaneMigrationLanes,
			bins:  aerospike.BinMap{totalExtra: 0, unmined: 3, lanePos: signed(laneUnminedParent), spent: 1, slots: slotPositions(laneSettled)},
			lanes: lanereader.PruneKeep, reason: lanereader.ReasonParentUnmined, fate: fatePush},
		{name: "settled parent, unmined spender, marked unmined, at lanes", step: settings.LaneMigrationLanes,
			bins:  aerospike.BinMap{totalExtra: 0, unmined: 3, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneUnmined)},
			lanes: lanereader.PruneKeep, reason: lanereader.ReasonSpenderUnmined, fate: fatePush},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			idx := laneIndexForTests(t)
			if c.index != nil {
				idx = c.index(t)
			}

			installLaneIndex(t, idx)

			height := c.height
			if height == 0 {
				height = 300
			}

			step := c.step
			if step == "" {
				step = settings.LaneMigrationRows
			}

			svc, rec := gateTestServiceAt(t, step)
			rec.failPages = c.failPages

			parent := gateRecord(t, svc, c.name, 0, c.bins)

			var page *aerospike.Key

			if c.page != nil {
				page = gateRecord(t, svc, c.name, 1, aerospike.BinMap{}).Record.Key
				rec.pages[string(page.Digest())] = c.page

				if c.failPageWrite {
					rec.failWrites = map[string]bool{string(page.Digest()): true}
				}
			}

			today := lanereader.PruneDelete
			if c.fate == fateKeptLoser {
				today = lanereader.PruneKeep
			}

			verdicts := laneVerdicts(t, today, c.lanes, c.reason)
			pushed := lanePushbacks(t, c.reason, lanereader.PushbackPushed)
			failed := lanePushbacks(t, c.reason, lanereader.PushbackFailed)
			behind := lanePushbacks(t, c.reason, lanereader.PushbackIndexBehind)
			would := lanePushbacks(t, c.reason, lanereader.PushbackWould)

			svc.settings.Pruner.SkipDeletions = c.dryRun

			ctx := context.Background()
			if c.cancel {
				cancelled, cancel := context.WithCancel(ctx)
				cancel()

				ctx = cancelled
			}

			processed, skipped, err := svc.processRecordChunk(ctx, height, []*aerospike.Result{parent})
			require.NoError(t, err)
			require.Equal(t, verdicts+1, laneVerdicts(t, today, c.lanes, c.reason), "the verdict")

			deleted := rec.deleted[string(parent.Record.Key.Digest())]
			written := rec.written[string(parent.Record.Key.Digest())]

			switch c.fate {
			case fateDelete:
				require.True(t, deleted)
				require.Equal(t, 1, processed)
				require.Zero(t, skipped)

				if page != nil {
					require.True(t, rec.deleted[string(page.Digest())], "the page goes with its master")
				}
			case fatePush:
				require.False(t, deleted)
				require.True(t, written, "the delete height moves back")
				require.Equal(t, pushed+1, lanePushbacks(t, c.reason, lanereader.PushbackPushed))

				if page == nil {
					require.Equal(t, []string{string(parent.Record.Key.Digest())}, rec.writes, "the push-back alone, no unmined clear")
				}

				if page != nil {
					require.False(t, rec.deleted[string(page.Digest())])
					// The page is raised before its master, and not versioned after it, since the
					// recorder's master write returns no version.
					require.Equal(t, []string{string(page.Digest()), string(parent.Record.Key.Digest())}, rec.writes, "the page first")
				}
			case fateFailed:
				require.False(t, deleted)
				require.False(t, written, "a master whose page missed the push-back stays due")
				require.Equal(t, failed+1, lanePushbacks(t, c.reason, lanereader.PushbackFailed))
			case fateWould:
				require.False(t, deleted)
				require.Empty(t, rec.written, "a dry run writes nothing")
				require.Equal(t, would+1, lanePushbacks(t, c.reason, lanereader.PushbackWould))
			case fateRetry, fateBehind:
				require.False(t, deleted)
				require.Empty(t, rec.written, "nothing is written; the next pass judges it again")
				require.Equal(t, pushed, lanePushbacks(t, c.reason, lanereader.PushbackPushed))
			case fateKeptLoser:
				require.False(t, deleted)
				require.Equal(t, []string{string(parent.Record.Key.Digest())}, rec.writes, "its delete height is cleared, with no push-back")
				require.Zero(t, processed)
				require.Zero(t, skipped)
			}

			if c.fate != fateDelete && c.fate != fateKeptLoser {
				require.Zero(t, processed)
				require.Equal(t, 1, skipped, "a kept record counts skipped")
			}

			if c.fate == fateBehind {
				require.Equal(t, behind+1, lanePushbacks(t, c.reason, lanereader.PushbackIndexBehind))
			}
		})
	}
}

// warnRecorder records the warnings the lane reader logs.
type warnRecorder struct {
	ulogger.TestLogger
	mu    sync.Mutex
	lines []string
}

func (w *warnRecorder) Warnf(format string, args ...interface{}) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.lines = append(w.lines, fmt.Sprintf(format, args...))
}

func (w *warnRecorder) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return len(w.lines)
}

// A parent today deletes and the lane rule keeps is a disagreement at shadow, logged. At lanes the
// gate's verdict is the decision, so nothing is logged, and the verdict is counted all the same.
func TestLaneGateLogsNoDisagreement(t *testing.T) {
	signed := func(p uint64) int { return int(lane.ToSigned(p)) }

	for _, tc := range []struct {
		step      settings.LaneMigration
		wantLines int
	}{
		{settings.LaneMigrationShadow, 1},
		{settings.LaneMigrationLanes, 0},
	} {
		t.Run(string(tc.step), func(t *testing.T) {
			recorder := &warnRecorder{}
			lanereader.InstallIndex(recorder, laneIndexForTests(t))
			t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

			svc, _ := gateTestServiceAt(t, tc.step)
			svc.laneDepth = 288

			verdicts := laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow)

			parent := gateRecord(t, svc, "shallow spender "+string(tc.step), 0, aerospike.BinMap{fields.TotalExtraRecs.String(): 0,
				fields.LanePosition.String(): signed(laneSettledParent), fields.SpentUtxos.String(): 1, fields.SpendingLanePositions.String(): slotPositions(laneShallow)})

			_, _, err := svc.processRecordChunk(context.Background(), 300, []*aerospike.Result{parent})
			require.NoError(t, err)

			require.Equal(t, verdicts+1, laneVerdicts(t, lanereader.PruneDelete, lanereader.PruneKeep, lanereader.ReasonSpenderShallow), "counted as before")
			require.Equal(t, tc.wantLines, recorder.count())
		})
	}
}

// With defensive mode on, a conflict loser's parent references are cleared at rows before it goes, and
// it is kept when they cannot be. At lanes it is kept, so they are left alone. No child is read (the
// service has no client to read them with).
func TestLaneGateClearsAConflictLosersParentRefsOnlyToDeleteIt(t *testing.T) {
	signed := func(p uint64) int { return int(lane.ToSigned(p)) }

	for _, tc := range []struct {
		name      string
		step      settings.LaneMigration
		clear     error
		clears    int
		processed int
		skipped   int
	}{
		{name: "rows, cleared, deleted", step: settings.LaneMigrationRows, clears: 1, processed: 1},
		{name: "rows, not cleared, kept", step: settings.LaneMigrationRows, clear: errors.NewServiceError("boom"), clears: 1, skipped: 1},
		{name: "lanes, kept", step: settings.LaneMigrationLanes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installLaneIndex(t, laneIndexForTests(t))

			svc, rec := gateTestServiceAt(t, tc.step)
			svc.defensiveEnabled = true
			svc.verifyChildren = false

			var cleared []chainhash.Hash

			svc.clearParentRefs = func(_ context.Context, h *chainhash.Hash) error {
				cleared = append(cleared, *h)

				return tc.clear
			}

			loser := gateRecord(t, svc, "loser "+tc.name, 0, aerospike.BinMap{fields.TotalExtraRecs.String(): 0, fields.UnminedSince.String(): 3, fields.Conflicting.String(): true,
				fields.LanePosition.String(): signed(laneUnminedParent), fields.SpentUtxos.String(): 0})

			processed, skipped, err := svc.processRecordChunk(context.Background(), 300, []*aerospike.Result{loser})
			require.NoError(t, err)
			require.Len(t, cleared, tc.clears)
			require.Equal(t, tc.processed == 1, rec.deleted[string(loser.Record.Key.Digest())])
			require.Equal(t, tc.processed, processed)
			require.Equal(t, tc.skipped, skipped)
		})
	}
}

// A chunk whose delete batch fails after judging never makes its push-backs: they count failed, so
// a kept parent is never left uncounted.
func TestLaneGateCountsThePushBacksOfAnAbandonedChunk(t *testing.T) {
	installLaneIndex(t, laneIndexForTests(t))

	svc, rec := gateTestService(t)

	signed := func(p uint64) int { return int(lane.ToSigned(p)) }
	spentBy := func(p uint64) aerospike.BinMap {
		return aerospike.BinMap{fields.TotalExtraRecs.String(): 0, fields.LanePosition.String(): signed(laneSettledParent),
			fields.SpentUtxos.String(): 1, fields.SpendingLanePositions.String(): slotPositions(p)}
	}

	settled := gateRecord(t, svc, "abandoned settled", 0, spentBy(laneSettled))
	kept := gateRecord(t, svc, "abandoned kept", 0, spentBy(laneShallow))

	failed := lanePushbacks(t, lanereader.ReasonSpenderShallow, lanereader.PushbackFailed)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := svc.processRecordChunk(ctx, 300, []*aerospike.Result{settled, kept})
	require.Error(t, err, "the delete batch of a cancelled pass fails")
	require.Empty(t, rec.written, "nothing is pushed back")
	require.Equal(t, failed+1, lanePushbacks(t, lanereader.ReasonSpenderShallow, lanereader.PushbackFailed))
}

// laneBatch sends nothing when its check before the send finds the pass cancelled, leaving each
// record without an answer, which every caller counts as a failed batch; at shadow or live it sends.
func TestLaneBatchChecksThePassBeforeSending(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	for _, c := range []struct {
		name string
		ctx  context.Context
		sent bool
	}{
		{name: "shadow", sent: true},
		{name: "a live pass", ctx: context.Background(), sent: true},
		{name: "a cancelled pass", ctx: cancelled},
	} {
		t.Run(c.name, func(t *testing.T) {
			svc, _ := gateTestService(t)
			l := &laneShadow{s: svc}

			key, keyErr := aerospike.NewKey(svc.namespace, svc.set, []byte("k"))
			require.NoError(t, keyErr)

			records := []aerospike.BatchRecordIfc{aerospike.NewBatchWrite(nil, key)}
			sent := false

			err := l.laneBatch(c.ctx, records, func([]aerospike.BatchRecordIfc) error {
				sent = true

				return nil
			})

			require.Equal(t, c.sent, sent)

			if c.sent {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, types.NO_RESPONSE, records[0].BatchRec().ResultCode, "no answer, so the caller counts it failed")
			}
		})
	}
}

// A pass cancelled while a kept parent's pages are raised sends no further page batch and no master
// write: the parent counts failed and its master stays due for the next pass.
func TestLaneGateStopsPushingBackOnceCancelled(t *testing.T) {
	// pages is the kept parent's page count; sent the page writes the cancelled pass still sends.
	for _, c := range []struct {
		name        string
		pages, sent int
	}{
		{name: "cancelled between page batches", pages: maxPageClearBatch + 1, sent: maxPageClearBatch},
		{name: "cancelled in the last page batch", pages: 1, sent: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			installLaneIndex(t, laneIndexForTests(t))

			svc, rec := gateTestService(t)

			parent := gateRecord(t, svc, c.name, 0, aerospike.BinMap{fields.TotalExtraRecs.String(): c.pages, fields.LanePosition.String(): int(lane.ToSigned(laneSettledParent)),
				fields.SpentUtxos.String(): 1, fields.SpendingLanePositions.String(): slotPositions(laneSettled)})

			unminedPage := aerospike.BinMap{fields.SpentUtxos.String(): 1, fields.SpendingLanePositions.String(): slotPositions(laneUnmined)}
			for num := 1; num <= c.pages; num++ {
				rec.pages[string(gateRecord(t, svc, c.name, uint32(num), aerospike.BinMap{}).Record.Key.Digest())] = unminedPage //nolint:gosec // a small page number
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			rec.onWrite = cancel

			failed := lanePushbacks(t, lanereader.ReasonSpenderUnmined, lanereader.PushbackFailed)

			_, skipped, err := svc.processRecordChunk(ctx, 300, []*aerospike.Result{parent})
			require.NoError(t, err)
			require.Equal(t, 1, skipped)
			require.Len(t, rec.writes, c.sent, "only the page batches already sent")
			require.False(t, rec.written[string(parent.Record.Key.Digest())], "the master stays due")
			require.Equal(t, failed+1, lanePushbacks(t, lanereader.ReasonSpenderUnmined, lanereader.PushbackFailed))
		})
	}
}

// Page reads go in batches under Aerospike's limit on one batch's keys, so a chunk whose masters have
// more pages than that between them is still judged.
func TestLaneGateReadsPagesInBoundedBatches(t *testing.T) {
	// pages is each master's page count; cancel cancels the pass once the first page batch answers.
	for _, c := range []struct {
		name      string
		pages     map[string]int
		cancel    bool
		processed int
		readSizes []int
	}{
		{name: "two masters over the batch limit", pages: map[string]int{"big": 4_999, "small": 2}, processed: 2,
			readSizes: []int{maxPageClearBatch, 5_001 - maxPageClearBatch}},
		{name: "cancelled after the first batch", pages: map[string]int{"one": maxPageClearBatch + 1}, cancel: true,
			readSizes: []int{maxPageClearBatch}},
	} {
		t.Run(c.name, func(t *testing.T) {
			installLaneIndex(t, laneIndexForTests(t))

			svc, rec := gateTestService(t)

			settledPage := aerospike.BinMap{fields.SpentUtxos.String(): 1, fields.SpendingLanePositions.String(): slotPositions(laneSettled)}

			chunk := make([]*aerospike.Result, 0, len(c.pages))

			for name, pages := range c.pages {
				parent := gateRecord(t, svc, name, 0, aerospike.BinMap{fields.TotalExtraRecs.String(): pages, fields.LanePosition.String(): int(lane.ToSigned(laneSettledParent)),
					fields.SpentUtxos.String(): 1, fields.SpendingLanePositions.String(): slotPositions(laneSettled)})
				chunk = append(chunk, parent)

				for num := 1; num <= pages; num++ {
					rec.pages[string(gateRecord(t, svc, name, uint32(num), aerospike.BinMap{}).Record.Key.Digest())] = settledPage //nolint:gosec // a small page number
				}
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if c.cancel {
				rec.onRead = cancel
			}

			processed, _, err := svc.processRecordChunk(ctx, 300, chunk)
			require.NoError(t, err)
			require.Equal(t, c.processed, processed, "masters judged settled")
			require.Equal(t, c.readSizes, rec.readSizes)
			require.Empty(t, rec.writes, "nothing written")
		})
	}
}

// At rows a chunk waits for the lane index's tip to reach the pass's height, within the pass's
// wait, so a spender the next block makes deep enough is judged settled rather than kept.
func TestLaneGateWaitsForTheIndex(t *testing.T) {
	// A spender in block 201: 99 deep at tip 300, 100 deep at tip 301.
	spender := lane.Pack(9, 60)

	for _, wait := range []time.Duration{5 * time.Second, 0} {
		idx := laneTestIndex(t, map[uint32][]uint64{150: {laneSettledParent}, 201: {spender}}, nil)
		installLaneIndex(t, idx)

		was := laneIndexWait
		laneIndexWait = wait

		t.Cleanup(func() { laneIndexWait = was })

		svc, rec := gateTestService(t)
		svc.startLanePass()

		parent := gateRecord(t, svc, "waits", 0, aerospike.BinMap{fields.TotalExtraRecs.String(): 0,
			fields.LanePosition.String(): int(lane.ToSigned(laneSettledParent)), fields.SpentUtxos.String(): 1,
			fields.SpendingLanePositions.String(): slotPositions(spender)})

		moved := make(chan error, 1)

		go func() {
			time.Sleep(100 * time.Millisecond)
			moved <- extendLaneIndex(idx, lane.Pack(250, 301))
		}()

		behind := lanePushbacks(t, lanereader.ReasonSpenderShallow, lanereader.PushbackIndexBehind)

		_, _, err := svc.processRecordChunk(context.Background(), 301, []*aerospike.Result{parent})
		require.NoError(t, err)

		require.NoError(t, <-moved)

		if wait > 0 {
			require.True(t, rec.deleted[string(parent.Record.Key.Digest())], "judged at tip 301 the spender is settled")

			continue
		}

		require.False(t, rec.deleted[string(parent.Record.Key.Digest())])
		require.Empty(t, rec.written, "a keep against a lagging index writes nothing")
		require.Equal(t, behind+1, lanePushbacks(t, lanereader.ReasonSpenderShallow, lanereader.PushbackIndexBehind))
	}
}

// The wait ends with the pass's: an index that never reaches the height holds a pass no longer.
func TestLaneGateWaitIsBounded(t *testing.T) {
	installLaneIndex(t, laneIndexForTests(t))

	was := laneIndexWait
	laneIndexWait = 200 * time.Millisecond

	t.Cleanup(func() { laneIndexWait = was })

	svc, _ := gateTestService(t)
	svc.startLanePass()

	start := time.Now()
	svc.waitLaneIndex(context.Background(), 1000)
	require.Less(t, time.Since(start), laneIndexWait+300*time.Millisecond, "the wait, with room for the scheduler")
	require.GreaterOrEqual(t, time.Since(start), 150*time.Millisecond)

	// A later chunk of the same pass does not wait again.
	start = time.Now()
	svc.waitLaneIndex(context.Background(), 1000)
	require.Less(t, time.Since(start), 50*time.Millisecond)
}

// At rows judging is the gate, so the pass's judging budget does not stop it: a paged parent's
// pages are still read and both rules still decide.
func TestLaneGateHasNoPassBudget(t *testing.T) {
	installLaneIndex(t, laneIndexForTests(t))

	spend := laneJudgePassBudget
	laneJudgePassBudget = -time.Second

	t.Cleanup(func() { laneJudgePassBudget = spend })

	svc, rec := gateTestService(t)
	svc.startLanePass()

	bins := aerospike.BinMap{fields.TotalExtraRecs.String(): 1, fields.LanePosition.String(): int(lane.ToSigned(laneSettledParent)),
		fields.SpentUtxos.String(): 1, fields.SpendingLanePositions.String(): slotPositions(laneSettled)}
	parent := gateRecord(t, svc, "past budget", 0, bins)
	page := gateRecord(t, svc, "past budget", 1, aerospike.BinMap{}).Record.Key
	rec.pages[string(page.Digest())] = aerospike.BinMap{fields.SpentUtxos.String(): 1, fields.SpendingLanePositions.String(): slotPositions(laneSettled)}

	processed, _, err := svc.processRecordChunk(context.Background(), 300, []*aerospike.Result{parent})
	require.NoError(t, err)
	require.Equal(t, 1, processed)
	require.True(t, rec.deleted[string(parent.Record.Key.Digest())])
	require.True(t, rec.deleted[string(page.Digest())])
}

// At rows with no lane reader in the process the chunk is kept whole, nothing written.
func TestLaneGateKeepsEverythingWithoutAReader(t *testing.T) {
	lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
	require.Nil(t, lanereader.Current())

	svc, rec := gateTestService(t)

	parent := gateRecord(t, svc, "no reader", 0, aerospike.BinMap{fields.TotalExtraRecs.String(): 0})

	processed, skipped, err := svc.processRecordChunk(context.Background(), 300, []*aerospike.Result{parent})
	require.NoError(t, err)
	require.Zero(t, processed)
	require.Equal(t, 1, skipped, "a kept record counts skipped")
	require.Empty(t, rec.deleted)
	require.Empty(t, rec.written)
}

// gateOnAerospike is a started Service at rows over an Aerospike container, one partition worker
// and one record a chunk, judging against laneIndexForTests, and a put of a record due at height 5.
func gateOnAerospike(t *testing.T) (*Service, *uaerospike.Client, func(name string, num uint32, bins aerospike.BinMap) *aerospike.Key) {
	t.Helper()

	return gateOnAerospikeAt(t, settings.LaneMigrationRows)
}

// gateOnAerospikeAt is gateOnAerospike at the lane migration step.
func gateOnAerospikeAt(t *testing.T, step settings.LaneMigration) (*Service, *uaerospike.Client, func(name string, num uint32, bins aerospike.BinMap) *aerospike.Key) {
	t.Helper()

	return gateOnAerospikeWith(t, step, false)
}

// gateOnAerospikeWith is gateOnAerospikeAt with pruner_utxoDefensiveEnabled set to defensive. It checks
// that the service gates on the lane rule at rows and lanes only, and installs the lane index at the
// steps that stamp lane positions.
func gateOnAerospikeWith(t *testing.T, step settings.LaneMigration, defensive bool) (*Service, *uaerospike.Client, func(name string, num uint32, bins aerospike.BinMap) *aerospike.Key) {
	t.Helper()

	tSettings := createTestSettings()
	tSettings.UtxoStore.LaneMigration = step
	tSettings.Pruner.UTXODefensiveEnabled = defensive
	tSettings.GlobalBlockHeightRetention = 288
	tSettings.Pruner.UTXOPartitionQueries = 1
	tSettings.Pruner.UTXOChunkSize = 1

	service, client, _ := startPrunerService(t, tSettings)
	require.Equal(t, gatesOnLaneRule(step), service.laneGate)

	if step.Stamps() {
		installLaneIndex(t, laneIndexForTests(t))
	}

	put := func(name string, num uint32, bins aerospike.BinMap) *aerospike.Key {
		txID := chainhash.HashH([]byte(name))

		key, err := aerospike.NewKey("test", "test", uaerospike.CalculateKeySourceInternal(&txID, num))
		require.NoError(t, err)

		bins[fields.TxID.String()] = txID.CloneBytes()
		bins[fields.DeleteAtHeight.String()] = 5
		require.NoError(t, client.Put(aerospike.NewWritePolicy(0, 0), key, bins))

		return key
	}

	return service, client, put
}

// dahOf is the record's deleteAtHeight and dahVer, -1 for an absent bin.
func dahOf(t *testing.T, client *uaerospike.Client, key *aerospike.Key) (dah, version int) {
	t.Helper()

	rec, err := client.Get(nil, key, fields.DeleteAtHeight.String(), fields.DAHVersion.String())
	require.NoError(t, err)

	dah, version = -1, -1

	if v, ok := rec.Bins[fields.DeleteAtHeight.String()].(int); ok {
		dah = v
	}

	if v, ok := rec.Bins[fields.DAHVersion.String()].(int); ok {
		version = v
	}

	return dah, version
}

// A real pass at rows, and at lanes with and without defensive mode: settled records and an orphan
// page go; an unmined parent and a paged parent with an unmined spender stay, pushed to the pass's
// height plus the lane depth. A conflict loser goes at rows; at lanes it stays and loses its delete
// height, its page too. At lanes defensive mode's child check is not run.
func TestLaneGatePrunesOnAerospike(t *testing.T) {
	for _, tc := range []struct {
		step      settings.LaneMigration
		defensive bool
	}{
		{settings.LaneMigrationRows, false},
		{settings.LaneMigrationLanes, false},
		{settings.LaneMigrationLanes, true},
	} {
		step := tc.step

		t.Run(fmt.Sprintf("%s/defensive=%t", step, tc.defensive), func(t *testing.T) {
			service, client, put := gateOnAerospikeWith(t, step, tc.defensive)

			signed := func(p uint64) int { return int(lane.ToSigned(p)) }

			lanePos, slots, spent := fields.LanePosition.String(), fields.SpendingLanePositions.String(), fields.SpentUtxos.String()
			totalExtra := fields.TotalExtraRecs.String()

			// master is a master's bins, marked unmined at lanes, as once the mined write stops.
			master := func(bins aerospike.BinMap) aerospike.BinMap {
				if step == settings.LaneMigrationLanes {
					bins[fields.UnminedSince.String()] = 3
				}

				return bins
			}

			spentByChild := putUnstableChild(t, client, "settled's child")

			settled := put("settled", 0, master(aerospike.BinMap{totalExtra: 0, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneSettled),
				fields.Utxos.String(): []interface{}{spentByChild}}))
			keptMaster := put("kept paged", 0, master(aerospike.BinMap{totalExtra: 1, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneSettled)}))
			keptPage := put("kept paged", 1, aerospike.BinMap{spent: 1, slots: slotPositions(laneUnmined)})
			goneMaster := put("deleted paged", 0, master(aerospike.BinMap{totalExtra: 1, lanePos: signed(laneSettledParent), spent: 1, slots: slotPositions(laneSettled)}))
			// A page keeps the conflicting flag its create wrote; this master has since won.
			gonePage := put("deleted paged", 1, aerospike.BinMap{spent: 1, slots: slotPositions(laneSettled), fields.Conflicting.String(): true})
			orphan := put("orphan", 1, aerospike.BinMap{spent: 0})
			unminedParent := put("unmined parent", 0, master(aerospike.BinMap{totalExtra: 0, lanePos: signed(laneUnminedParent), spent: 1, slots: slotPositions(laneSettled)}))
			loser := put("loser", 0, aerospike.BinMap{totalExtra: 0, fields.UnminedSince.String(): 3, fields.Conflicting.String(): true,
				lanePos: signed(laneUnminedParent), spent: 0})
			loserMaster := put("paged loser", 0, aerospike.BinMap{totalExtra: 1, fields.UnminedSince.String(): 3, fields.Conflicting.String(): true,
				lanePos: signed(laneUnminedParent), spent: 0})
			loserPage := put("paged loser", 1, aerospike.BinMap{spent: 0})

			cleared := testutil.ToFloat64(prometheusUtxoDAHClearedLosers)
			pushed := lanePushbacks(t, lanereader.ReasonSpenderUnmined, lanereader.PushbackPushed)
			parentPushed := lanePushbacks(t, lanereader.ReasonParentUnmined, lanereader.PushbackPushed)
			skippedBefore := testutil.ToFloat64(prometheusUtxoRecordsSkippedUnmined)

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			_, err := service.Prune(ctx, 5, "<test-hash>")
			require.NoError(t, err)

			require.Equal(t, skippedBefore, testutil.ToFloat64(prometheusUtxoRecordsSkippedUnmined), "a page's master that has neither bin is still read as present")

			for name, key := range map[string]*aerospike.Key{"settled": settled, "paged master": goneMaster, "its page": gonePage, "orphan page": orphan} {
				exists, eerr := client.Exists(nil, key)
				require.NoError(t, eerr)
				require.False(t, exists, name)
			}

			for name, key := range map[string]*aerospike.Key{"conflict loser": loser, "paged loser": loserMaster, "its page": loserPage} {
				exists, eerr := client.Exists(nil, key)
				require.NoError(t, eerr)
				require.Equal(t, step == settings.LaneMigrationLanes, exists, name)

				if exists {
					dah, version := dahOf(t, client, key)
					require.Equal(t, -1, dah, name)
					require.Positive(t, version, name)
				}
			}

			// The page carries its master's version. A master and page in different chunks clear it twice.
			if step == settings.LaneMigrationLanes {
				_, masterVersion := dahOf(t, client, loserMaster)
				_, pageVersion := dahOf(t, client, loserPage)
				require.Equal(t, masterVersion, pageVersion)
			}

			wantCleared := 0.0
			if step == settings.LaneMigrationLanes {
				wantCleared = 3
			}

			require.Equal(t, wantCleared, testutil.ToFloat64(prometheusUtxoDAHClearedLosers)-cleared)

			// The master's write bumps its version; its page takes the version the query read, none, so 0.
			for name, want := range map[*aerospike.Key][2]int{keptMaster: {5 + 288, 1}, keptPage: {5 + 288, 0}, unminedParent: {5 + 288, 1}} {
				exists, eerr := client.Exists(nil, name)
				require.NoError(t, eerr)
				require.True(t, exists)

				dah, version := dahOf(t, client, name)
				require.Equal(t, want, [2]int{dah, version})
			}

			require.Equal(t, pushed+1, lanePushbacks(t, lanereader.ReasonSpenderUnmined, lanereader.PushbackPushed))
			require.Equal(t, parentPushed+1, lanePushbacks(t, lanereader.ReasonParentUnmined, lanereader.PushbackPushed))

			// Nothing is due at 5 any more.
			n, err := service.Prune(ctx, 5, "<test-hash>")
			require.NoError(t, err)
			require.Zero(t, n)
		})
	}
}

// At lanes the loser clear writes only while the master still reads conflicting and is not preserved,
// so a win since the query keeps the delete height it gave, and its pages are left alone.
func TestLanesLoserClearIsFilteredOnAerospike(t *testing.T) {
	service, client, put := gateOnAerospikeAt(t, settings.LaneMigrationLanes)

	conflicting, totalExtra := fields.Conflicting.String(), fields.TotalExtraRecs.String()
	dahBin := fields.DeleteAtHeight.String()

	won := put("won since the query", 0, aerospike.BinMap{totalExtra: 1, conflicting: true})
	wonPage := put("won since the query", 1, aerospike.BinMap{})

	// The record as the delete-at-height query hands it over.
	stale, err := client.Get(nil, won, service.queryBinNames()...)
	require.NoError(t, err)

	require.NoError(t, client.PutBins(nil, won, aerospike.NewBin(conflicting, false), aerospike.NewBin(dahBin, 400)))

	cleared := testutil.ToFloat64(prometheusUtxoDAHClearedLosers)

	_, _, chunkErr := service.processRecordChunk(context.Background(), 5, []*aerospike.Result{{Record: stale}})
	require.NoError(t, chunkErr)

	dah, version := dahOf(t, client, won)
	require.Equal(t, [2]int{400, -1}, [2]int{dah, version}, "the winner")

	pageDAH, _ := dahOf(t, client, wonPage)
	require.Equal(t, 5, pageDAH, "the winner's page")

	// A master with no conflicting bin, or preserved, is filtered out rather than failing. A service
	// of its own counts the errors: the started one's logger is read by its goroutines.
	logger := &errorCountLogger{Logger: ulogger.TestLogger{}}
	counting, newErr := NewService(service.settings, Options{Logger: logger, Client: client, ExternalStore: memory.New(),
		Namespace: "test", Set: "test", IndexWaiter: &MockIndexWaiter{Client: client, Namespace: "test", Set: "test"}})
	require.NoError(t, newErr)

	noFlag := put("no conflicting bin", 0, aerospike.BinMap{totalExtra: 0})
	preserved := put("preserved loser", 0, aerospike.BinMap{totalExtra: 0, conflicting: true, fields.PreserveUntil.String(): 500})

	require.Zero(t, counting.clearUnminedDAH(context.Background(), []*dahClear{{masterKey: noFlag}, {masterKey: preserved}}))
	require.Zero(t, logger.errors)

	for _, key := range []*aerospike.Key{noFlag, preserved} {
		dah, _ = dahOf(t, client, key)
		require.Equal(t, 5, dah)
	}

	require.Equal(t, cleared, testutil.ToFloat64(prometheusUtxoDAHClearedLosers))
}

// putUnstableChild writes a child record that defensive mode's child check calls unstable, with
// unminedSince set and no blockHeights, and returns the utxos bytes of an output it spent.
func putUnstableChild(t *testing.T, client *uaerospike.Client, name string) []byte {
	t.Helper()

	child := chainhash.HashH([]byte(name))
	require.NoError(t, client.Put(aerospike.NewWritePolicy(0, 0), aerospikeKey(t, child), aerospike.BinMap{fields.TxID.String(): child.CloneBytes(), fields.UnminedSince.String(): 3}))

	spentByChild := make([]byte, 2*chainhash.HashSize+4)
	copy(spentByChild[chainhash.HashSize:], child[:])

	return spentByChild
}

// aerospikeKey is the key of the record of the transaction txID, its master record.
func aerospikeKey(t *testing.T, txID chainhash.Hash) *aerospike.Key {
	t.Helper()

	key, err := aerospike.NewKey("test", "test", uaerospike.CalculateKeySourceInternal(&txID, 0))
	require.NoError(t, err)

	return key
}

// Below lanes defensive mode's child check still runs: a settled parent whose spender is a child
// with no blockHeights is kept, as it is with no lane reader. (At lanes the lane rule decides and
// deletes it: TestLaneGatePrunesOnAerospike.)
func TestDefensiveChildCheckStillRunsBelowLanes(t *testing.T) {
	for _, step := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow} {
		t.Run(string(step), func(t *testing.T) {
			service, client, put := gateOnAerospikeWith(t, step, true)
			require.True(t, service.verifyChildren)

			spentByChild := putUnstableChild(t, client, "child")

			parentKey := put("parent", 0, aerospike.BinMap{
				fields.TotalExtraRecs.String(): 0, fields.LanePosition.String(): int(lane.ToSigned(laneSettledParent)), fields.SpentUtxos.String(): 1,
				fields.SpendingLanePositions.String(): slotPositions(laneSettled), fields.Utxos.String(): []interface{}{spentByChild},
			})

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			_, err := service.Prune(ctx, 5, "<test-hash>")
			require.NoError(t, err)

			exists, err := client.Exists(nil, parentKey)
			require.NoError(t, err)
			require.True(t, exists, "kept for its unstable child")
		})
	}
}

// A push-back applies only while the master's height is due and its version unchanged, so a store
// write since the query wins; a page's lower height is raised, an absent or later one kept, and a
// store page write still on its way cannot lower it after the master is pushed.
func TestLaneGatePushBackRacesAnUnspend(t *testing.T) {
	service, client, put := gateOnAerospike(t)
	// Below the lane depth (288), so a push-back that moved by the retention would show.
	service.blockHeightRetention = 8

	dahBin, versionBin := fields.DeleteAtHeight.String(), fields.DAHVersion.String()

	// A store write of a master's delete height: the master, bumping its version, then its page with
	// that version, refused by a page holding it or a later one.
	masterWrite := func(master *aerospike.Key, dah interface{}) int {
		rec, err := client.Operate(nil, master, aerospike.PutOp(aerospike.NewBin(dahBin, dah)), aerospike.AddOp(aerospike.NewBin(versionBin, 1)), aerospike.GetBinOp(versionBin))
		require.NoError(t, err)

		version, ok := readDAHVersion(rec.Bins[versionBin])
		require.True(t, ok)

		return int(version)
	}
	pageWrite := func(page *aerospike.Key, dah interface{}, version int) {
		policy := aerospike.NewWritePolicy(0, 0)
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		policy.FilterExpression = versionedPageWritePolicy(int64(version)).FilterExpression

		_, err := client.Operate(policy, page, aerospike.PutOp(aerospike.NewBin(dahBin, dah)), aerospike.PutOp(aerospike.NewBin(versionBin, version)))
		require.True(t, err == nil || isFilteredOutErr(err), "%v", err)
	}
	storeWrite := func(master, page *aerospike.Key, dah interface{}) {
		pageWrite(page, dah, masterWrite(master, dah))
	}
	pageState := func(page *aerospike.Key, dah interface{}, version int) {
		_, err := client.Operate(nil, page, aerospike.PutOp(aerospike.NewBin(dahBin, dah)), aerospike.PutOp(aerospike.NewBin(versionBin, version)))
		require.NoError(t, err)
	}

	for _, c := range []struct {
		name string
		// version is the master's dahVer when the query reads it; before runs between the query's
		// read and the pruner, after once the pruner is done.
		version       int
		before, after func(master, page *aerospike.Key)
		// setupPage gives the page its state before the query, a delete height of 5 and no version when
		// nil; unpaged is a record with no totalExtraRecs and no page.
		setupPage     func(page *aerospike.Key)
		unpaged       bool
		dah, pageDAH  int
		masterVersion int
		outcome       string
	}{
		{name: "unspend before the push-back", before: func(m, p *aerospike.Key) { storeWrite(m, p, nil) },
			dah: -1, pageDAH: -1, masterVersion: 1, outcome: lanereader.PushbackChanged},
		{name: "new spend before the push-back", before: func(m, p *aerospike.Key) { storeWrite(m, p, 400) },
			dah: 400, pageDAH: 400, masterVersion: 1, outcome: lanereader.PushbackChanged},
		{name: "an unversioned write of a later height before the push-back, as native ops make", unpaged: true,
			before: func(m, _ *aerospike.Key) {
				_, err := client.Operate(nil, m, aerospike.PutOp(aerospike.NewBin(dahBin, 400)))
				require.NoError(t, err)
			}, dah: 400, masterVersion: -1, outcome: lanereader.PushbackChanged},
		{name: "re-stamp and its page write before the push-back", before: func(m, p *aerospike.Key) { storeWrite(m, p, 5) },
			dah: 5, pageDAH: 5, masterVersion: 1, outcome: lanereader.PushbackChanged},
		{name: "re-stamp before the push-back, its page write after", before: func(m, _ *aerospike.Key) { masterWrite(m, 5) },
			after: func(_, p *aerospike.Key) { pageWrite(p, 5, 1) }, dah: 5, pageDAH: 5, masterVersion: 1, outcome: lanereader.PushbackChanged},
		{name: "a store page write of the version read lands after the push-back", version: 1,
			after: func(_, p *aerospike.Key) { pageWrite(p, 5, 1) }, dah: 5 + 288, pageDAH: 5 + 288, masterVersion: 2, outcome: lanereader.PushbackPushed},
		{name: "a store page write lands after the push-back on a page with no delete height", version: 2,
			setupPage: func(p *aerospike.Key) { pageState(p, nil, 1) }, after: func(_, p *aerospike.Key) { pageWrite(p, 5, 2) },
			dah: 5 + 288, pageDAH: -1, masterVersion: 3, outcome: lanereader.PushbackPushed},
		{name: "a store page write lands after the push-back on a page already past the new height", version: 2,
			setupPage: func(p *aerospike.Key) { pageState(p, 400, 1) }, after: func(_, p *aerospike.Key) { pageWrite(p, 5, 2) },
			dah: 5 + 288, pageDAH: 400, masterVersion: 3, outcome: lanereader.PushbackPushed},
		{name: "unspend after the push-back", after: func(m, p *aerospike.Key) { storeWrite(m, p, nil) },
			dah: -1, pageDAH: -1, masterVersion: 2, outcome: lanereader.PushbackPushed},
		{name: "no race", dah: 5 + 288, pageDAH: 5 + 288, masterVersion: 1, outcome: lanereader.PushbackPushed},
	} {
		t.Run(c.name, func(t *testing.T) {
			bins := aerospike.BinMap{fields.TotalExtraRecs.String(): 1, fields.LanePosition.String(): int(lane.ToSigned(laneSettledParent)),
				fields.SpentUtxos.String(): 1, fields.SpendingLanePositions.String(): slotPositions(laneShallow)}
			if c.version > 0 {
				bins[versionBin] = c.version
			}

			if c.unpaged {
				delete(bins, fields.TotalExtraRecs.String())
			}

			key := put(c.name, 0, bins)

			var page *aerospike.Key

			if !c.unpaged {
				page = put(c.name, 1, aerospike.BinMap{fields.SpentUtxos.String(): 0})
			}

			if c.setupPage != nil {
				c.setupPage(page)
			}

			// The record as the delete-at-height query hands it over.
			rec, getErr := client.Get(nil, key, service.queryBinNames()...)
			require.NoError(t, getErr)

			if c.before != nil {
				c.before(key, page)
			}

			outcomes := lanePushbacks(t, lanereader.ReasonSpenderShallow, c.outcome)

			processed, _, err := service.processRecordChunk(context.Background(), 5, []*aerospike.Result{{Record: rec}})
			require.NoError(t, err)
			require.Zero(t, processed, "the lane rule keeps it")

			if c.after != nil {
				c.after(key, page)
			}

			dah, version := dahOf(t, client, key)
			require.Equal(t, c.dah, dah)
			require.Equal(t, c.masterVersion, version)

			if page != nil {
				pageDAH, _ := dahOf(t, client, page)
				require.Equal(t, c.pageDAH, pageDAH, "the page's delete height")
			}
			require.Equal(t, outcomes+1, lanePushbacks(t, lanereader.ReasonSpenderShallow, c.outcome))
		})
	}
}

// BenchmarkLaneGateChunk times processRecordChunk on a chunk of 1,000 settled parents with no I/O
// (gateRecorder stands in for Aerospike): at off today's rule alone decides; at rows the lane rule
// judges every record before the delete batch. The difference is the CPU the gate adds to the delete
// path; ns/record is per record of the chunk.
func BenchmarkLaneGateChunk(b *testing.B) {
	for _, step := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationRows} {
		b.Run("step="+string(step), func(b *testing.B) {
			lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(b), nil)

			if step.Stamps() {
				installLaneIndex(b, laneIndexForTests(b))
			}

			rec := &gateRecorder{deleted: map[string]bool{}, written: map[string]bool{}, pages: map[string]aerospike.BinMap{}}
			svc := &Service{
				logger:              ulogger.TestLogger{},
				settings:            &settings.Settings{},
				namespace:           "test",
				set:                 "test",
				utxoBatchSize:       128,
				fieldTxID:           fields.TxID.String(),
				fieldUtxos:          fields.Utxos.String(),
				fieldExternal:       fields.External.String(),
				fieldDeleteAtHeight: fields.DeleteAtHeight.String(),
				fieldTotalExtraRecs: fields.TotalExtraRecs.String(),
				fieldUnminedSince:   fields.UnminedSince.String(),
				fieldConflicting:    fields.Conflicting.String(),
				laneDepth:           288,
				laneGate:            gatesOnLaneRule(step),
				batchOperateFn:      rec.batchOperate,
			}

			chunk := make([]*aerospike.Result, 1_000)

			for i := range chunk {
				txID := chainhash.HashH([]byte{byte(i), byte(i >> 8)})
				key, err := aerospike.NewKey(svc.namespace, svc.set, uaerospike.CalculateKeySourceInternal(&txID, 0))
				require.NoError(b, err)

				chunk[i] = &aerospike.Result{Record: &aerospike.Record{Key: key, Bins: aerospike.BinMap{
					svc.fieldTxID:                         txID.CloneBytes(),
					svc.fieldExternal:                     false,
					svc.fieldTotalExtraRecs:               0,
					fields.LanePosition.String():          int(lane.ToSigned(laneSettledParent)),
					fields.SpentUtxos.String():            2,
					fields.SpendingLanePositions.String(): slotPositions(laneSettled, laneSettled),
				}}}
			}

			for b.Loop() {
				n, _, err := svc.processRecordChunk(context.Background(), 300, chunk)
				if err != nil || n != len(chunk) {
					b.Fatalf("deleted %d of %d: %v", n, len(chunk), err)
				}
			}

			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(len(chunk)), "ns/record")
		})
	}
}
