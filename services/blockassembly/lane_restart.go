package blockassembly

import (
	"context"
	"encoding/binary"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
)

// The restart dry run, lanes Phase 1 task P5, at utxostore_laneMigration shadow only.
//
// Once a reload of the pool from the unmined_since index has succeeded, block assembly reads, in
// the background, the window a lanes restart would reload from instead (the lanes design, "Job
// two: block assembly's restart"), and judges each record by its own lane position against the
// reload target's chain. It loads nothing and acts on nothing: it counts what it read, what it
// would keep and why it would drop the rest, and compares what it would keep with what today's
// reload kept, by count, and by hash for a sample.
//
// The cap height is the target's height less utxostore_unminedTxRetention, and the cap time is when
// the blockchain database first stored a block at or above it, on any chain (lane.Cap). Before the
// cap time the tip was below the cap height. In each lane, the cap grant is the grant two before the
// lane's first grant handed out at or after the cap time, or the lane's second-newest grant when it
// has none (lane.CapGrant). A grant is used until it is used up, however old, but every position of a
// grant is taken before the grant two after it is asked for, so a record whose position is below its
// lane's cap grant was created below the cap height, whatever the tip did after, and is dropped as
// capped. A lane with fewer grants caps nothing, and so does a lane with no readable grant: one with
// no hand-out, only a seed's (lane.SeedHolderPrefix), or hand-outs that could not be read, which the
// run counts. When no lane has a hand-out other than a seed's and none is unknown, no record can be
// kept, and the run reads nothing. Otherwise Aerospike's window starts at the cap time, or at the
// earliest hand-out of the cap grants when that is later and no lane is unknown, since a record of a
// grant is created after the grant was handed out; utxoset's is every record whose body is still on
// disk, since one created below the cap height at a position its cap grant does not cap can still be
// waiting. A sampled transaction of today's pool the window did not read counts as no position when
// it has none; as capped when its position is below its lane's cap grant or it was created before the
// cap time; and as not read otherwise.

const (
	// laneRestartSampleTarget is about how many of today's kept transactions the hash comparison
	// samples.
	laneRestartSampleTarget = 50_000

	// laneRestartLogged is how many disagreements of each kind one run logs.
	laneRestartLogged = 5
)

// laneRestartLaneSampleMax is how many transactions only the window would keep the sample holds
// before it only counts them. A variable so a test can lower it.
var laneRestartLaneSampleMax = 4 * laneRestartSampleTarget

// laneRestartViewWait is how long a run waits for the lane index to reach the target before it
// gives up without reading. The index loads two days of rows when its process starts, which is
// also when the first reload runs. A variable so a test can shorten it.
var laneRestartViewWait = 10 * time.Minute

// Run outcomes.
const (
	laneRunDone        = "done"
	laneRunUnsupported = "unsupported"
	// laneRunNoGrant: no lane has a grant other than a seed's and none is unknown, so there is no
	// window to read.
	laneRunNoGrant = "no_qualifying_grant"
	// laneRunNotReady: the lane index did not reach the target in time, so nothing was read.
	laneRunNotReady  = "not_ready"
	laneRunError     = "error"
	laneRunCancelled = "cancelled"
)

// Record outcomes: how the dry run judged one record it read.
const (
	// laneRecKeep: unmined on the target's chain and from a grant inside the cap.
	laneRecKeep = "keep"
	// laneRecMinedRow and laneRecMinedFloor: a block on the target's chain took the position, by a
	// row the index holds or below the lane's floor.
	laneRecMinedRow   = "mined_row"
	laneRecMinedFloor = "mined_floor"
	// laneRecCapped: unmined and below its lane's cap grant, so created below the cap height.
	laneRecCapped = "capped"
	// laneRecConflicting: a double-spend's loser.
	laneRecConflicting = "conflicting"
	// laneRecNoPosition: the record has no lane position.
	laneRecNoPosition = "no_position"
	// laneRecAfterReload: created after today's reload began, so not comparable with it.
	laneRecAfterReload = "after_reload"
	// laneRecMissing: utxoset's tx_body row with no identity row (LaneWindowRecord.Missing).
	laneRecMissing = "missing"
	// laneRecNotMaster: an Aerospike pagination record.
	laneRecNotMaster = "not_master"
	// laneRecCreating: an Aerospike record mid create-first (LaneWindowRecord.Creating), which the
	// unmined reload leaves out.
	laneRecCreating = "creating"
	// laneRecCoinbase: a coinbase no row takes, which the window never keeps: one stored before
	// coinbases took the coinbase lane, with an ordinary leased position the mined step does not
	// list, or one in the coinbase lane whose block's row is not loaded. A coinbase a row does take,
	// as its block's mined step normally writes for one in the coinbase lane, is judged as mined like
	// any other record. Where today's reload keeps a coinbase, the sample counts today_only_coinbase.
	laneRecCoinbase = "coinbase"
	// laneRecNotLoaded: a row of the target's chain that may take the position was spilled past the
	// lane index's budget and was not in memory (its read queued or failed), so the index cannot judge the record.
	laneRecNotLoaded = "not_loaded"
	// laneRecCappedParent: unmined, not itself capped, and carrying a parent position that reads
	// unmined and is below that parent's lane's cap grant, whether or not the window also read the
	// parent, so the reload at rows locks it and leaves it out.
	laneRecCappedParent = "capped_parent"
	// laneRecNoParentPosition: kept, but read without a valid lane position for each of its parents,
	// which fails the reload at rows.
	laneRecNoParentPosition = "no_parent_position"
)

var laneRecOutcomes = []string{laneRecKeep, laneRecMinedRow, laneRecMinedFloor, laneRecCapped, laneRecConflicting,
	laneRecNoPosition, laneRecAfterReload, laneRecMissing, laneRecNotMaster, laneRecCreating, laneRecCoinbase, laneRecNotLoaded,
	laneRecCappedParent, laneRecNoParentPosition}

// Sample kinds: how a sampled transaction compares between today's pool and the window's.
const (
	laneSampleBoth = "both"
	// laneSampleLanesOnly: the window would keep it, today's reload did not. A disagreement.
	laneSampleLanesOnly = "lanes_only"
	// laneSampleTodayNotRead: in today's pool with a position the cap and the time rule keep, and not
	// in the window. A disagreement: the window missed it.
	laneSampleTodayNotRead = "today_only_not_read"
	// laneSampleTodayMined: in today's pool, and the window read it as mined on the target's
	// chain. A disagreement.
	laneSampleTodayMined = "today_only_mined"
	// laneSampleTodayCapped: in today's pool, judged capped, or not read with a position below its
	// lane's cap grant or created before the cap time.
	laneSampleTodayCapped = "today_only_capped"
	// laneSampleTodayNoPosition: in today's pool with no lane position.
	laneSampleTodayNoPosition = "today_only_no_position"
	// laneSampleTodayCoinbase: in today's pool and a coinbase the window counts apart. Aerospike's
	// reload skips every coinbase; utxoset's reload query returns one off the main chain (off_chain_since set).
	laneSampleTodayCoinbase = "today_only_coinbase"
	// laneSampleTodayOther: in today's pool and read by the window as one of the other outcomes
	// (conflicting, after_reload, missing).
	laneSampleTodayOther = "today_only_other"
)

var laneSampleKinds = []string{laneSampleBoth, laneSampleLanesOnly, laneSampleTodayNotRead, laneSampleTodayMined,
	laneSampleTodayCapped, laneSampleTodayNoPosition, laneSampleTodayCoinbase, laneSampleTodayOther}

func isLaneSampleDisagreement(kind string) bool {
	return kind == laneSampleLanesOnly || kind == laneSampleTodayNotRead || kind == laneSampleTodayMined
}

// laneRestartToday is what today's reload read and kept, gathered while it runs, and the target it
// judged against. The reload's goroutine fills it before the dry run starts; after that only the
// dry run's goroutine touches it, and it writes each sampled entry's verdict.
type laneRestartToday struct {
	target       chainhash.Hash
	targetHeight uint32
	// ids is the target's chain as block IDs, back to genesis: the reload's own.
	ids map[uint32]bool
	// started is when the reload began: a record created after it may be missing from it.
	started time.Time

	read uint64
	kept uint64

	rate   uint64
	sample map[chainhash.Hash]*laneTodayEntry
}

// laneTodayEntry is one sampled transaction of today's pool, and what the window made of it.
type laneTodayEntry struct {
	pos       uint64
	createdAt int64
	verdict   string
}

// newLaneRestartToday starts gathering for a reload against block assembly's current block, or
// returns nil at utxostore_laneMigration off, where the reload does no added work, and at rows and
// lanes, where the reload itself reads the window (lane_window_load.go).
func (b *BlockAssembler) newLaneRestartToday(ids map[uint32]bool, started time.Time) *laneRestartToday {
	if b.settings == nil || !b.settings.UtxoStore.LaneMigration.Stamps() || b.settings.UtxoStore.LaneMigration.ReadsRows() {
		return nil
	}

	b.cancelLaneRestartDryRun()

	header, height := b.CurrentBlock()
	if header == nil {
		return nil
	}

	return &laneRestartToday{target: *header.Hash(), targetHeight: height, ids: ids, started: started}
}

// noteRead records how many records today's reload read.
func (t *laneRestartToday) noteRead(n uint64) {
	if t != nil {
		t.read = n
	}
}

// expect sets the sample rate for about n kept transactions. It must run before keep.
func (t *laneRestartToday) expect(n int) {
	if t == nil {
		return
	}

	t.rate = max(1, (uint64(n)+laneRestartSampleTarget-1)/laneRestartSampleTarget) //nolint:gosec // a count
	t.sample = make(map[chainhash.Hash]*laneTodayEntry, min(n, 2*laneRestartSampleTarget))
}

// keep records transactions today's reload put into the pool.
func (t *laneRestartToday) keep(txs []*utxo.UnminedTransaction) {
	if t == nil {
		return
	}

	for _, tx := range txs {
		if tx == nil || tx.Node == nil {
			continue
		}

		t.kept++

		if laneSampled(tx.Node.Hash, t.rate) {
			t.sample[tx.Node.Hash] = &laneTodayEntry{pos: tx.LanePosition, createdAt: int64(tx.CreatedAt)}
		}
	}
}

// keepSorted grows the disk-sorted sample rate as kept transactions arrive. Doubling the rate
// lets previously sampled hashes be thinned without losing hashes needed at the final rate.
func (t *laneRestartToday) keepSorted(txs []*utxo.UnminedTransaction) {
	if t == nil {
		return
	}
	if t.rate == 0 {
		t.expect(0)
	}

	kept := t.kept
	for _, tx := range txs {
		if tx != nil && tx.Node != nil {
			kept++
		}
	}

	for t.rate*laneRestartSampleTarget < kept {
		t.rate *= 2
		for hash := range t.sample {
			if !laneSampled(hash, t.rate) {
				delete(t.sample, hash)
			}
		}
	}

	t.keep(txs)
}

// laneSampled is the sample rule, the same for both sides: one transaction in rate, by hash.
func laneSampled(h chainhash.Hash, rate uint64) bool {
	return rate > 0 && binary.LittleEndian.Uint64(h[:8])%rate == 0
}

// laneRestartDeps is what a run reads.
type laneRestartDeps struct {
	logger ulogger.Logger
	window utxo.LaneWindowReader
	// lastUpdate, when the store has it, gives the log lines each record's last-update time.
	lastUpdate utxo.LaneLastUpdateReader
	// laneCap returns where the window starts for a reload against target with the cap at height.
	laneCap func(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error)
	// view returns the view of the target's chain, nil when the index cannot give one in time.
	view      func(ctx context.Context, targetHeight uint32, ids map[uint32]bool) *lane.ChainView
	retention uint32
}

// laneRestartResult is one run's counts.
type laneRestartResult struct {
	outcome string
	window  utxo.LaneWindow
	stats   utxo.LaneWindowStats
	// records counts the records read by outcome, and sample the sampled transactions by kind.
	records map[string]uint64
	sample  map[string]uint64

	todayRead, todayKept uint64
	sampleRate           uint64
	// laneSampleOverflow counts sampled transactions only the window would keep that the run did
	// not hold, past laneRestartLaneSampleMax.
	laneSampleOverflow uint64
	// capBlocks is the target chain's blocks from the scan height to the target, and
	// capBlocksWithoutRows those the index holds no usable rows of and its floors do not answer for:
	// positions they took read unmined.
	capBlocks, capBlocksWithoutRows uint64
	// unknownLanes is how many lanes' hand-outs could not be read, and keptWithoutCapGrant how many
	// kept records are in a lane that caps nothing: one with no readable grant, or whose cap grant
	// does not exist.
	unknownLanes, keptWithoutCapGrant uint64
	duration                          time.Duration
}

// laneRestartRunner keeps at most one run going: a new reload cancels the run of the one before.
type laneRestartRunner struct {
	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
	// last is the result of the last run that ended, for tests.
	last *laneRestartResult
	// stopped is set by Stop: no run starts after it, even from a reload that was still going.
	stopped bool
}

// startLaneRestartDryRun starts the dry run for a reload that succeeded, in the background,
// cancelling any run still going. A nil t (utxostore_laneMigration off) starts nothing.
func (b *BlockAssembler) startLaneRestartDryRun(ctx context.Context, t *laneRestartToday) {
	if t == nil {
		return
	}

	deps := b.laneRestartDeps()

	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})

	b.laneRestart.mu.Lock()
	if b.laneRestart.stopped {
		b.laneRestart.mu.Unlock()
		cancel()

		return
	}

	if b.laneRestart.cancel != nil {
		b.laneRestart.cancel()
	}

	b.laneRestart.cancel, b.laneRestart.done = cancel, done
	b.laneRestart.mu.Unlock()

	go func() {
		defer close(done)
		defer cancel()

		res := runLaneRestartDryRun(runCtx, deps, t)
		publishLaneRestart(res)

		b.laneRestart.mu.Lock()
		b.laneRestart.last = &res
		b.laneRestart.mu.Unlock()
	}()
}

// cancelLaneRestartDryRun cancels a run still going without waiting: a reload is starting, and
// both would read the store at once.
func (b *BlockAssembler) cancelLaneRestartDryRun() {
	b.laneRestart.mu.Lock()
	defer b.laneRestart.mu.Unlock()

	if b.laneRestart.cancel != nil {
		b.laneRestart.cancel()
	}
}

// laneRestartDeps is what a run from this assembler reads: its blockchain client's lane cap, the
// process's lane index, and its UTXO store's window read where the store has one.
func (b *BlockAssembler) laneRestartDeps() laneRestartDeps {
	deps := laneRestartDeps{
		logger:    b.logger,
		retention: b.settings.UtxoStore.UnminedTxRetention,
		laneCap:   b.blockchainClient.LaneCap,
		view:      laneRestartReaderView,
	}

	deps.window, _ = utxo.As[utxo.LaneWindowReader](b.utxoStore)
	deps.lastUpdate, _ = utxo.As[utxo.LaneLastUpdateReader](b.utxoStore)

	return deps
}

// stopLaneRestartDryRun cancels a run still going and waits for it to end. No run starts after it.
func (b *BlockAssembler) stopLaneRestartDryRun() {
	b.laneRestart.mu.Lock()
	b.laneRestart.stopped = true
	cancel, done := b.laneRestart.cancel, b.laneRestart.done
	b.laneRestart.mu.Unlock()

	if cancel == nil {
		return
	}

	cancel()
	<-done
}

// laneRestartReaderView waits for the process's lane index to hold the target block and
// returns its view of the target's chain, or nil at the wait's end.
func laneRestartReaderView(ctx context.Context, targetHeight uint32, ids map[uint32]bool) *lane.ChainView {
	deadline := time.Now().Add(laneRestartViewWait)

	for {
		r := lanereader.Current()
		if s := r.Snapshot(); s != nil && s.TipHeight() >= targetHeight && laneIndexHoldsTarget(s, targetHeight, ids) {
			return s.ViewOfIDs(ids)
		}

		if time.Now().After(deadline) {
			return nil
		}

		t := time.NewTimer(time.Second)

		select {
		case <-ctx.Done():
			t.Stop()

			return nil
		case <-t.C:
		}
	}
}

// laneIndexHoldsTarget reports whether an index snapshot has a block of the target's chain (ids) at the
// target's height, which is the target itself. A tip at that height on another branch does not count.
func laneIndexHoldsTarget(s interface {
	Block(id uint32) (lane.BlockState, uint32)
}, targetHeight uint32, ids map[uint32]bool) bool {
	for id := range ids {
		if state, height := s.Block(id); state != lane.BlockNotLoaded && height == targetHeight {
			return true
		}
	}

	return false
}

// runLaneRestartDryRun reads the window and judges it against today's reload.
func runLaneRestartDryRun(ctx context.Context, deps laneRestartDeps, t *laneRestartToday) (res laneRestartResult) {
	start := time.Now()

	res = laneRestartResult{
		records:    map[string]uint64{},
		sample:     map[string]uint64{},
		todayRead:  t.read,
		todayKept:  t.kept,
		sampleRate: t.rate,
	}

	defer func() { res.duration = time.Since(start) }()

	if deps.window == nil {
		res.outcome = laneRunUnsupported
		deps.logger.Warnf("[laneRestart] the UTXO store cannot read the lanes restart window; the dry run reads nothing")

		return res
	}

	capHeight := uint32(0)
	if t.targetHeight > deps.retention {
		capHeight = t.targetHeight - deps.retention
	}

	c, err := deps.laneCap(ctx, &t.target, capHeight)
	if err == nil && c == nil {
		err = errors.NewProcessingError("no lane cap returned")
	}

	if err != nil {
		res.outcome = runOutcome(ctx, laneRunError)
		deps.logger.Warnf("[laneRestart] reading the lane cap for height %d: %v", capHeight, err)

		return res
	}

	caps := laneCapGrants(c)

	res.unknownLanes = uint64(len(c.Unknown))
	res.window = utxo.LaneWindow{From: laneWindowStart(c)}

	if len(c.Unknown) > 0 {
		deps.logger.Warnf("[laneRestart] the hand-outs of lanes %v could not be read: they cap nothing", c.Unknown)
	}

	j := &laneJudge{laneWindowJudge: laneWindowJudge{caps: caps}, t: t, floor: c.Time, laneSample: map[chainhash.Hash]laneTodayEntry{}}

	if len(c.Grants) == 0 && len(c.Unknown) == 0 {
		// No lane has a hand-out other than a seed's, whose records are all mined: no record can be
		// kept, and there is no window to read.
		res.outcome = laneRunNoGrant
		j.finish(&res)
		deps.logger.Infof("[laneRestart] no lane grant (cap height %d, target %s at %d): the window is empty; today's reload read %d and kept %d",
			capHeight, t.target.String(), t.targetHeight, t.read, t.kept)

		return res
	}

	j.view = deps.view(ctx, t.targetHeight, t.ids)
	if j.view == nil {
		// Without a view every positioned record would read not_ready: the read would measure
		// its cost but judge nothing, so it is not made.
		res.outcome = runOutcome(ctx, laneRunNotReady)
		deps.logger.Warnf("[laneRestart] the lane index did not reach target %s at %d within %s: the window is not read",
			t.target.String(), t.targetHeight, laneRestartViewWait)

		return res
	}

	capFrom := min(capHeight, c.ScanHeight)
	res.capBlocks = uint64(t.targetHeight-capFrom) + 1
	// Depth 0: only the cap blocks count here, not the deeper ones the reload also waits for.
	rowsFrom := laneRowsFrom(j.view, capFrom, t.targetHeight, 0)
	_, res.capBlocksWithoutRows, _ = laneCapCoverage(j.view, t.ids, rowsFrom, t.targetHeight)
	// The floors lack the positions of a cap block folded before its rows came.
	res.capBlocksWithoutRows += j.view.RowsPendingBelow(rowsFrom) - j.view.RowsPendingBelow(capFrom)

	// The read is the reload's at rows: a record that would be loaded comes with its parents, an
	// external one's from its file, so the run costs what that reload would.
	res.window.Wants = j.wants

	// counted holds the records not judged mined or missing, which the store can return twice. A mined or
	// missing one is not held, since those are most of the window, so a repeat of one counts twice.
	counted := map[chainhash.Hash]struct{}{}

	res.stats, err = deps.window.ReadLaneWindow(ctx, res.window, func(batch []utxo.LaneWindowRecord) error {
		for i := range batch {
			rec := &batch[i]
			if _, repeat := counted[rec.Hash]; repeat {
				continue
			}

			outcome := j.judge(rec)
			res.records[outcome]++

			switch outcome {
			case laneRecMinedRow, laneRecMinedFloor, laneRecMissing, laneRecNotMaster:
			default:
				counted[rec.Hash] = struct{}{}
			}
		}

		return nil
	})
	if err != nil {
		res.outcome = runOutcome(ctx, laneRunError)
		deps.logger.Warnf("[laneRestart] reading the lanes restart window from %s (height %d): %v", res.window.From.Format(time.RFC3339Nano), res.window.FromHeight, err)

		return res
	}

	res.outcome = laneRunDone
	res.keptWithoutCapGrant = j.keptWithoutCapGrant
	j.finish(&res)
	logLaneRestartDisagreements(ctx, deps, j, t)

	deps.logger.Infof("[laneRestart] target %s at %d, cap height %d, window from %s (height %d): read %d records, %d bytes, in %s (%d external, %d of them read); today's reload read %d and kept %d; would keep %d, %d of them in a lane that caps nothing; %d lanes unknown; by outcome %v; sample one in %d: %v; %d of %d cap blocks without rows",
		t.target.String(), t.targetHeight, capHeight, res.window.From.Format(time.RFC3339Nano), res.window.FromHeight,
		res.stats.Records, res.stats.Bytes, res.stats.Duration, res.stats.External, res.stats.ExternalRead,
		t.read, t.kept, res.records[laneRecKeep], res.keptWithoutCapGrant, res.unknownLanes, res.records, res.sampleRate, res.sample, res.capBlocksWithoutRows, res.capBlocks)

	return res
}

func runOutcome(ctx context.Context, otherwise string) string {
	if ctx.Err() != nil {
		return laneRunCancelled
	}

	return otherwise
}

// laneWindowStart is where Aerospike's window starts: the cap time, or the earliest hand-out of the
// cap grants when that is later and no lane is unknown. Every grant a lane's walk read, from its cap
// grant up, was handed out at or after that grant's HandedAt, and a record of a grant is created
// after the grant was handed out; a record below its lane's cap grant is capped wherever the window
// starts. So on a freshly seeded node, whose cap block was stored before the first hand-out, the
// window skips the seed's records, all last updated before it. Both times are the blockchain
// database's clock, compared with the Aerospike server's.
func laneWindowStart(c *lane.Cap) time.Time {
	if len(c.Unknown) > 0 || len(c.Grants) == 0 {
		return c.Time
	}

	earliest := c.Grants[0].HandedAt
	for _, g := range c.Grants[1:] {
		if g.HandedAt.Before(earliest) {
			earliest = g.HandedAt
		}
	}

	if earliest.After(c.Time) {
		return earliest
	}

	return c.Time
}

// laneCapCoverage counts the target chain's blocks from fromHeight, the scan height, to
// targetHeight, and those the view has no usable rows for: not loaded, without rows, or folded on a
// chain the floors do not hold. folded counts the last, which no wait brings back.
func laneCapCoverage(v *lane.ChainView, ids map[uint32]bool, fromHeight, targetHeight uint32) (blocks, withoutRows, folded uint64) {
	blocks = uint64(targetHeight-fromHeight) + 1
	covered := uint64(0)
	s := v.Snapshot()

	for id := range ids {
		h, ok := v.Height(id)
		if !ok || h < fromHeight || h > targetHeight {
			continue
		}

		state, _ := s.Block(id)

		switch {
		case s.Folded(id) && !v.FloorValid():
			folded++
		case state == lane.BlockHasRows:
			covered++
		}
	}

	return blocks, blocks - min(blocks, covered), folded
}

// laneJudge judges the window's records, as the reload at rows does, and holds the sample.
type laneJudge struct {
	laneWindowJudge
	t *laneRestartToday
	// floor is the cap time: a record created before it was created below the cap height.
	floor time.Time
	// keptWithoutCapGrant counts kept records in a lane that caps nothing: one with no readable grant,
	// or whose cap grant does not exist (First lane.FirstPosition).
	keptWithoutCapGrant uint64
	// laneSample holds sampled transactions the window would keep that today's sample does not
	// have, up to laneRestartLaneSampleMax.
	laneSample map[chainhash.Hash]laneTodayEntry
	overflow   uint64
}

// judge judges one record and notes it in the sample.
func (j *laneJudge) judge(rec *utxo.LaneWindowRecord) string {
	outcome := j.outcome(rec)

	if rec.NotMaster || rec.Missing || !laneSampled(rec.Hash, j.t.rate) {
		return outcome
	}

	if e, ok := j.t.sample[rec.Hash]; ok {
		e.verdict = outcome

		return outcome
	}

	if outcome == laneRecKeep {
		if len(j.laneSample) >= laneRestartLaneSampleMax {
			j.overflow++
		} else {
			j.laneSample[rec.Hash] = laneTodayEntry{pos: rec.LanePosition, createdAt: rec.CreatedAt, verdict: outcome}
		}
	}

	return outcome
}

func (j *laneJudge) outcome(rec *utxo.LaneWindowRecord) string {
	switch {
	case rec.NotMaster:
		return laneRecNotMaster
	case rec.Missing:
		return laneRecMissing
	case rec.Creating:
		return laneRecCreating
	case rec.CreatedAt > 0 && rec.CreatedAt >= j.t.started.UnixMilli():
		return laneRecAfterReload
	}

	if outcome := j.verdict(rec); outcome != laneRecKeep {
		return outcome
	}

	if parentPositionsMissing(rec) {
		return laneRecNoParentPosition
	}

	switch over, unread := j.parentOverCap(rec.ParentLanePositions); {
	case unread:
		return laneRecNotLoaded
	case over:
		return laneRecCappedParent
	}

	if g, ok := j.caps[lane.Lane(rec.LanePosition)]; !ok || g.First <= lane.FirstPosition {
		j.keptWithoutCapGrant++
	}

	return laneRecKeep
}

// todayKind is how a sampled transaction of today's pool compares with the window.
func (j *laneJudge) todayKind(e *laneTodayEntry) string {
	switch e.verdict {
	case laneRecKeep:
		return laneSampleBoth
	case laneRecMinedRow, laneRecMinedFloor:
		return laneSampleTodayMined
	case laneRecCapped:
		return laneSampleTodayCapped
	case laneRecNoPosition:
		return laneSampleTodayNoPosition
	case laneRecCoinbase:
		return laneSampleTodayCoinbase
	case "":
		switch {
		case !lane.Valid(e.pos):
			return laneSampleTodayNoPosition
		// createdAt is stamped by the clock of the host that wrote the record, the floor by the
		// blockchain database's clock, so skew between them can misjudge a record created within
		// that skew of the cap time. It can then move an unread sampled transaction between the
		// capped and not-read kinds, in the sample counts and the disagreement log. No record's
		// verdict uses this comparison.
		case j.capped(e.pos), e.createdAt > 0 && e.createdAt < j.floor.UnixMilli():
			return laneSampleTodayCapped
		}

		return laneSampleTodayNotRead
	}

	return laneSampleTodayOther
}

// finish counts the sample into res.
func (j *laneJudge) finish(res *laneRestartResult) {
	for _, e := range j.t.sample {
		res.sample[j.todayKind(e)]++
	}

	if n := uint64(len(j.laneSample)) + j.overflow; n > 0 {
		res.sample[laneSampleLanesOnly] += n
	}

	res.laneSampleOverflow = j.overflow
}

// logLaneRestartDisagreements logs the first laneRestartLogged sampled disagreements of each kind,
// with each transaction's position and its record's creation and, where the store has it,
// last-update time.
func logLaneRestartDisagreements(ctx context.Context, deps laneRestartDeps, j *laneJudge, t *laneRestartToday) {
	logged := map[string]int{}

	logOne := func(kind string, hash chainhash.Hash, e laneTodayEntry) {
		if logged[kind] >= laneRestartLogged {
			return
		}

		logged[kind]++

		laneNum, p := lane.Unpack(e.pos)
		lastUpdate := "unknown"

		if deps.lastUpdate != nil {
			if lut, err := deps.lastUpdate.LaneLastUpdate(ctx, hash); err == nil {
				lastUpdate = lut.UTC().Format(time.RFC3339Nano)
			}
		}

		deps.logger.Warnf("[laneRestart] %s (log line %d): tx %s lane %d position %d created %s last update %s; window verdict %q; target %s at %d",
			kind, logged[kind], hash.String(), laneNum, p, time.UnixMilli(e.createdAt).UTC().Format(time.RFC3339Nano), lastUpdate, e.verdict, t.target.String(), t.targetHeight)
	}

	for hash, e := range t.sample {
		if kind := j.todayKind(e); isLaneSampleDisagreement(kind) {
			logOne(kind, hash, *e)
		}
	}

	for hash, e := range j.laneSample {
		logOne(laneSampleLanesOnly, hash, e)
	}
}
