// Package lanereader keeps a process's index of the lane map current and answers the parent check
// from it beside today's answer, at utxostore_laneMigration shadow, Phase 1 of lanes.
//
// One Reader runs per process, started by the daemon at shadow and reached with Current; at off
// there is none, Current returns nil, and every method on a nil Reader does nothing, so a reader's
// hot path pays one nil check. Nothing acts on a lanes answer: each is compared with the answer
// today's mined lists give and the result is counted (teranode_lane_reader_answers_total) and, for
// the first disagreements of each kind, logged.
//
// The Reader builds its index at start from the floors the blockchain database holds (build): per
// lane the newest stored floor whose anchor is an ancestor of the tip, then it walks the chain down
// from the tip to the lowest of those anchors, at least two days, holding the rows of the blocks
// above the fold depth (settings.LaneDepth) and folding every deeper block's rows straight into the floors, so the
// floors it holds rest on stored floors and rows alone. A lane with no valid floor, or a start with
// no stored floor at all, sends the walk to genesis, folding every row of the chain. The older rows
// of the chain ending above a stored floor send the walk down to their blocks. Then it follows the
// main chain: once a second it reads the best block, walks back along the chain until it meets a
// block it holds, loads the rows of every block on the way, one call per block by ID, and moves its
// index's tip. Rows enter the index only by ID, along the chain or, for a block loaded before its
// mined step, on the follower's later reads of it (rereadRows), so the rows of a block deleted
// before the index read its header, which name an ID no chain reaches, never enter. A block deleted
// between the header read and the row read, or after it was loaded, keeps its rows in use until the
// next tip move, and is then off the main chain (counted off_chain where a height names it) until
// the floors pass it; a rewind runs with the node stopped. A reorg moves the tip to the new chain;
// one deeper than the fold depth, past rows already folded into the floors, builds the index
// again from the stored floors, and a new tip beyond the walk's reach builds it again from the
// index's own floors when the new chain holds its anchor. The follower reads the best block one second after each step finishes, so
// while it is idle it is about a second behind; during a load of many blocks or a rebuild, readers
// keep the previous snapshot until that step finishes. Block validation therefore loads a block's
// own ancestry the same way before it judges it (BlockParents and ShadowDuplicates).
package lanereader

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"golang.org/x/sync/errgroup"
)

const (
	// startBlocks is how many main-chain blocks a build walks at least: two days, so the index
	// knows as many folded blocks as a reader always has. The rows of those at least the fold depth
	// deep fold straight into the floors.
	startBlocks = 288

	// buildBatch is how many headers one step of a build's walk reads, and buildChunk how many
	// blocks' rows it holds at once before they are added or folded.
	buildBatch = 1_000
	buildChunk = 64

	// pollInterval is how often the follower reads the best block.
	pollInterval = time.Second

	// eraRetryInterval is how long the Reader waits to read again, for one index, an era's floors
	// that did not load whole: one read lists every floor anchor from the era height up.
	eraRetryInterval = 30 * time.Second

	// walkBatch is how many headers one step of a walk back along the chain reads, and maxWalk
	// how far back a walk goes looking for a block the index holds before it rebuilds instead,
	// checked between batches, so at most 1,024 headers (walkLimit).
	walkBatch = 64
	maxWalk   = 1_000

	// loadConcurrency bounds the row reads of one load.
	loadConcurrency = 8

	// eraReadConcurrency bounds the floor reads of one era read (readEra).
	eraReadConcurrency = 16

	// retryAfter is how long the follower waits after a failed step.
	retryAfter = 5 * time.Second

	// maxUnreachable bounds the blocks remembered as having no held ancestor.
	maxUnreachable = 1_024

	// minedWriteLimit is how long after a block is stored (its inserted_at) its rows' answers may
	// count mined_pending while its mined write is unfinished. Mainnet's took about 3 s for a block
	// of 26,000; past the limit the write may have failed, so its answers count lanes_only again,
	// as do a later re-mark's, such as after a reorg back to the block. It times only that count:
	// a block loaded without rows is read again until they come (rereadRows).
	minedWriteLimit = time.Minute
)

// readTimeout bounds each read of headers or rows, so a hung call cannot keep the load token,
// which block validation's loads wait for, taken for ever. An era read (readEra) has one for all its
// reads together. A variable so a test can shorten it.
var readTimeout = 30 * time.Second

// Source is what the Reader reads: the blockchain client. It reads what the floor calculator reads,
// the best block, whether a lane has any row (unflooredLaneHasRows), and one lane's rows ending above
// its floor (lowestOlderRow).
type Source interface {
	GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error)
	LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error)
	FloorSource
}

// Reader is one process's index of the lane map and the counts of its answers.
type Reader struct {
	logger ulogger.Logger
	source Source
	// foldDepth is the lane depth (settings.LaneDepth): how deep the index folds a block, how long a
	// side index lives, and the depth at which PruneJudge calls a row's block settled.
	foldDepth uint32
	// startBlocks is how many main-chain blocks a build walks at least, maxWalk how far a walk back
	// looks for a held block, and buildBatch and buildChunk a build's header batch and row chunk;
	// the constants outside tests.
	startBlocks uint64
	maxWalk     int
	walkBatch   uint64
	buildBatch  uint64
	buildChunk  int

	idx atomic.Pointer[lane.Index]
	// over is the byte budget of every index the Reader builds and the cache that reads their
	// spilled rows back; nil builds indexes that keep every row's hole data.
	over *lane.Overflow

	// side is the index of a chain the main index's floors do not hold, a fork that joins the main
	// chain below its anchor, built for block validation from the stored floors valid on that chain
	// (fallbackView). One is kept, under the load token, until the main tip is the fold depth past
	// the tip it was built at.
	side *sideIndex
	// loading holds one token while a load runs, so the follower and block validation do not
	// read the same rows twice. It is a channel, not a mutex, so a caller waiting for it gives up
	// when its context ends.
	loading chan struct{}

	disagree disagreementLog

	// unreachable holds blocks whose walk back found no held block, by hash, with the tip block
	// the index had then, so another check of the same block does not repeat the walk until the
	// tip changes, a same-height reorg included. A later block on that fork is walked again. It is
	// bounded by maxUnreachable.
	unreachableMu sync.Mutex
	unreachable   map[chainhash.Hash]uint32

	prepareWarned map[string]time.Time

	// minedPending is the best block while today's mined write of it (setMined) has not finished,
	// nil otherwise (KindMinedPending). It counts only until its deadline, so a write that failed
	// stops counting even if the follower cannot read again. At lanes (minedWriteStopped) it is
	// always nil. now is the clock, a field so a test can move it.
	minedPending atomic.Pointer[minedWait]
	now          func() time.Time
	// minedWriteStopped is set once, before the Reader is published, when the node runs at
	// utxostore_laneMigration lanes: the mined write has stopped, so no block's write is pending and
	// nothing compares an answer with today's. A Reader built without it behaves as at shadow.
	minedWriteStopped bool

	// rowsDue are loaded blocks with no rows that may still get some (waitsForRows), by ID with their
	// hash: ones whose mined_set was false when loaded, since the mined step inserts a block's rows
	// before it sets mined_set, and ones of several transactions loaded as mined, whose mined_set the
	// header batch gave and a reset during the row read may have made stale. The follower reads them after a poll finds the best block mined (rereadRows), until a
	// read finds rows, a read finds the block's mined step finished with none, or the index no longer
	// holds the block. There is no time limit: a main-chain block whose rows the index lacks would
	// otherwise read unmined until the next build. Held under the load token. bestMined is that
	// poll's reading; only the follower touches it.
	rowsDue   map[uint32]chainhash.Hash
	bestMined bool

	// eraHeights are the era heights of the chain (lane.EraHeights): every index the Reader builds
	// holds the stored floors at them (loadEras). eraNext is when the follower may next read an era
	// that did not load whole, eraRetry after its last read. Held under the load token.
	eraHeights []uint32
	eraRetry   time.Duration
	eraNext    map[uint32]time.Time
}

// minedWait is a best block whose mined write has not finished, and when its answers stop counting
// mined_pending: minedWriteLimit after the block was stored.
type minedWait struct {
	id    uint32
	until time.Time
}

var current atomic.Pointer[Reader]

// Current is the process's Reader, nil at off or before the daemon starts it.
func Current() *Reader { return current.Load() }

// Start starts the process's Reader at shadow and returns it; at off it returns nil and leaves
// none. The Reader follows the chain until ctx ends. A Reader started earlier in the process is
// replaced.
func Start(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, source Source) *Reader {
	return StartConnecting(ctx, logger, tSettings, func(context.Context) (Source, error) { return source, nil }, 0)
}

// StartConnecting is Start with a source still to connect: the Reader is the process's at once,
// so parent checks count not_ready while connect is retried every retry until it succeeds or ctx
// ends. Then the Reader follows the chain from that source.
func StartConnecting(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, connect func(context.Context) (Source, error), retry time.Duration) *Reader {
	if !tSettings.UtxoStore.LaneMigration.Stamps() {
		current.Store(nil)

		return nil
	}

	r := newReader(logger, nil, tSettings.LaneDepth())
	r.eraHeights = lane.EraHeights(tSettings.ChainCfgParams)
	r.minedWriteStopped = tSettings.UtxoStore.LaneMigration.StopsMinedWrites()

	if warning := tSettings.LaneDepthLowered(); warning != "" && logger != nil {
		logger.Warnf("[lanereader] %s", warning)
	}

	r.over = r.newOverflow(tSettings.UtxoStore.LaneReaderHoleBudget, readTimeout)
	context.AfterFunc(ctx, r.over.Close)
	current.Store(r)

	go func() {
		for {
			source, err := connect(ctx)
			if err == nil {
				// The follower publishes the first snapshot after this, and the reads that use the
				// source wait for a snapshot.
				r.source = source
				r.follow(ctx)

				return
			}

			if ctx.Err() != nil {
				return
			}

			r.logger.Warnf("[lanereader] connecting to the blockchain service for the lane index, retrying in %s: %v", retry, err)
			sleep(ctx, retry)
		}
	}()

	return r
}

// InstallIndex makes a Reader over idx, which the caller keeps current, the process's Reader, and
// returns it, at idx's fold depth. It follows no chain. Tests of the readers in other packages use it
// to judge against an index they built; Start at off removes it.
func InstallIndex(logger ulogger.Logger, idx *lane.Index) *Reader {
	r := newReader(logger, nil, idx.FoldDepth())
	r.idx.Store(idx)
	current.Store(r)

	return r
}

func newReader(logger ulogger.Logger, source Source, foldDepth uint32) *Reader {
	initMetrics()

	r := &Reader{logger: logger, source: source, foldDepth: foldDepth, startBlocks: startBlocks, maxWalk: maxWalk, walkBatch: walkBatch, buildBatch: buildBatch, buildChunk: buildChunk, loading: make(chan struct{}, 1), now: time.Now, eraRetry: eraRetryInterval, eraNext: map[uint32]time.Time{}}
	r.idx.Store(lane.NewIndex(foldDepth))

	return r
}

// FoldDepth is the lane depth the Reader runs at (settings.LaneDepth): the depth its index folds
// at and PruneJudge's depth. 0 on a nil Reader.
func (r *Reader) FoldDepth() uint32 {
	if r == nil {
		return 0
	}

	return r.foldDepth
}

// Snapshot is the index's newest snapshot, nil until it has loaded its first tip.
func (r *Reader) Snapshot() *lane.IndexSnapshot {
	if r == nil {
		return nil
	}

	return r.idx.Load().Snapshot()
}

// ViewOfIDs is the view of the chain whose blocks are ids in the newest snapshot, nil until the
// index has its first tip.
func (r *Reader) ViewOfIDs(ids map[uint32]bool) *lane.ChainView {
	if s := r.Snapshot(); s != nil {
		return s.ViewOfIDs(ids)
	}

	return nil
}

// MainView is the view of the main chain in the newest snapshot, nil until the index has its
// first tip.
func (r *Reader) MainView() *lane.ChainView {
	if s := r.Snapshot(); s != nil {
		return s.Main()
	}

	return nil
}

// MinedOnMainChain answers whether lane position pos is mined on the main chain, from a row or a floor
// of the newest snapshot. When it is not, reason names why: "not_ready" while the index has no tip
// (and on a nil Reader), "no_position" for an invalid position, "not_loaded" when a row spilled past
// the index's budget was not in memory (its read queued or failed), "not_mined" otherwise. The stuck-flag
// check judges by it at rows and lanes (utxo.RowJudge).
func (r *Reader) MinedOnMainChain(pos uint64) (mined bool, reason string) {
	v := r.MainView()
	if v == nil {
		return false, "not_ready"
	}

	if !lane.Valid(pos) {
		return false, "no_position"
	}

	switch a := v.Lookup(pos); {
	case a.Via == lane.ViaUnread:
		return false, "not_loaded"
	case !a.Mined:
		return false, "not_mined"
	}

	return true, ""
}

// JudgeTaken answers whether lane position pos is taken on view, a chain of snap, for a caller
// that must not act on a guess. judged is false when the index cannot tell: no snapshot or view, an
// invalid position, an unread spilled row, a view whose floors or older blocks are not known, a
// view given as a set of block IDs, which its caller may have cut to a window, a position below
// what the index holds, or a block of the view whose rows have not come.
func JudgeTaken(snap *lane.IndexSnapshot, view *lane.ChainView, pos uint64) (taken, judged bool) {
	if snap == nil || view == nil || !lane.Valid(pos) {
		return false, false
	}

	a := view.Lookup(pos)

	switch {
	case a.Mined:
		return true, true
	case a.Via == lane.ViaUnread,
		view.Disconnected(),
		view.IDSet(),
		view.HasBlocksWithoutRows(),
		!view.FloorValid() && snap.AnchorHeight() > 0,
		snap.BeforeStart(pos):
		return false, false
	}

	return false, true
}

// judgeTakenFirst is JudgeTakenWait's first answer; a test replaces it to land a row between that
// answer and the check of whether to wait.
var judgeTakenFirst = JudgeTaken

// JudgeTakenWait is JudgeTaken for a caller that may wait, such as a one-shot command: while pos
// needs a spilled row the lookup queued (ViaUnread), it waits for the queued reads and asks again,
// at most three times, and stops early when ctx ends. A row that landed since the first answer is
// asked about once more, without a wait.
func (r *Reader) JudgeTakenWait(ctx context.Context, snap *lane.IndexSnapshot, view *lane.ChainView, pos uint64) (taken, judged bool) {
	taken, judged = judgeTakenFirst(snap, view, pos)

	for i := 0; i < 3 && !judged && r != nil && r.over != nil && view != nil; i++ {
		unread := view.Lookup(pos).Via == lane.ViaUnread
		if unread && r.over.Wait(ctx) != nil {
			break
		}

		taken, judged = JudgeTaken(snap, view, pos)

		if !unread {
			break
		}
	}

	return taken, judged
}

// MinedOnMainChainWait is MinedOnMainChain for a caller that may wait, such as a one-shot command
// whose index starts with nothing cached: while pos answers "not_loaded", it waits for the reads the
// lookup queued and asks again, at most three times, and stops early when ctx ends.
func (r *Reader) MinedOnMainChainWait(ctx context.Context, pos uint64) (mined bool, reason string) {
	mined, reason = r.MinedOnMainChain(pos)

	for i := 0; i < 3 && reason == "not_loaded" && r != nil && r.over != nil; i++ {
		if r.over.Wait(ctx) != nil {
			break
		}

		mined, reason = r.MinedOnMainChain(pos)
	}

	return mined, reason
}

// Placement is where a lane position was mined on one chain, as a reader at utxostore_laneMigration
// lanes needs it: the mined write has stopped there, so a record mined since the switch lists no
// block, and the lane rows are the only record of where it was mined.
type Placement struct {
	// Mined is set when a block of the chain took the position, by a row or below its lane's floor.
	Mined bool
	// BlockID and Height name the block whose row took the position. Both are zero for a floor
	// answer, which names no block.
	BlockID uint32
	Height  uint32
	// Settled is set for a floor answer: a main-chain block at or below AnchorHeight, at least the
	// fold depth deep, took the position.
	Settled      bool
	AnchorHeight uint32
	// RulesHeight can stand, in script rules, for the block of a floor answer whose record holds no
	// height: the lowest era height (lane.EraHeights) whose floor settles the position, else
	// AnchorHeight. RulesUnknown names why that cannot be said, as a reader kind; RulesHeight is
	// then zero.
	RulesHeight  uint32
	RulesUnknown string
	// Rowless is set, on the main chain with Mined false, while a main-chain block is held without
	// rows: its mined step has not inserted them yet, and it may have taken the position.
	Rowless bool
	// Unjudged names why the index cannot say, as a reader kind (not_ready, no_position,
	// not_loaded); empty when it can. Mined is then false. A caller deciding a verdict treats it as an
	// error; the validator's locked-and-unmined test reads it as unmined.
	Unjudged string
}

// PlaceOnMain answers where the main chain mined lane position pos, from the newest snapshot. It
// never waits for a load: it is one lookup, for callers on a transaction's hot path.
func (r *Reader) PlaceOnMain(pos uint64) Placement {
	p := r.place(r.MainView(), pos)

	if !p.Mined && p.Unjudged == "" {
		p.Rowless = r.Snapshot().MainBlocksWithoutRows() > 0
	}

	return p
}

// PlaceOnChain answers where the chain ending at the stored block hash mined lane position pos,
// loading that chain first as block validation's checks do (lanesView). It waits for the load, up
// to prepareTimeout; Rowless is set when a block of that chain is held without rows.
func (r *Reader) PlaceOnChain(ctx context.Context, hash chainhash.Hash, pos uint64) Placement {
	return r.PlaceAllOnChain(ctx, hash, []uint64{pos})[0]
}

// BlocksTaking returns every block in the index, on the main chain or off it, whose row takes the
// packed lane position pos. unjudged names why the index cannot list them all: not ready, no
// position, or a spilled row not read. A settled block below a floor keeps no row, and a block whose
// mined step has not inserted its rows yet has none, so neither is listed, as a record's block list
// does not list a block before its mined write lands.
func (r *Reader) BlocksTaking(pos uint64) (ids []uint32, unjudged string) {
	if r == nil {
		return nil, KindNotReady
	}

	s := r.Snapshot()

	switch {
	case s == nil:
		return nil, KindNotReady
	case !lane.Valid(pos):
		return nil, KindNoPosition
	}

	ids, judged := s.Takers(pos)
	if !judged {
		return nil, KindNotLoaded
	}

	return ids, ""
}

// PlaceAllOnChain is PlaceOnChain for each position of positions, on one load of the chain ending at
// the stored block hash.
func (r *Reader) PlaceAllOnChain(ctx context.Context, hash chainhash.Hash, positions []uint64) []Placement {
	judge := r.ParentJudge(ctx, hash)
	places := make([]Placement, len(positions))

	for i, pos := range positions {
		places[i] = judge.Place(pos)
	}

	return places
}

// place answers pos on v. "Not mined" is given only where nothing the index holds could hide the
// position: not on a chain the floors do not hold on, nor below everything the index saw of the
// position's lane. Those, an invalid position and a spilled row not in memory leave it unjudged.
func (r *Reader) place(v *lane.ChainView, pos uint64) Placement {
	if r == nil || v == nil {
		return Placement{Unjudged: KindNotReady}
	}

	if !lane.Valid(pos) {
		return Placement{Unjudged: KindNoPosition}
	}

	a := r.lookup(v, pos)

	switch {
	case a.Via == lane.ViaUnread:
		return Placement{Unjudged: KindNotLoaded}
	case a.Via == lane.ViaRow:
		return Placement{Mined: true, BlockID: a.BlockID, Height: a.Height}
	case a.Mined:
		s := v.Snapshot()
		p := Placement{Mined: true, Settled: true, AnchorHeight: s.AnchorHeight()}

		height, known := s.RulesHeight(pos)
		if !known {
			p.RulesUnknown = KindNotLoaded
		}

		p.RulesHeight = height

		return p
	case !v.FloorValid() || v.Snapshot().BeforeStart(pos):
		return Placement{Unjudged: KindNotLoaded}
	}

	return Placement{}
}

// follow builds the index, then keeps its tip on the main chain's until ctx ends.
func (r *Reader) follow(ctx context.Context) {
	var tip chainhash.Hash

	for ctx.Err() == nil {
		next, err := r.step(ctx, tip)
		if err != nil {
			if ctx.Err() != nil {
				return
			}

			prometheusLaneReaderFollowErrors.Inc()
			r.logger.Warnf("[lanereader] following the chain: %v", err)

			sleep(ctx, retryAfter)

			continue
		}

		tip = next

		r.rereadRows(ctx)
		r.loadMainEras(ctx, tip)

		sleep(ctx, pollInterval)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// step reads the best block and, if it is not tip, moves the index to it, building the index
// first if it has no tip yet. It returns the tip the index now has.
func (r *Reader) step(ctx context.Context, tip chainhash.Hash) (chainhash.Hash, error) {
	bestCtx, cancel := context.WithTimeout(ctx, readTimeout)
	header, _, err := r.source.GetBestBlockHeader(bestCtx)

	cancel()

	if err != nil {
		return tip, errors.NewServiceError("reading the best block", err)
	}

	best := *header.Hash()

	r.noteMinedWrite(ctx, best)

	if best == tip && r.Snapshot() != nil {
		return tip, nil
	}

	if !r.lockLoad(ctx) {
		return tip, ctx.Err()
	}
	defer r.unlockLoad()

	if r.Snapshot() == nil {
		if err = r.rebuild(ctx, best, "start", nil); err != nil {
			return tip, err
		}

		return best, nil
	}

	defer r.dropOldSide()

	found, err := r.loadAncestry(ctx, r.idx.Load(), best, 0)
	if err != nil {
		return tip, err
	}

	if !found {
		// Out of the walk's reach: the index's own floors carry on if the new chain holds its anchor.
		if err = r.rebuild(ctx, best, "gap", r.idx.Load()); err != nil {
			return tip, err
		}

		return best, nil
	}

	if err = r.idx.Load().SetTip(best); err != nil {
		// By identity: teranode's errors.Is matches any error of the same code, and SetTip's other
		// errors are processing errors too.
		if err != lane.ErrDeepReorg { //nolint:errorlint // SetTip returns the sentinel unwrapped
			return tip, err
		}

		if err = r.rebuild(ctx, best, "deep_reorg", nil); err != nil {
			return tip, err
		}
	}

	r.publishMetrics()

	return best, nil
}

// noteMinedWrite reads the best block's mined_set flag every poll: the flag lands after the block
// is stored, once the mined step has inserted its rows, and a reorg or an invalidation can clear
// it. The flag decides whether the follower reads late rows (rereadRows). It also records whether
// today's mined write of the best block has finished: a failed read, or a write still unfinished
// minedWriteLimit after the block was stored, leaves no block pending, so its answers count as they
// did. At lanes (minedWriteStopped) no block is ever pending and no write is waited for; a failed
// read is still counted and warned about once a minute.
func (r *Reader) noteMinedWrite(ctx context.Context, best chainhash.Hash) {
	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	_, meta, err := r.source.GetBlockHeader(readCtx, &best)

	cancel()

	if err == nil && meta == nil {
		err = errors.NewProcessingError("the blockchain service returned no metadata for block %s", best.String())
	}

	r.bestMined = err == nil && meta.MinedSet

	switch {
	case err != nil:
		r.minedPending.Store(nil)

		prometheusLaneReaderFollowErrors.Inc()

		if r.warnAMinute("mined_set") {
			if r.minedWriteStopped {
				r.logger.Warnf("[lanereader] reading best block %s's mined_set flag failed, so late rows are not read until a read succeeds: %v", best.String(), err)
			} else {
				r.logger.Warnf("[lanereader] reading best block %s's mined_set flag failed, so answers from its rows count lanes_only until a read succeeds: %v", best.String(), err)
			}
		}
	case meta.MinedSet || r.minedWriteStopped:
		r.minedPending.Store(nil)
	default:
		until := time.Unix(int64(meta.Timestamp), 0).Add(minedWriteLimit)
		if r.now().Before(until) {
			r.minedPending.Store(&minedWait{id: meta.ID, until: until})

			return
		}

		r.minedPending.Store(nil)

		if r.warnAMinute("mined_write_slow") {
			r.logger.Warnf("[lanereader] best block %s's mined write has not finished %s after the block was stored, so answers from its rows count lanes_only", best.String(), minedWriteLimit)
		}
	}
}

// lockLoad takes the load token, or reports false if ctx ends first.
func (r *Reader) lockLoad(ctx context.Context) bool {
	select {
	case r.loading <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (r *Reader) unlockLoad() { <-r.loading }

// rebuild replaces the index with one build makes for the chain ending at tip, from base's floors
// when base is given and tip's chain holds base's anchor, otherwise from the stored floors. The
// caller holds the load token.
func (r *Reader) rebuild(ctx context.Context, tip chainhash.Hash, reason string, base *lane.Index) error {
	start := time.Now()

	idx, due, st, err := r.build(ctx, tip, base)
	if err != nil {
		return err
	}

	// A block the old index was still waiting on stays due: one the new index holds takes its rows,
	// and the next reread drops the rest.
	for id, hash := range r.rowsDue {
		if _, ok := due[id]; !ok {
			due[id] = hash
		}
	}

	r.idx.Store(idx)
	r.rowsDue = due
	clear(r.eraNext)
	prometheusLaneReaderRebuilds.WithLabelValues(reason).Inc()
	r.publishMetrics()

	s := idx.Snapshot()
	r.logger.Infof("[lanereader] index built (%s) from %s: walked %d blocks from height %d, folded %d, tip %d, anchor %d, in %s: %d rows, %d bytes, %d listed positions", reason, st.from, st.walked, st.lowest, st.folded, s.TipHeight(), s.AnchorHeight(), time.Since(start), s.Stats().Rows, s.Stats().Bytes, s.Stats().Listed)

	return nil
}

// buildStats is what a build did, for its log line.
type buildStats struct {
	from           string
	walked, folded int
	lowest         uint32
}

// errAnchorOffChain is a build's answer when a floor's anchor block the store called an ancestor of
// the tip is not on the chain the walk read.
var errAnchorOffChain = errors.NewProcessingError("a lane floor's anchor is not on the chain the walk read")

// build makes an index of the chain ending at tip, which must be stored, with the blocks whose
// mined step may still insert rows. Each lane starts from a floor: base's, when base is given and its
// anchor is on tip's chain at least the fold depth below tip, else the lane's newest stored floor
// whose anchor is an ancestor of tip at least the fold depth below it (newestFloors). The walk goes down from tip to the
// lowest of those anchors, past each to prove it is on the chain, at least startBlocks blocks, and
// down to the block of any older row of the chain that ends above a stored floor. The blocks above
// the fold depth are held; every deeper block's rows fold straight into the floors, which take a
// row twice or in any order with the same result, so a block below a lane's anchor changes nothing
// in that lane's floor. With no stored floor, a stored floor gone before it was read, or a row of a
// lane with no floor, the walk goes to genesis and every floor then holds its lane from position 1.
// A start from stored floors with no base holds every lane from position 1 too, since it proved that
// every lane with no floor has no row at or below the anchor. An index built from base keeps base's
// claim: a lane met with no floor later starts at position 1 when base holds every lane from
// position 1, and at its first row otherwise (lane.Index.floorToFold).
func (r *Reader) build(ctx context.Context, tip chainhash.Hash, base *lane.Index) (*lane.Index, map[uint32]chainhash.Hash, buildStats, error) {
	st := buildStats{from: "stored floors"}

	tipMeta, err := r.blockMetaByHash(ctx, tip)
	if err != nil {
		return nil, nil, st, err
	}

	tipHeight := tipMeta.Height
	idx := r.newIndex()
	hasAnchor := tipHeight >= r.foldDepth

	var anchorHeight uint32
	if hasAnchor {
		anchorHeight = tipHeight - r.foldDepth
	}

	// The walk reads every block above stop, -1 for genesis. prove holds, by height, each anchor the
	// walk must pass; floored the lanes that start from a floor; force sends the walk to genesis at
	// a row of a lane with none.
	var (
		stop      = int64(-1)
		prove     = map[uint32]uint32{}
		floored   = map[uint8]bool{}
		toGenesis = !hasAnchor
		force     = true
	)

	isAncestor := func(ctx context.Context, id uint32) (bool, error) {
		readCtx, cancel := context.WithTimeout(ctx, readTimeout)
		defer cancel()

		ok, err := r.source.CheckBlockIsAncestorOfBlock(readCtx, []uint32{id}, &tip)
		if err != nil {
			return false, errors.NewServiceError("checking whether block %d is an ancestor of %s", id, tip.String(), err)
		}

		return ok, nil
	}

	if hasAnchor && base != nil {
		baseID, baseHeight, anchored := base.Anchor()

		usable := anchored && baseHeight <= anchorHeight
		if usable {
			if usable, err = isAncestor(ctx, baseID); err != nil {
				return nil, nil, st, err
			}
		}

		if usable {
			idx.StartFrom(base)

			stop, force, st.from = int64(baseHeight)-1, false, "the index's floors"
			prove[baseHeight] = baseID
		} else {
			base = nil
		}
	}

	if hasAnchor && base == nil {
		floors, gone, err := newestFloors(ctx, timedFloors{r.source}, anchorHeight+1, isAncestor)
		if err != nil {
			return nil, nil, st, err
		}

		toGenesis = len(floors) == 0 || len(gone) > 0
		stop = int64(anchorHeight)

		for l, f := range floors {
			if err = idx.StartFloor(f.Floor); err != nil {
				return nil, nil, st, errors.NewProcessingError("lane %d floor at anchor block %d", l, f.AnchorBlockID, err)
			}

			if other, ok := prove[f.AnchorHeight]; ok && other != f.AnchorBlockID {
				return nil, nil, st, errors.NewProcessingError("lane floors anchored at blocks %d and %d, both at height %d, are both called ancestors of %s", other, f.AnchorBlockID, f.AnchorHeight, tip.String())
			}

			floored[l], prove[f.AnchorHeight] = true, f.AnchorBlockID
			stop = min(stop, int64(f.AnchorHeight)-1)

			lowest, found, err := r.lowestOlderRow(ctx, f)
			if err != nil {
				return nil, nil, st, err
			}

			if found {
				stop = min(stop, int64(lowest)-1)
			}
		}

		if !toGenesis {
			if toGenesis, err = r.unflooredLaneHasRows(ctx, floored, anchorHeight); err != nil {
				return nil, nil, st, err
			}
		}
	}

	stop = max(-1, min(stop, int64(tipHeight)-int64(r.startBlocks))) //nolint:gosec // startBlocks is small

	if toGenesis {
		stop, st.from = -1, "genesis"
	}

	// The anchor is the fold depth below the tip, so a fold depth past KeepFoldedBlocks keeps more.
	var keepFrom uint32
	if keep := max(uint32(lane.KeepFoldedBlocks), r.foldDepth); tipHeight > keep {
		keepFrom = tipHeight - keep
	}

	due := map[uint32]chainhash.Hash{}
	from, next := tip, int64(tipHeight)

	for next > stop {
		readCtx, cancel := context.WithTimeout(ctx, readTimeout)
		hs, ms, err := r.source.GetBlockHeaders(readCtx, &from, r.buildBatch)

		cancel()

		if err != nil {
			return nil, nil, st, errors.NewServiceError("reading the block headers below %s", from.String(), err)
		}

		if len(hs) == 0 || len(hs) != len(ms) {
			return nil, nil, st, errors.NewServiceError("block headers from %s: %d headers, %d metas", from.String(), len(hs), len(ms))
		}

		expect := from

		for i, h := range hs {
			if *h.Hash() != expect || int64(ms[i].Height) != next-int64(i) || (ms[i].Height > 0 && h.HashPrevBlock == nil) {
				return nil, nil, st, errors.NewProcessingError("block %s at height %d breaks the walk down from %s", h.Hash().String(), ms[i].Height, tip.String())
			}

			if ms[i].Height > 0 {
				expect = *h.HashPrevBlock
			}
		}

		done := 0

		for done < len(hs) && int64(ms[done].Height) > stop {
			end := done
			for end < len(hs) && end-done < r.buildChunk && int64(ms[end].Height) > stop {
				end++
			}

			rows, pending, err := r.readRows(ctx, hs[done:end], ms[done:end])
			if err != nil {
				return nil, nil, st, err
			}

			if force && !toGenesis {
				for _, blockRows := range rows {
					for _, row := range blockRows {
						if !floored[row.Lane] {
							toGenesis, stop, st.from = true, -1, "genesis"
						}
					}
				}
			}

			var (
				fold     []lane.IndexBlock
				foldRows [][]lane.MapRow
			)

			for k := done; k < end; k++ {
				m := ms[k]

				if want, ok := prove[m.Height]; ok {
					if m.ID != want {
						return nil, nil, st, errors.NewProcessingError("block %d at height %d, where the store put the anchor %d of a floor it called an ancestor of %s", m.ID, m.Height, want, tip.String(), errAnchorOffChain)
					}

					delete(prove, m.Height)
				}

				b := indexBlock(hs[k], m, pending[k-done])

				if hasAnchor && m.Height <= anchorHeight {
					fold, foldRows = append(fold, b), append(foldRows, rows[k-done])
					st.folded++
				} else if err = idx.AddBlock(b, rows[k-done]); err != nil {
					return nil, nil, st, err
				}

				// A folded block is remembered from keepFrom up, or at any depth while its mined step
				// is unfinished, so its late rows can be given to it.
				if waitsForRows(m, rows[k-done], pending[k-done]) && (pending[k-done] || m.Height > anchorHeight || m.Height >= keepFrom) {
					due[m.ID] = *hs[k].Hash()
				}

				st.walked++
				st.lowest = m.Height
			}

			if len(fold) > 0 {
				if err = idx.FoldSettled(fold, foldRows, keepFrom); err != nil {
					return nil, nil, st, err
				}
			}

			done = end
		}

		last := done - 1
		if last < 0 {
			break
		}

		next = int64(ms[last].Height) - 1
		if ms[last].Height > 0 {
			from = *hs[last].HashPrevBlock
		}
	}

	if len(prove) > 0 {
		return nil, nil, st, errors.NewProcessingError("the walk down from %s did not pass %d floor anchors", tip.String(), len(prove), errAnchorOffChain)
	}

	// A start from stored floors that did not walk to genesis holds every lane from position 1 too:
	// each stored floor settles its lane below it, and the start proved that every lane with no floor
	// has no row at or below the anchor (unflooredLaneHasRows; a walked row of one sends the walk to
	// genesis), while the walk loaded every block above. Every block below the walk had finished its
	// mined step when the floor was written (floorCalc.walk refuses one that had not). A block whose
	// finished mined step wrote no rows and that gets its first rows later is not seen until the next
	// build, as on a genesis-built index (bsv-blockchain/teranode#2518). A position no row of such a
	// lane took is then not mined, not unjudged (BeforeStart). An index started from base keeps
	// base's claim.
	if next < 0 || (hasAnchor && base == nil) {
		idx.FromGenesis()
	}

	if err = idx.SetTip(tip); err != nil {
		return nil, nil, st, err
	}

	return idx, due, st, nil
}

// lowestOlderRow returns the height of the lowest stored block with a row of floor f's lane ending
// above f, at or below its anchor, and false when there is none. The rows come from every stored
// block, forks included; the walk decides which are on the chain and folds those.
func (r *Reader) lowestOlderRow(ctx context.Context, f *lane.StoredFloor) (uint32, bool, error) {
	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	rows, err := r.source.LaneMapRowsEndingAbove(readCtx, f.Lane, f.Position-1, f.AnchorHeight)

	cancel()

	if err != nil {
		return 0, false, errors.NewServiceError("reading lane %d rows ending above floor %d", f.Lane, f.Position, err)
	}

	var (
		lowest uint32
		found  bool
		seen   = map[uint32]bool{}
	)

	for _, row := range rows {
		if seen[row.BlockID] {
			continue
		}

		seen[row.BlockID] = true

		readCtx, cancel := context.WithTimeout(ctx, readTimeout)
		blk, err := r.source.GetBlockByID(readCtx, uint64(row.BlockID))

		cancel()

		if err != nil {
			return 0, false, errors.NewServiceError("reading block %d, whose lane %d row ends above floor %d", row.BlockID, f.Lane, f.Position, err)
		}

		if !found || blk.Height < lowest {
			lowest, found = blk.Height, true
		}
	}

	return lowest, found, nil
}

// unflooredLaneHasRows reports whether a lane with no valid floor has a row in a stored block at or
// below anchorHeight. Such a lane's rows may all sit below every stored anchor, where the walk never
// reads, so the build must walk to genesis. It asks once per lane with no floor, up to 255 lanes,
// and each ask returns one answer, not the lane's rows.
func (r *Reader) unflooredLaneHasRows(ctx context.Context, floored map[uint8]bool, anchorHeight uint32) (bool, error) {
	for l := 0; l <= lane.MaxLane; l++ {
		laneNum := uint8(l) //nolint:gosec // l is at most MaxLane
		if floored[laneNum] {
			continue
		}

		readCtx, cancel := context.WithTimeout(ctx, readTimeout)
		has, err := r.source.LaneHasRowsAtOrBelow(readCtx, laneNum, anchorHeight)

		cancel()

		if err != nil {
			return false, errors.NewServiceError("reading whether lane %d, which has no floor, has rows", laneNum, err)
		}

		if has {
			return true, nil
		}
	}

	return false, nil
}

// timedFloors gives each floor read of a build its own deadline, as the build's other reads have.
type timedFloors struct{ Source }

func (s timedFloors) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()

	return s.Source.LaneFloorAnchors(readCtx, minAnchorHeight)
}

func (s timedFloors) LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error) {
	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()

	return s.Source.LaneFloor(readCtx, laneNum, anchorBlockID)
}

// indexBlock is the block with header h and metadata m as the index takes it.
func indexBlock(h *model.BlockHeader, m *model.BlockHeaderMeta, pending bool) lane.IndexBlock {
	b := lane.IndexBlock{ID: m.ID, Height: m.Height, Hash: *h.Hash(), TxCount: m.TxCount, RowsPending: pending}
	if h.HashPrevBlock != nil {
		b.Parent = *h.HashPrevBlock
	}

	return b
}

// errBehindIndex is loadAncestry's answer for a block below the lowest height the index holds:
// no ancestor of it is loaded, so walking back would read maxWalk headers for nothing.
var errBehindIndex = errors.NewProcessingError("block is below the lane index's start")

// loadAncestry loads into idx every block from hash back to the first one it holds. It reports
// false when it found none within maxWalk blocks, rounded up to whole batches of walkBatch (1,024
// headers at the defaults), and errBehindIndex, after reading the first batch, when hash is below
// start. The caller holds the load token.
func (r *Reader) loadAncestry(ctx context.Context, idx *lane.Index, hash chainhash.Hash, start uint32) (bool, error) {
	var (
		headers []*model.BlockHeader
		metas   []*model.BlockHeaderMeta
		found   bool
	)

	for from := hash; len(headers) < r.maxWalk && !found; {
		readCtx, cancel := context.WithTimeout(ctx, readTimeout)
		hs, ms, err := r.source.GetBlockHeaders(readCtx, &from, r.walkBatch)

		cancel()

		if err != nil {
			return false, errors.NewServiceError("reading block headers from %s", from.String(), err)
		}

		if len(hs) == 0 || len(hs) != len(ms) {
			return false, errors.NewServiceError("block headers from %s: %d headers, %d metas", from.String(), len(hs), len(ms))
		}

		if from == hash && ms[0].Height < start {
			return false, errBehindIndex
		}

		for i, h := range hs {
			if idx.Has(*h.Hash()) {
				found = true

				break
			}

			headers, metas = append(headers, h), append(metas, ms[i])
		}

		// The walk reached genesis: a short batch, or a full one that ends at it, whose parent
		// hash is all zeros.
		last := hs[len(hs)-1]
		if uint64(len(hs)) < r.walkBatch || last.HashPrevBlock == nil || last.HashPrevBlock.IsEqual(&chainhash.Hash{}) {
			found = true

			break
		}

		from = *last.HashPrevBlock
	}

	if !found {
		return false, nil
	}

	return true, r.load(ctx, idx, headers, metas)
}

// walkLimit is how many headers a walk back reads at most: maxWalk rounded up to whole batches.
func (r *Reader) walkLimit() int {
	batch := int(r.walkBatch) //nolint:gosec // a batch is small

	return (r.maxWalk + batch - 1) / batch * batch
}

// load reads the rows of each block and adds the blocks to idx. A block loaded without rows whose
// mined step may still insert them goes in idx's due blocks (dueFor).
func (r *Reader) load(ctx context.Context, idx *lane.Index, headers []*model.BlockHeader, metas []*model.BlockHeaderMeta) error {
	rows, pending, err := r.readRows(ctx, headers, metas)
	if err != nil {
		return err
	}

	due := r.dueFor(idx)

	for i, h := range headers {
		if err := idx.AddBlock(indexBlock(h, metas[i], pending[i]), rows[i]); err != nil {
			return err
		}

		if due != nil && waitsForRows(metas[i], rows[i], pending[i]) {
			due[metas[i].ID] = *h.Hash()
		}
	}

	return nil
}

// waitsForRows reports whether a block read with no rows is read again (rereadInto): one whose
// mined step had not finished (pending), or one of several transactions whose mined_set the read
// trusted from the header batch, which a mined-set reset during the read may have made stale. The
// reread drops the second kind once it finds the same mined_set write around its own read. A block
// of only its coinbase had its mined_set checked around the read (readRows).
func waitsForRows(m *model.BlockHeaderMeta, rows []lane.MapRow, pending bool) bool {
	return len(rows) == 0 && m.TxCount > 0 && (pending || m.TxCount > 1)
}

// dueFor is the map of blocks waiting for rows of idx, the main index or the side index, and nil
// for another index, such as one a build is making. The caller holds the load token.
func (r *Reader) dueFor(idx *lane.Index) map[uint32]chainhash.Hash {
	switch {
	case idx == r.idx.Load():
		if r.rowsDue == nil {
			r.rowsDue = map[uint32]chainhash.Hash{}
		}

		return r.rowsDue
	case r.side != nil && idx == r.side.idx:
		return r.side.due
	default:
		return nil
	}
}

// readRows reads the rows of each block, and whether its mined step may still insert rows: its
// mined_set was false, or for a block of only its coinbase, cleared while its rows were read
// (minedSetHeld).
func (r *Reader) readRows(ctx context.Context, headers []*model.BlockHeader, metas []*model.BlockHeaderMeta) ([][]lane.MapRow, []bool, error) {
	rows := make([][]lane.MapRow, len(headers))
	pending := make([]bool, len(headers))

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(loadConcurrency)

	for i := range headers {
		g.Go(func() error {
			pending[i] = !metas[i].MinedSet

			var before *model.BlockHeaderMeta

			if metas[i].MinedSet && metas[i].TxCount == 1 {
				var err error
				if before, err = r.blockMeta(gCtx, headers[i]); err != nil {
					return err
				}
			}

			readCtx, cancel := context.WithTimeout(gCtx, readTimeout)
			got, err := r.source.LaneMapRows(readCtx, metas[i].ID)

			cancel()

			if err != nil {
				prometheusLaneReaderLoads.WithLabelValues("error").Inc()

				return errors.NewServiceError("reading the lane map rows of block %d", metas[i].ID, err)
			}

			prometheusLaneReaderLoads.WithLabelValues("ok").Inc()

			rows[i] = got

			if before != nil && len(got) == 0 {
				held, err := r.minedSetHeld(gCtx, headers[i], before)
				if err != nil {
					return err
				}

				pending[i] = !held
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, nil, err
	}

	return rows, pending, nil
}

// blockMeta reads the metadata of the block with header h, its mined_set generation included.
func (r *Reader) blockMeta(ctx context.Context, h *model.BlockHeader) (*model.BlockHeaderMeta, error) {
	return r.blockMetaByHash(ctx, *h.Hash())
}

// blockMetaByHash reads the metadata of block hash, its mined_set generation included.
func (r *Reader) blockMetaByHash(ctx context.Context, hash chainhash.Hash) (*model.BlockHeaderMeta, error) {
	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()

	_, meta, err := r.source.GetBlockHeader(readCtx, &hash)
	if err == nil && meta == nil {
		err = errors.NewProcessingError("the blockchain service returned no metadata for block %s", hash.String())
	}

	if err != nil {
		return nil, errors.NewServiceError("reading the metadata of block %s", hash.String(), err)
	}

	return meta, nil
}

// minedSetHeld reports whether the block with header h was mined, by the same write, both before
// (before) and after its rows were read. A block of only its coinbase mined before the coinbase lane
// has no rows; one whose mined_set was cleared in between is mined again and gets its coinbase's row.
func (r *Reader) minedSetHeld(ctx context.Context, h *model.BlockHeader, before *model.BlockHeaderMeta) (bool, error) {
	after, err := r.blockMeta(ctx, h)
	if err != nil {
		return false, err
	}

	return before.MinedSet && after.MinedSet && before.MinedSetGeneration == after.MinedSetGeneration, nil
}

// rereadRows reads the rows of each block the main and the side index wait for, after a poll found
// the best block mined (rereadInto).
func (r *Reader) rereadRows(ctx context.Context) {
	if !r.bestMined || !r.lockLoad(ctx) {
		return
	}
	defer r.unlockLoad()

	if r.rereadInto(ctx, r.idx.Load(), r.rowsDue) {
		clear(r.eraNext)
		r.publishMetrics()
	}

	if r.side != nil && r.rereadInto(ctx, r.side.idx, r.side.due) {
		clear(r.side.eraNext)
	}
}

// rereadInto reads the rows of each block in due and gives idx those it finds (Index.FillRows); a
// folded block's rows fold into the floors. A read that finds rows drops the block. So does one that
// finds none after the block's mined step finished: mined_set set, by the same write, both before and
// after the read, as for a block quick validation took at shadow. A block idx no longer holds is
// dropped too. A read that fails, or finds no rows while the mined step may still insert some, keeps
// the block for the next poll, however long that takes. It publishes and reports whether idx took any
// rows or a block stopped waiting for them. The caller holds the load token.
func (r *Reader) rereadInto(ctx context.Context, idx *lane.Index, due map[uint32]chainhash.Hash) bool {
	if len(due) == 0 {
		return false
	}

	s := idx.Snapshot()
	changed := false

	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()

	for id, hash := range due {
		if s != nil {
			if state, _ := s.Block(id); state != lane.BlockNoRows {
				delete(due, id)

				continue
			}
		}

		before, err := r.blockMetaByHash(readCtx, hash)
		if err != nil {
			prometheusLaneReaderLoads.WithLabelValues("error").Inc()

			continue
		}

		rows, err := r.source.LaneMapRows(readCtx, id)
		if err != nil {
			prometheusLaneReaderLoads.WithLabelValues("error").Inc()

			continue
		}

		prometheusLaneReaderLoads.WithLabelValues("ok").Inc()

		if len(rows) == 0 {
			// The best block being mined does not mean this block's mined step has run: a fork
			// block's can come later, and a failed one is retried.
			if !before.MinedSet {
				continue
			}

			after, err := r.blockMetaByHash(readCtx, hash)
			if err != nil {
				prometheusLaneReaderLoads.WithLabelValues("error").Inc()

				continue
			}

			if !after.MinedSet || after.MinedSetGeneration != before.MinedSetGeneration {
				continue
			}

			// A block already finished is read again by each view that meets it (rereadDue), and changes
			// nothing.
			if idx.FinishRowsWithoutRows(id) {
				changed = true
			}

			delete(due, id)
			prometheusLaneReaderLoads.WithLabelValues("mined_without_rows").Inc()

			continue
		}

		delete(due, id)

		got, err := idx.FillRows(id, rows)
		if err != nil {
			r.logger.Warnf("[lanereader] block %d's rows, read again after it was loaded without any, do not load: %v", id, err)

			continue
		}

		if got {
			changed = true

			prometheusLaneReaderLateRows.Inc()
		}
	}

	if changed {
		idx.Publish()
	}

	return changed
}

// sideIndex is an index built for a chain the main index's floors do not hold, the main tip's height
// when it was built, and its blocks waiting for rows.
type sideIndex struct {
	idx     *lane.Index
	builtAt uint32
	due     map[uint32]chainhash.Hash
	// eraNext is the Reader's eraNext for this index.
	eraNext map[uint32]time.Time
}

// dropOldSide drops the side index once the main tip is the fold depth past the tip it was built
// at, to bound its memory; a later validation of that fork builds it again. The caller holds the
// load token.
func (r *Reader) dropOldSide() {
	if r.side == nil {
		return
	}

	if s := r.Snapshot(); s != nil && s.TipHeight() >= r.side.builtAt+r.foldDepth {
		r.side = nil
	}
}

// withFloors returns v, the main index's view of the chain ending at hash, when the floors hold on
// it. Otherwise the chain joins the main chain below the anchor, or leaves what the index holds
// first, so the main index has folded rows the chain may not hold: it returns the view of the side
// index, which starts each lane from the newest stored floor valid on that chain (sideView), or v
// when that cannot be built, whose floors do not hold. locked says the caller holds the load token.
func (r *Reader) withFloors(ctx context.Context, hash chainhash.Hash, v *lane.ChainView, locked bool) *lane.ChainView {
	if v.FloorValid() {
		return v
	}

	if !locked {
		if !r.lockLoad(ctx) {
			return v
		}
		defer r.unlockLoad()
	}

	if sv := r.sideView(ctx, hash); sv != nil {
		return sv
	}

	return v
}

// sideView returns the side index's view of the chain ending at hash, loading hash's ancestry into
// it, or building it again from the stored floors for hash's chain (build), and nil when that fails.
// The caller holds the load token.
func (r *Reader) sideView(ctx context.Context, hash chainhash.Hash) *lane.ChainView {
	if r.side != nil {
		side := r.side.idx

		if v, ok := side.Snapshot().ViewFrom(hash); ok && v.FloorValid() {
			return r.sideEras(ctx, hash, v)
		}

		if found, err := r.loadAncestry(ctx, side, hash, side.Snapshot().StartHeight()); err == nil && found {
			side.Publish()

			if v, ok := side.Snapshot().ViewFrom(hash); ok && v.FloorValid() {
				return r.sideEras(ctx, hash, v)
			}
		}
	}

	start := time.Now()

	idx, due, st, err := r.build(ctx, hash, nil)
	if err != nil {
		if ctx.Err() == nil {
			r.prepareFailed("fallback_error", "[lanereader] building the lane index of the chain ending at %s, which the main index's floors do not hold, from the stored floors: %v", hash.String(), err)
		}

		return nil
	}

	var builtAt uint32
	if s := r.Snapshot(); s != nil {
		builtAt = s.TipHeight()
	}

	r.side = &sideIndex{idx: idx, builtAt: builtAt, due: due, eraNext: map[uint32]time.Time{}}
	prometheusLaneReaderRebuilds.WithLabelValues("fork_fallback").Inc()

	s := idx.Snapshot()
	r.logger.Infof("[lanereader] side index built for the chain ending at %s, which the main index's floors do not hold, from %s: walked %d blocks from height %d, anchor %d, in %s", hash.String(), st.from, st.walked, st.lowest, s.AnchorHeight(), time.Since(start))

	if v, ok := s.ViewFrom(hash); ok && v.FloorValid() {
		return r.sideEras(ctx, hash, v)
	}

	return nil
}

// sideEras returns v, the side index's view of the chain ending at hash, after reading the era
// floors the side index does not hold whole: no follower reads them for it, so a view asked for
// does, an era at most once per eraRetry. v's floors hold on hash's chain, so the era block on it is
// the one below the side index's anchor. The caller holds the load token.
func (r *Reader) sideEras(ctx context.Context, hash chainhash.Hash, v *lane.ChainView) *lane.ChainView {
	if len(v.Snapshot().ErasDue()) == 0 {
		return v
	}

	r.loadEras(ctx, r.side.idx, hash, r.side.eraNext)

	if again, ok := r.side.idx.Snapshot().ViewFrom(hash); ok && again.FloorValid() {
		return again
	}

	return v
}

// loadMainEras reads the era floors the main index does not hold whole, on the chain of its tip. It
// reads without the load token, so a block being prepared does not wait for the reads, and drops
// what it read when the index was rebuilt or rows were read again meanwhile: both clear eraNext.
func (r *Reader) loadMainEras(ctx context.Context, tip chainhash.Hash) {
	s := r.Snapshot()
	if s == nil || len(s.ErasDue()) == 0 || !r.lockLoad(ctx) {
		return
	}

	idx := r.idx.Load()
	eras, until := r.takeDueEras(idx, r.eraNext)

	r.unlockLoad()

	for _, era := range eras {
		floors, ok := r.fetchEra(ctx, era, tip)
		if !ok || !r.lockLoad(ctx) {
			continue
		}

		if r.idx.Load() == idx && r.eraNext[era] == until {
			r.setEra(ctx, idx, era, floors)
		}

		r.unlockLoad()
	}
}

// loadEras reads into idx the stored floors of each era height at or below its anchor that it does
// not hold whole, at the era block on tip's chain, and publishes what it took. tip's chain holds
// idx's anchor. next is idx's: an era read is not read again for eraRetry. The caller holds the load
// token.
func (r *Reader) loadEras(ctx context.Context, idx *lane.Index, tip chainhash.Hash, next map[uint32]time.Time) {
	eras, _ := r.takeDueEras(idx, next)

	for _, era := range eras {
		if floors, ok := r.fetchEra(ctx, era, tip); ok {
			r.setEra(ctx, idx, era, floors)
		}
	}
}

// takeDueEras returns the era heights idx does not hold whole that are due a read, and sets each in
// next to until, eraRetry from now.
func (r *Reader) takeDueEras(idx *lane.Index, next map[uint32]time.Time) (eras []uint32, until time.Time) {
	s := idx.Snapshot()
	if s == nil || r.source == nil {
		return nil, until
	}

	now := r.now()
	until = now.Add(r.eraRetry)

	for _, era := range s.ErasDue() {
		if now.Before(next[era]) {
			continue
		}

		next[era] = until
		eras = append(eras, era)
	}

	return eras, until
}

// fetchEra is readEra with a failure logged and counted, and at lanes (minedWriteStopped) a warning
// when no floor is stored at the era block. ok is false when there is nothing to give an index.
func (r *Reader) fetchEra(ctx context.Context, era uint32, tip chainhash.Hash) (floors []lane.Floor, ok bool) {
	floors, ok, err := r.readEra(ctx, era, tip)
	if err != nil {
		r.eraFailed(ctx, era, err)

		return nil, false
	}

	if !ok && r.minedWriteStopped && r.warnAMinute("era_missing") {
		r.logger.Warnf("[lanereader] no lane floors are stored at era height %d on this chain, so a parent settled by a floor, with no recorded height and not below an earlier era's floor, is refused until the pruner service stores them; check that a pruner is running", era)
	}

	return floors, ok
}

// setEra gives idx an era's floors and publishes them. The caller holds the load token.
func (r *Reader) setEra(ctx context.Context, idx *lane.Index, era uint32, floors []lane.Floor) {
	if err := idx.SetEraFloors(era, floors); err != nil {
		r.eraFailed(ctx, era, err)

		return
	}

	idx.Publish()
}

// eraFailed counts and logs a failed era read, which leaves the era as it was.
func (r *Reader) eraFailed(ctx context.Context, era uint32, err error) {
	if ctx.Err() != nil {
		return
	}

	prometheusLaneReaderFollowErrors.Inc()

	if r.warnAMinute("era_floors") {
		r.logger.Warnf("[lanereader] reading the lane floors at era height %d, so the parents they decide are not judged until a read succeeds: %v", era, err)
	}
}

// readEra reads every lane's stored floor at the block at height era on tip's chain, in lane order.
// The pruner stores one for every lane but one it refused, an empty floor for a lane with no row, so
// a lane without one is missing. ok is false when no floor is stored at that block: the pruner has
// not written the era's floors. It computes no floor. It reads the floors eraReadConcurrency at a
// time, all its reads share one readTimeout, and the first that fails cancels the rest.
func (r *Reader) readEra(ctx context.Context, era uint32, tip chainhash.Hash) (floors []lane.Floor, ok bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()

	anchors, err := r.source.LaneFloorAnchors(ctx, era)
	if err != nil {
		return nil, false, errors.NewServiceError("listing the lane floor anchors from height %d", era, err)
	}

	var (
		stored  [lane.MaxLane + 1]bool
		found   bool
		blockID uint32
		onChain = map[uint32]bool{}
	)

	for _, a := range anchors {
		if a.AnchorHeight != era {
			continue
		}

		on, asked := onChain[a.AnchorBlockID]
		if !asked {
			if on, err = r.source.CheckBlockIsAncestorOfBlock(ctx, []uint32{a.AnchorBlockID}, &tip); err != nil {
				return nil, false, errors.NewServiceError("checking whether block %d is an ancestor of %s", a.AnchorBlockID, tip.String(), err)
			}

			onChain[a.AnchorBlockID] = on
		}

		if on {
			found, blockID, stored[a.Lane] = true, a.AnchorBlockID, true
		}
	}

	if !found {
		return nil, false, nil
	}

	var read [lane.MaxLane + 1]*lane.StoredFloor

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(eraReadConcurrency)

	for l := 0; l <= lane.MaxLane; l++ {
		if !stored[l] {
			continue
		}

		laneNum := uint8(l) //nolint:gosec // l is at most MaxLane

		g.Go(func() error {
			f, err := r.source.LaneFloor(gCtx, laneNum, blockID)
			if err != nil {
				return errors.NewServiceError("reading lane %d's floor at anchor block %d", laneNum, blockID, err)
			}

			read[laneNum] = f

			return nil
		})
	}

	if err = g.Wait(); err != nil {
		return nil, false, err
	}

	for _, f := range read {
		if f != nil {
			floors = append(floors, f.Floor)
		}
	}

	return floors, true, nil
}

// prepare loads the ancestry of block hash, which must be stored, into the index and returns the
// view of the chain ending at it, so block validation judges a block against rows its parent's
// chain holds even before the follower has moved. Block validation calls it through BlockParents
// and ShadowDuplicates. A chain the floors do not hold, one that joins the main chain below the
// anchor, is judged on a side index built from the stored floors valid on it (withFloors). With no
// view it says which kind to count for the answers that needed it: not_loaded for a block below the
// index's start or with no held ancestor, not_ready otherwise.
func (r *Reader) prepare(ctx context.Context, hash chainhash.Hash) (*lane.ChainView, string) {
	if r == nil {
		return nil, KindNotReady
	}

	s := r.Snapshot()
	if s == nil {
		return nil, KindNotReady
	}

	if v, ok := s.ViewFrom(hash); ok {
		return r.withFloors(ctx, hash, v, false), ""
	}

	if r.isUnreachable(hash, s.TipID()) {
		return nil, KindNotLoaded
	}

	if !r.lockLoad(ctx) {
		return nil, KindNotReady
	}
	defer r.unlockLoad()

	// The follower may have moved or rebuilt the index while this waited for the token.
	if s = r.Snapshot(); s == nil {
		return nil, KindNotReady
	}

	if v, ok := s.ViewFrom(hash); ok {
		return r.withFloors(ctx, hash, v, true), ""
	}

	// Another check of the same block may have walked and found nothing while this waited.
	if r.isUnreachable(hash, s.TipID()) {
		return nil, KindNotLoaded
	}

	// A reader installed without a block source (InstallIndex) holds only what it was given.
	if r.source == nil {
		return nil, KindNotLoaded
	}

	idx := r.idx.Load()

	found, err := r.loadAncestry(ctx, idx, hash, s.StartHeight())
	// By identity: teranode's errors.Is matches any processing error in the chain, such as a row
	// that fails its check, which is a read error.
	if err == errBehindIndex { //nolint:errorlint // loadAncestry returns the sentinel unwrapped
		return nil, KindNotLoaded
	}

	if err != nil {
		if ctx.Err() == nil {
			r.prepareFailed("read_error", "[lanereader] loading the ancestry of %s for block validation: %v", hash.String(), err)
		}

		return nil, KindNotReady
	}

	if !found {
		r.markUnreachable(hash, s.TipID())
		r.prepareFailed("no_held_ancestor", "[lanereader] block %s has no block the lane index holds within %d blocks back; its checks count not_loaded until the tip moves", hash.String(), r.walkLimit())

		return nil, KindNotLoaded
	}

	idx.Publish()
	r.publishMetrics()

	if v, ok := idx.Snapshot().ViewFrom(hash); ok {
		return r.withFloors(ctx, hash, v, true), ""
	}

	return nil, KindNotReady
}

// lanesView is prepare for a check that acts on its answer, at lanes: it waits for the load up to
// prepareTimeout, and when blocks of the chain are held without rows it tries once to read their
// rows and those of every other block waiting for them (rereadDue), and loads the chain again.
// rowless is how many blocks of the chain still hold no rows.
func (r *Reader) lanesView(ctx context.Context, hash chainhash.Hash) (v *lane.ChainView, noView string, rowless int) {
	ctx, cancel := context.WithTimeout(ctx, prepareTimeout)
	defer cancel()

	if v, noView = r.prepare(ctx, hash); v == nil {
		return nil, noView, 0
	}

	without := v.WithoutRows()
	if len(without) == 0 {
		return v, "", 0
	}

	r.rereadDue(ctx, without)

	if v, noView = r.prepare(ctx, hash); v == nil {
		return nil, noView, 0
	}

	return v, "", v.BlocksWithoutRows()
}

// rereadDue reads the rows of every block of the main and side indexes still waiting for them
// (rereadInto), whether or not the best block is mined, as a check at lanes needs them now. It waits
// again for the blocks of without too, even those a read found mined with no rows: a block's mined
// step can run again and insert rows after such a read. rereadInto drops from each index's map the
// blocks that index does not hold.
func (r *Reader) rereadDue(ctx context.Context, without map[uint32]chainhash.Hash) {
	// A reader installed without a block source (InstallIndex) holds only what it was given.
	if r.source == nil {
		return
	}

	if !r.lockLoad(ctx) {
		return
	}
	defer r.unlockLoad()

	main := r.dueFor(r.idx.Load())
	for id, h := range without {
		main[id] = h
	}

	if r.rereadInto(ctx, r.idx.Load(), main) {
		clear(r.eraNext)
		r.publishMetrics()
	}

	if r.side != nil {
		if r.side.due == nil {
			r.side.due = map[uint32]chainhash.Hash{}
		}

		for id, h := range without {
			r.side.due[id] = h
		}

		if r.rereadInto(ctx, r.side.idx, r.side.due) {
			clear(r.side.eraNext)
		}
	}
}

// isUnreachable reports whether hash's walk back found no held block at this tip.
func (r *Reader) isUnreachable(hash chainhash.Hash, tipID uint32) bool {
	r.unreachableMu.Lock()
	defer r.unreachableMu.Unlock()

	tip, ok := r.unreachable[hash]

	return ok && tip == tipID
}

func (r *Reader) markUnreachable(hash chainhash.Hash, tipID uint32) {
	r.unreachableMu.Lock()
	defer r.unreachableMu.Unlock()

	if r.unreachable == nil || len(r.unreachable) >= maxUnreachable {
		r.unreachable = map[chainhash.Hash]uint32{}
	}

	r.unreachable[hash] = tipID
}

// prepareFailed counts a failed load of a block's ancestry by reason and warns, at most once a
// minute per reason.
func (r *Reader) prepareFailed(reason, format string, args ...any) {
	prometheusLaneReaderPrepareFailures.WithLabelValues(reason).Inc()

	if r.warnAMinute(reason) {
		r.logger.Warnf(format, args...)
	}
}

// warnAMinute reports whether a warning under key may be logged: at most one a minute per key.
func (r *Reader) warnAMinute(key string) bool {
	r.unreachableMu.Lock()
	defer r.unreachableMu.Unlock()

	if r.prepareWarned == nil {
		r.prepareWarned = map[string]time.Time{}
	}

	if time.Since(r.prepareWarned[key]) < time.Minute {
		return false
	}

	r.prepareWarned[key] = time.Now()

	return true
}

func (r *Reader) publishMetrics() {
	s := r.Snapshot()
	if s == nil {
		return
	}

	st := s.Stats()
	prometheusLaneReaderIndexBytes.Set(float64(st.Bytes))
	prometheusLaneReaderIndexRows.Set(float64(st.Rows))
	prometheusLaneReaderIndexBlocks.Set(float64(st.Blocks))
	prometheusLaneReaderIndexListed.Set(float64(st.Listed))
	prometheusLaneReaderTipHeight.Set(float64(s.TipHeight()))
	prometheusLaneReaderAnchorHeight.Set(float64(s.AnchorHeight()))
	prometheusLaneReaderSpilledRows.Set(float64(st.Spilled))
	prometheusLaneReaderHoleBytes.Set(float64(st.HoleBytes))
}

// overflowStats is the process Reader's overflow stats, read when the metrics are scraped; zero with
// no Reader or no overflow.
func overflowStats() lane.OverflowStats {
	r := Current()
	if r == nil || r.over == nil {
		return lane.OverflowStats{}
	}

	return r.over.Stats()
}

// newIndex is an empty index under the Reader's budget.
func (r *Reader) newIndex() *lane.Index {
	idx := lane.NewIndex(r.foldDepth)
	if r.over != nil {
		idx = lane.NewIndexWithOverflow(r.foldDepth, r.over)
	}

	idx.SetEraHeights(r.eraHeights)

	return idx
}

// newOverflow is the Reader's overflow under budget, reading spilled rows with readSpilled (watch).
func (r *Reader) newOverflow(budget uint64, timeout time.Duration) *lane.Overflow {
	return r.watch(lane.NewOverflow(budget, r.readSpilled, timeout))
}

// watch counts each request over's full queue drops (overflow_dropped_requests_total), and logs and
// counts each row read back different from its entry (overflow_mismatched_rows_total).
func (r *Reader) watch(over *lane.Overflow) *lane.Overflow {
	over.OnDrop(prometheusLaneReaderOverflowDropped.Inc)
	over.OnMismatch(func(err error) {
		prometheusLaneReaderMismatches.Inc()
		r.logger.Errorf("[lanereader] a spilled row read back different from its entry, so it cannot be judged: %v", err)
	})

	return over
}

// readSpilled reads a block's rows for the hole data of a row its index spilled. The source is set
// before the follower builds the first index, so before any row can spill.
func (r *Reader) readSpilled(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	rows, err := r.source.LaneMapRows(ctx, blockID)
	if err != nil {
		prometheusLaneReaderOverflowReads.WithLabelValues("error").Inc()

		return nil, err
	}

	prometheusLaneReaderOverflowReads.WithLabelValues("ok").Inc()

	return rows, nil
}
