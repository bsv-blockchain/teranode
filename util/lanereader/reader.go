// Package lanereader keeps a process's index of the lane map current and answers the parent check
// from it beside today's answer, at utxostore_laneMigration shadow, Phase 1 of lanes.
//
// One Reader runs per process, started by the daemon at shadow and reached with Current; at off
// there is none, Current returns nil, and every method on a nil Reader does nothing, so a reader's
// hot path pays one nil check. Nothing acts on a lanes answer: each is compared with the answer
// today's mined lists give and the result is counted (teranode_lane_reader_answers_total) and, for
// the first disagreements of each kind, logged.
//
// The Reader loads the rows of the last two days of main-chain blocks at start, then follows the
// main chain: once a second it reads the best block, walks back along the chain until it meets a
// block it holds, loads the rows of every block on the way, one call per block by ID, and moves
// its index's tip. Rows enter the index only by ID, along the chain or, for a loaded block that has
// none and is not yet folded, on the follower's re-reads of it for about 8.5 minutes (readLateRows),
// so the rows of a block deleted before the index read its header, which name an ID no chain
// reaches, never enter. A block deleted between the header read and the row read, or after it was loaded,
// keeps its rows in use until the next tip move, and is then off the main chain (counted off_chain
// where a height names it) until the floors pass it; a rewind runs with the node stopped.
// A reorg moves the tip
// to the new chain; one deeper than the settle depth, past rows already folded into the floors,
// rebuilds the index. The follower reads the best block one second after each step finishes, so
// while it is idle it is about a second behind; during a load of many blocks or a rebuild, readers
// keep the previous snapshot until that step finishes. Block validation therefore loads a block's
// own ancestry the same way before it judges it (BlockParents and ShadowDuplicates).
package lanereader

import (
	"cmp"
	"context"
	"slices"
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
	// StartBlocks is how many main-chain blocks the index loads at start: two days. The rows of
	// those 100 or more deep fold straight into the floors.
	StartBlocks = 288

	// pollInterval is how often the follower reads the best block.
	pollInterval = time.Second

	// walkBatch is how many headers one step of a walk back along the chain reads, and maxWalk
	// how far back a walk goes looking for a block the index holds before it rebuilds instead,
	// checked between batches, so at most 1,024 headers (walkLimit).
	walkBatch = 64
	maxWalk   = 1_000

	// loadConcurrency bounds the row reads of one load.
	loadConcurrency = 8

	// retryAfter is how long the follower waits after a failed step.
	retryAfter = 5 * time.Second

	// maxUnreachable bounds the blocks remembered as having no held ancestor.
	maxUnreachable = 1_024

	// lateRowsReads is how many times the follower re-reads the rows of a loaded block that has
	// none and is not yet folded, and lateRowsFirstWait the wait before the first re-read, doubling
	// after each: 1, 2, 4 and on to 256 s, about 8.5 minutes in all. A block can get its rows after
	// it is stored: quick validation inserts them when another route stored the block first,
	// without rows, after its own unlock, which retries for up to 5 minutes, and with 10 s for the
	// insert. A read that fails is not counted. A block with rows is never re-read.
	lateRowsReads     = 9
	lateRowsFirstWait = time.Second

	// lateRowsBatch bounds the blocks one pass re-reads, all within one readTimeout, so a pass
	// holds the load token no longer than one read may take; the rest are read on later passes.
	lateRowsBatch = 8

	// minedWriteLimit is how long after a block is stored (its inserted_at) its rows' answers may
	// count mined_pending while its mined write is unfinished. Mainnet's took about 3 s for a block
	// of 26,000; past the limit the write may have failed, so its answers count lanes_only again,
	// as do a later re-mark's, such as after a reorg back to the block.
	minedWriteLimit = time.Minute
)

// readTimeout bounds each read of headers or rows, so a hung call cannot keep the load token,
// which block validation's loads wait for, taken for ever. A variable so a test can shorten it.
var readTimeout = 30 * time.Second

// Source is what the Reader reads: the blockchain client.
type Source interface {
	GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	GetBlockHeader(ctx context.Context, blockHash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	GetBlockHeaders(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
	LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error)
}

// Reader is one process's index of the lane map and the counts of its answers.
type Reader struct {
	logger      ulogger.Logger
	source      Source
	settleDepth uint32
	// startBlocks is how many main-chain blocks a build loads, and maxWalk how far a walk back
	// looks for a held block; StartBlocks and maxWalk outside tests.
	startBlocks uint64
	maxWalk     int
	walkBatch   uint64

	idx atomic.Pointer[lane.Index]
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
	// stops counting even if the follower cannot read again. now is the clock, a field so a test
	// can move it.
	minedPending atomic.Pointer[minedWait]
	now          func() time.Time

	// late holds the follower's re-reads of rowless blocks, by block ID; only the follower touches
	// it. awaiting is the set of those still to be re-read, which the answers read
	// (KindRowsPending).
	late     map[uint32]*lateRead
	awaiting atomic.Pointer[map[uint32]struct{}]
}

// lateRead is a rowless block the follower re-reads: how many re-reads it has had, and when the
// next is due.
type lateRead struct {
	reads int
	due   time.Time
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

	settleDepth := uint32(lane.DefaultSettleDepth)
	if tSettings.ChainCfgParams != nil && tSettings.ChainCfgParams.CoinbaseMaturity > 0 {
		settleDepth = uint32(tSettings.ChainCfgParams.CoinbaseMaturity)
	}

	r := newReader(logger, nil, settleDepth)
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
// returns it. It follows no chain. Tests of the readers in other packages use it to judge against an
// index they built; Start at off removes it.
func InstallIndex(logger ulogger.Logger, idx *lane.Index, settleDepth uint32) *Reader {
	r := newReader(logger, nil, settleDepth)
	r.idx.Store(idx)
	current.Store(r)

	return r
}

func newReader(logger ulogger.Logger, source Source, settleDepth uint32) *Reader {
	initMetrics()

	r := &Reader{logger: logger, source: source, settleDepth: settleDepth, startBlocks: StartBlocks, maxWalk: maxWalk, walkBatch: walkBatch, loading: make(chan struct{}, 1), now: time.Now}
	r.idx.Store(lane.NewIndex(settleDepth))

	return r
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

		r.readLateRows(ctx)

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
		if err = r.rebuild(ctx, best, "start"); err != nil {
			return tip, err
		}

		return best, nil
	}

	found, err := r.loadAncestry(ctx, best, 0)
	if err != nil {
		return tip, err
	}

	if !found {
		if err = r.rebuild(ctx, best, "gap"); err != nil {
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

		if err = r.rebuild(ctx, best, "deep_reorg"); err != nil {
			return tip, err
		}
	}

	r.publishMetrics()

	return best, nil
}

// readLateRows re-reads the rows of each loaded block the index holds none for and has not folded,
// when its next re-read is due (lateRowsReads), and gives the index any it finds. A block that gets
// rows is counted in teranode_lane_reader_late_rows_total. The blocks still to be re-read are
// published for the answers, which count rows_pending for them instead of no_rows.
func (r *Reader) readLateRows(ctx context.Context) {
	s := r.Snapshot()
	if s == nil {
		return
	}

	now := r.now()
	ids := s.AwaitingRows()
	late := make(map[uint32]*lateRead, len(ids))
	awaiting := make(map[uint32]struct{}, len(ids))

	var due []uint32

	for _, id := range ids {
		lr := r.late[id]
		if lr == nil {
			lr = &lateRead{due: now.Add(lateRowsFirstWait)}
		}

		late[id] = lr

		if lr.reads >= lateRowsReads {
			continue
		}

		awaiting[id] = struct{}{}

		if !now.Before(lr.due) {
			due = append(due, id)
		}
	}

	r.late = late

	sortDue(due, late)

	if len(due) > lateRowsBatch {
		due = due[:lateRowsBatch]
	}

	if len(due) > 0 && r.lockLoad(ctx) {
		r.fillLateRows(ctx, now, due, awaiting)
		r.unlockLoad()
	}

	r.awaiting.Store(&awaiting)
}

// sortDue orders due oldest due first, then by block ID, so blocks whose reads keep failing, which
// move back on each failure, do not hold the batch from the rest.
func sortDue(due []uint32, late map[uint32]*lateRead) {
	slices.SortFunc(due, func(a, b uint32) int {
		if c := late[a].due.Compare(late[b].due); c != 0 {
			return c
		}

		return cmp.Compare(a, b)
	})
}

// fillLateRows re-reads the rows of each block in due, all within one readTimeout, and gives the
// index those it finds, taking a block that got rows, or has had its last re-read, out of awaiting.
// A read that fails is not counted, and is tried again a second later, behind the blocks due before
// it. The caller holds the load token.
func (r *Reader) fillLateRows(ctx context.Context, now time.Time, due []uint32, awaiting map[uint32]struct{}) {
	idx := r.idx.Load()
	filled := false

	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()

	for _, id := range due {
		rows, err := r.source.LaneMapRows(readCtx, id)
		if err != nil {
			prometheusLaneReaderLoads.WithLabelValues("error").Inc()

			r.late[id].due = now.Add(lateRowsFirstWait)

			continue
		}

		prometheusLaneReaderLoads.WithLabelValues("ok").Inc()

		lr := r.late[id]
		lr.reads++
		lr.due = now.Add(lateRowsFirstWait << lr.reads)

		if lr.reads >= lateRowsReads {
			delete(awaiting, id)
		}

		got, err := idx.FillRows(id, rows)
		if err != nil {
			r.logger.Warnf("[lanereader] block %d's rows, read again after it was loaded without any, do not load: %v", id, err)

			continue
		}

		if got {
			filled = true

			delete(awaiting, id)
			delete(r.late, id)
			prometheusLaneReaderLateRows.Inc()
		}
	}

	if filled {
		idx.Publish()
	}
}

// noteMinedWrite records whether today's mined write of the best block has finished, reading its
// mined_set flag every poll: a block's rows commit with it, today's mined state lands seconds
// later, and a reorg or an invalidation can clear the flag again. A failed read, or a write still
// unfinished minedWriteLimit after the block was stored, leaves no block pending, so its answers
// count as they did.
func (r *Reader) noteMinedWrite(ctx context.Context, best chainhash.Hash) {
	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	_, meta, err := r.source.GetBlockHeader(readCtx, &best)

	cancel()

	if err == nil && meta == nil {
		err = errors.NewProcessingError("the blockchain service returned no metadata for block %s", best.String())
	}

	switch {
	case err != nil:
		r.minedPending.Store(nil)

		prometheusLaneReaderFollowErrors.Inc()

		if r.warnAMinute("mined_set") {
			r.logger.Warnf("[lanereader] reading best block %s's mined_set flag failed, so answers from its rows count lanes_only until a read succeeds: %v", best.String(), err)
		}
	case meta.MinedSet:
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

// rebuild replaces the index with one built from the startBlocks main-chain blocks ending at tip.
// The caller holds the load token.
func (r *Reader) rebuild(ctx context.Context, tip chainhash.Hash, reason string) error {
	start := time.Now()

	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	headers, metas, err := r.source.GetBlockHeaders(readCtx, &tip, r.startBlocks)

	cancel()

	if err != nil {
		return errors.NewServiceError("reading the last %d block headers", r.startBlocks, err)
	}

	idx := lane.NewIndex(r.settleDepth)

	if err = r.load(ctx, idx, headers, metas); err != nil {
		return err
	}

	if err = idx.SetTip(tip); err != nil {
		return err
	}

	r.idx.Store(idx)
	prometheusLaneReaderRebuilds.WithLabelValues(reason).Inc()
	r.publishMetrics()

	s := idx.Snapshot()
	r.logger.Infof("[lanereader] index built (%s) from %d blocks, heights %d to %d, in %s: %d rows, %d bytes", reason, len(headers), s.StartHeight(), s.TipHeight(), time.Since(start), s.Stats().Rows, s.Stats().Bytes)

	return nil
}

// errBehindIndex is loadAncestry's answer for a block below the lowest height the index holds:
// no ancestor of it is loaded, so walking back would read maxWalk headers for nothing.
var errBehindIndex = errors.NewProcessingError("block is below the lane index's start")

// loadAncestry loads into the index every block from hash back to the first one it holds. It
// reports false when it found none within maxWalk blocks, rounded up to whole batches of
// walkBatch (1,024 headers at the defaults), and errBehindIndex, after reading the first batch,
// when hash is below start. The caller holds the load token.
func (r *Reader) loadAncestry(ctx context.Context, hash chainhash.Hash, start uint32) (bool, error) {
	idx := r.idx.Load()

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

// load reads the rows of each block and adds the blocks to idx.
func (r *Reader) load(ctx context.Context, idx *lane.Index, headers []*model.BlockHeader, metas []*model.BlockHeaderMeta) error {
	rows := make([][]lane.MapRow, len(headers))

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(loadConcurrency)

	for i := range headers {
		g.Go(func() error {
			readCtx, cancel := context.WithTimeout(gCtx, readTimeout)
			got, err := r.source.LaneMapRows(readCtx, metas[i].ID)

			cancel()

			if err != nil {
				prometheusLaneReaderLoads.WithLabelValues("error").Inc()

				return errors.NewServiceError("reading the lane map rows of block %d", metas[i].ID, err)
			}

			prometheusLaneReaderLoads.WithLabelValues("ok").Inc()

			rows[i] = got

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	for i, h := range headers {
		b := lane.IndexBlock{ID: metas[i].ID, Height: metas[i].Height, Hash: *h.Hash(), TxCount: metas[i].TxCount}
		if h.HashPrevBlock != nil {
			b.Parent = *h.HashPrevBlock
		}

		if err := idx.AddBlock(b, rows[i]); err != nil {
			return err
		}
	}

	return nil
}

// prepare loads the ancestry of block hash, which must be stored, into the index and returns the
// view of the chain ending at it, so block validation judges a block against rows its parent's
// chain holds even before the follower has moved. Block validation calls it through BlockParents
// and ShadowDuplicates. With no view it says which kind to count for the answers that needed it:
// not_loaded for a block below the index's start or with no held ancestor, not_ready otherwise.
func (r *Reader) prepare(ctx context.Context, hash chainhash.Hash) (*lane.ChainView, string) {
	if r == nil {
		return nil, KindNotReady
	}

	s := r.Snapshot()
	if s == nil {
		return nil, KindNotReady
	}

	if v, ok := s.ViewFrom(hash); ok {
		return v, ""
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
		return v, ""
	}

	// Another check of the same block may have walked and found nothing while this waited.
	if r.isUnreachable(hash, s.TipID()) {
		return nil, KindNotLoaded
	}

	found, err := r.loadAncestry(ctx, hash, s.StartHeight())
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

	idx := r.idx.Load()
	idx.Publish()
	r.publishMetrics()

	if v, ok := idx.Snapshot().ViewFrom(hash); ok {
		return v, ""
	}

	return nil, KindNotReady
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
}
