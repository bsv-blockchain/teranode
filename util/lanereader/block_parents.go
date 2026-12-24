package lanereader

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// prepareTimeout bounds how long loading a block's ancestry for its parent check may take,
// waiting for another load included. At shadow the load runs beside the block's validation; at
// lanes the parent and duplicate checks wait for it. A variable so a test can shorten it.
var prepareTimeout = 10 * time.Second

// maxPendingParents bounds the parents a block's check holds while its ancestry loads; past it
// they are counted not_ready.
const maxPendingParents = 100_000

// BlockParents is the lanes shadow of one block's parent check (model.LaneParentObserver): told of
// each parent record the check reads, it answers the same question from the index, on the chain
// ending at the block's parent, and counts the comparison under ReaderBlockParent. The chain's
// rows load in the background; parents told of before they are in are held, up to
// maxPendingParents, and answered once they are.
type BlockParents struct {
	r *Reader

	// loaded is set once the chain's load has ended; after that a parent is answered without the
	// mutex, which guards only pending.
	loaded  atomic.Pointer[loadedChain]
	mu      sync.Mutex
	pending []pendingParent
}

// loadedChain is how a block's chain load ended: its view, or nil and the kind to count instead.
type loadedChain struct {
	view   *lane.ChainView
	noView string
}

type pendingParent struct {
	hash     chainhash.Hash
	pos      uint64
	blockIDs []uint32
}

// BlockParents starts the shadow of the parent check of a block whose parent is parent. On a nil
// Reader it returns nil, whose ObserveParent does nothing.
func (r *Reader) BlockParents(ctx context.Context, parent chainhash.Hash) *BlockParents {
	if r == nil {
		return nil
	}

	b := &BlockParents{r: r}

	go func() {
		prepareCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), prepareTimeout)
		defer cancel()

		view, noView := r.prepare(prepareCtx, parent)

		b.mu.Lock()
		b.loaded.Store(&loadedChain{view: view, noView: noView})
		pending := b.pending
		b.pending = nil
		b.mu.Unlock()

		for _, p := range pending {
			r.compareBlocks(ReaderBlockParent, view, noView, p.hash, p.pos, p.blockIDs)
		}
	}()

	return b
}

// ObserveParent answers one parent, or holds it until the chain's rows are in. A coinbase parent
// outside the coinbase lane is counted at once, with no lookup (KindCoinbase); one in the coinbase
// lane is answered like any other. On a nil BlockParents it does nothing.
func (b *BlockParents) ObserveParent(parentHash chainhash.Hash, lanePosition uint64, blockIDs []uint32, coinbase bool) {
	if b == nil {
		return
	}

	if UnjudgedCoinbase(coinbase, lanePosition) {
		b.r.CountCoinbase(ReaderBlockParent)

		return
	}

	if l := b.loaded.Load(); l != nil {
		b.r.compareBlocks(ReaderBlockParent, l.view, l.noView, parentHash, lanePosition, blockIDs)

		return
	}

	b.mu.Lock()

	if l := b.loaded.Load(); l != nil {
		b.mu.Unlock()
		b.r.compareBlocks(ReaderBlockParent, l.view, l.noView, parentHash, lanePosition, blockIDs)

		return
	}

	if len(b.pending) >= maxPendingParents {
		b.mu.Unlock()
		count(ReaderBlockParent, KindNotReady, lane.ViaNone)

		return
	}

	b.pending = append(b.pending, pendingParent{hash: parentHash, pos: lanePosition, blockIDs: append([]uint32(nil), blockIDs...)})
	b.mu.Unlock()
}

// ParentJudge answers block validation's parent check at utxostore_laneMigration lanes
// (model.LaneParentJudge), for a block whose parent is parent. Unlike the shadow it acts on its
// answer, so its first parent loads the chain, waiting up to prepareTimeout (lanesView); a block
// whose parents are all in the block loads nothing. It counts nothing. On a nil Reader every parent
// is not_ready, except a coinbase outside the coinbase lane, which goes back to its record.
func (r *Reader) ParentJudge(ctx context.Context, parent chainhash.Hash) *ParentJudge {
	return &ParentJudge{r: r, ctx: ctx, parent: parent}
}

// ParentJudge is one block's parent check at lanes. Once loaded it holds the chain ending at the
// block's parent, or nil and the kind that says why it did not load, and how many of its blocks
// hold no rows.
type ParentJudge struct {
	r      *Reader
	ctx    context.Context
	parent chainhash.Hash

	once    sync.Once
	loaded  atomic.Bool
	view    *lane.ChainView
	noView  string
	rowless int
}

// LoadFailed reports whether the judge tried to load its chain's view and could not. It never loads.
// The failure is kept for the judge's life, so a caller that shares a judge replaces a failed one to
// try the load again.
func (j *ParentJudge) LoadFailed() bool {
	return j.loaded.Load() && j.view == nil
}

// Unjudgeable loads the chain and names why the judge can answer "not mined" for no position on it:
// the chain did not load, the floors do not hold on it, or a block of it holds no rows. It is empty
// when none of those holds; a single position can still be unjudged (Place).
func (j *ParentJudge) Unjudgeable() string {
	j.load()

	switch {
	case j.view == nil:
		return j.noView
	case !j.view.FloorValid():
		return KindNotLoaded
	case j.rowless > 0:
		return KindNoRows
	}

	return ""
}

// Parent is the block hash whose chain the judge holds.
func (j *ParentJudge) Parent() chainhash.Hash { return j.parent }

// Place answers where the chain ending at the parent mined lane position pos, as PlaceOnChain does,
// on the view the judge loads once: a caller placing many positions on one chain, such as subtree
// validation's already-mined checks, loads it and counts its blocks without rows once.
func (j *ParentJudge) Place(pos uint64) Placement {
	j.load()

	if j.view == nil {
		return Placement{Unjudged: j.noView}
	}

	p := j.r.place(j.view, pos)
	p.Rowless = !p.Mined && p.Unjudged == "" && j.rowless > 0

	return p
}

// PlaceWait is Place for a caller that may wait, such as a one-shot command: while pos needs a
// spilled row the lookup queued (ViaUnread), it waits for the queued reads and asks again, at most
// three times, and stops early when ctx ends. A row that landed since the first answer is asked
// about once more, without a wait.
func (j *ParentJudge) PlaceWait(ctx context.Context, pos uint64) Placement {
	p := j.Place(pos)

	for i := 0; i < 3 && p.Unjudged != "" && j.view != nil && j.r.over != nil; i++ {
		unread := j.view.Lookup(pos).Via == lane.ViaUnread
		if unread && j.r.over.Wait(ctx) != nil {
			break
		}

		p = j.Place(pos)

		if !unread {
			break
		}
	}

	return p
}

func (j *ParentJudge) load() {
	j.once.Do(func() {
		defer j.loaded.Store(true)

		if j.r == nil {
			j.noView = KindNotReady

			return
		}

		j.view, j.noView, j.rowless = j.r.lanesView(j.ctx, j.parent)
	})
}

// JudgeParent answers whether a block of the chain took the parent's lane position. Mined needs a
// row of the chain or its floor. "Not mined" is given only when nothing the chain holds could hide
// the position: not on a chain the floors do not hold on (a disconnected one, or one that joins the
// main chain below the anchor), nor for a position below everything the index saw of its lane, nor
// while a block of the chain holds no rows. Any of those, a position not valid, and a
// spilled row not in memory, leave it unjudged. A coinbase outside the coinbase lane goes back to its
// record (ByRecord): no mined step lists it.
func (j *ParentJudge) JudgeParent(_ chainhash.Hash, pos uint64, coinbase bool) model.LaneParentVerdict {
	if UnjudgedCoinbase(coinbase, pos) {
		return model.LaneParentVerdict{ByRecord: true}
	}

	j.load()

	if j.view == nil {
		return model.LaneParentVerdict{Unjudged: j.noView}
	}

	if !lane.Valid(pos) {
		return model.LaneParentVerdict{Unjudged: KindNoPosition}
	}

	a := j.r.lookup(j.view, pos)

	switch {
	case a.Via == lane.ViaUnread:
		return model.LaneParentVerdict{Unjudged: KindNotLoaded}
	case a.Mined:
		return model.LaneParentVerdict{Mined: true}
	case !j.view.FloorValid() || j.view.Snapshot().BeforeStart(pos):
		return model.LaneParentVerdict{Unjudged: KindNotLoaded}
	case j.rowless > 0:
		return model.LaneParentVerdict{Unjudged: KindNoRows}
	}

	id, ok, judged := j.view.OffChainTaker(pos)

	switch {
	case ok:
		return model.LaneParentVerdict{OffChain: true, OffChainBlockID: id}
	case !judged:
		return model.LaneParentVerdict{Unjudged: KindNotLoaded}
	default:
		return model.LaneParentVerdict{}
	}
}
