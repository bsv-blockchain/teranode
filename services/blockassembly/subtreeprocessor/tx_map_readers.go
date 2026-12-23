package subtreeprocessor

import (
	"sync"
	"sync/atomic"

	"github.com/bsv-blockchain/teranode/errors"
)

// txMapReaders counts the store requests that have yet to read a tx map, so that a map the processor
// has finished with is emptied or closed when the last of them is done, or sooner when the processor
// needs it again. The count is kept per generation, which is the content of the map between two
// empties: every Clear and Close ends the generation, and a release that comes after does nothing.
type txMapReaders struct {
	// op is held through every Clear, Close and deferred empty, so that the processor and a storage
	// worker never empty or close the map at the same time.
	op sync.Mutex

	// mu guards current, and the fields of the generations and holds. It is never held while entries
	// are emptied: a DiskTxMap waits there for reads in progress.
	mu      sync.Mutex
	current *txMapGeneration // nil until the first hold or mark after an empty
}

type txMapGeneration struct {
	holds int
	empty func(later bool) // left by emptyWhenUnused for the last release
	gone  atomic.Bool      // set before any entry of this generation disappears
}

// txMapHold is one store request's claim on a generation. A nil hold claims nothing.
type txMapHold struct {
	readers    *txMapReaders
	generation *txMapGeneration
	released   bool
	overtaken  bool // the generation was gone when the hold was released
}

func (r *txMapReaders) hold() *txMapHold {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.holdLocked(r.currentLocked())
}

// currentLocked is the current generation, made if there is none, for a caller that holds mu.
func (r *txMapReaders) currentLocked() *txMapGeneration {
	if r.current == nil {
		r.current = &txMapGeneration{}
	}

	return r.current
}

// holdLocked claims g, for a caller that holds mu. If g is gone the hold reports it, and releasing
// it does nothing.
func (r *txMapReaders) holdLocked(g *txMapGeneration) *txMapHold {
	if g.gone.Load() {
		return &txMapHold{readers: r, generation: g, released: true, overtaken: true}
	}

	g.holds++

	return &txMapHold{readers: r, generation: g}
}

// txMapMark names the generation a map was at, so that a request made later can claim that one. It
// claims nothing itself. A nil mark names nothing.
type txMapMark struct {
	readers    *txMapReaders
	generation *txMapGeneration
}

func (r *txMapReaders) mark() *txMapMark {
	r.mu.Lock()
	defer r.mu.Unlock()

	return &txMapMark{readers: r, generation: r.currentLocked()}
}

// hold claims the marked generation.
func (k *txMapMark) hold() *txMapHold {
	if k == nil {
		return nil
	}

	k.readers.mu.Lock()
	defer k.readers.mu.Unlock()

	return k.readers.holdLocked(k.generation)
}

// release gives the claim back, once, from any goroutine. The last release of a generation that was
// left to be emptied empties it, on the calling goroutine.
func (h *txMapHold) release() {
	if h == nil {
		return
	}

	r := h.readers

	r.mu.Lock()

	if h.released {
		r.mu.Unlock()
		return
	}

	h.released = true

	g := h.generation
	if g.gone.Load() {
		h.overtaken = true
		r.mu.Unlock()

		return
	}

	g.holds--
	last := g.holds == 0 && g.empty != nil
	r.mu.Unlock()

	if last {
		r.emptyReleased(g)
	}
}

// gone reports whether the generation was emptied, or was being emptied, while the hold was on it.
func (h *txMapHold) gone() bool {
	if h == nil {
		return false
	}

	h.readers.mu.Lock()
	defer h.readers.mu.Unlock()

	if h.released {
		return h.overtaken
	}

	return h.generation.gone.Load()
}

// emptyReleased runs the empty left on g, unless g has ended, or has a new holder, since the release
// that asked for it.
func (r *txMapReaders) emptyReleased(g *txMapGeneration) {
	r.op.Lock()
	defer r.op.Unlock()

	r.mu.Lock()

	var empty func(later bool)

	if r.current == g && g.holds == 0 {
		empty, g.empty = g.empty, nil
	}

	r.mu.Unlock()

	if empty != nil {
		empty(true)
	}
}

// emptyWhenUnused runs empty now, with later false, when nothing holds the map, and reports true.
// Otherwise the last release runs it, with later true. empty runs with op held, so it must use the
// map's locked methods.
func (r *txMapReaders) emptyWhenUnused(empty func(later bool)) bool {
	r.op.Lock()
	defer r.op.Unlock()

	r.mu.Lock()

	if g := r.current; g != nil && g.holds > 0 {
		g.empty = empty
		r.mu.Unlock()

		return false
	}

	r.mu.Unlock()
	empty(false)

	return true
}

// cancelEmpty drops an empty that is waiting for its last release, and leaves the entries. One that
// is already running is waited for.
func (r *txMapReaders) cancelEmpty() {
	r.op.Lock()
	defer r.op.Unlock()

	r.mu.Lock()
	defer r.mu.Unlock()

	if g := r.current; g != nil {
		g.empty = nil
	}
}

// end ends the generation without emptying anything, which drops a waiting empty.
func (r *txMapReaders) end() {
	r.op.Lock()
	defer r.op.Unlock()

	r.endLocked()
}

// endLocked is end for a caller that holds op. A Clear or Close calls it before the first entry
// goes, so that a reader which misses an entry finds the generation gone.
func (r *txMapReaders) endLocked() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if g := r.current; g != nil {
		g.gone.Store(true)
		g.empty = nil
		r.current = nil
	}
}

// countedTxMap is a tx map that counts the store requests reading it.
type countedTxMap interface {
	hold() *txMapHold
	mark() *txMapMark
}

func (s *SplitTxInpointsMap) hold() *txMapHold { return s.readers.hold() }

func (s *SplitTxInpointsMap) mark() *txMapMark { return s.readers.mark() }

func (m *DiskTxMap) hold() *txMapHold { return m.readers.hold() }

func (m *DiskTxMap) mark() *txMapMark { return m.readers.mark() }

// holdParentTxMap claims m for a store request that carries it, so that m keeps its entries until
// the request has read them or the processor needs m again. With subtree meta off nothing reads the
// map, and nothing is claimed.
func (stp *SubtreeProcessor) holdParentTxMap(m TxInpointsMap) *txMapHold {
	if !stp.settings.BlockAssembly.StoreTxInpointsForSubtreeMeta {
		return nil
	}

	if counted, ok := m.(countedTxMap); ok {
		return counted.hold()
	}

	return nil
}

// emptyDiskTxMapWhenUnused empties the retired half of the disk tx map once no store request holds
// it. Run at once, a failure stays on the map for the caller to drain, as for any Clear. Run later,
// on a storage worker, it is logged here, so that no processor operation takes it for its own.
func (stp *SubtreeProcessor) emptyDiskTxMapWhenUnused(m *DiskTxMap) {
	m.readers.emptyWhenUnused(func(later bool) {
		rotateErr := m.rotateLocked()
		if !later {
			m.recordErr(rotateErr)
		}

		stp.reportDiskTxMapCloseWarn(m, "clearCurrentTxMapShadow_clear")

		if remaining := m.Length(); remaining != 0 {
			stp.logger.Warnf("[clearCurrentTxMapShadow] retired disk tx map half still holds %d entries after clear, the next block reset will retry and fail the block if it cannot empty it", remaining)
		}

		if !later {
			return
		}

		mapErr := m.TakeErr()

		switch {
		case rotateErr == nil:
		case mapErr == nil:
			mapErr = rotateErr
		default:
			mapErr = errors.Join(rotateErr, mapErr)
		}

		if mapErr != nil {
			stp.logDiskTxMapErr("clearCurrentTxMapShadow_deferred", mapErr)
		}
	})
}

// reclaimTxMapShadow takes the inactive half of the double buffer back at once: the store requests
// that still hold it are superseded, and it is emptied. It waits for no store.
func (stp *SubtreeProcessor) reclaimTxMapShadow(where string) {
	if stp.diskTxMap != nil {
		if stp.diskTxMapShadow.Length() == 0 {
			stp.diskTxMapShadow.readers.end()
			return
		}

		stp.diskTxMapShadow.Clear()
		stp.reportDiskTxMapCloseWarn(stp.diskTxMapShadow, where)

		return
	}

	if stp.currentTxMapShadow.Length() == 0 {
		stp.currentTxMapShadow.readers.end()
		return
	}

	stp.currentTxMapShadow.Clear()
}
