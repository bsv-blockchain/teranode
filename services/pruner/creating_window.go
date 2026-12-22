package pruner

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"slices"
	"strings"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
)

// THE CREATING SWEEP AT LANES. At utxostore_laneMigration=lanes Aerospike keeps unminedSince only on
// half-written records, besides records an older build wrote, which wrote it on every record, about 0.8
// million a day on mainnet, and nothing clears theirs. The sweep's query over the whole range
// [1, tip-minAge) would read all of those to find a few creating ones. At lanes the sweep reads three
// things instead, all on its own read side: no index, bin or write is added to the transaction path.
//
//   - The window: the heights since the last pass's top, less pruner_creatingTxSweepWindowMargin, up to
//     tip-minAge. Take a pass at 981,440 whose last pass topped at 981,437 (exclusive): it reads
//     981,434 to 981,437. A skipped notification stretch is read once by the next pass, and a reorg
//     reaches back to the height the chains forked at. The window has no page limit.
//   - The list: every creating record the window or the band found, kept in memory by hash. A pass
//     takes what it found first, then listed records in turn, up to pruner_creatingTxSweepMaxPerPass,
//     keeping at least half the pass for listed records while any wait. It reads the listed ones it
//     takes by key, and drops those gone or no longer creating. A hold keeps
//     the creating state, so it stays listed until it expires and the sweep deletes it.
//   - The band: a slice of the heights between the band's start and the window, walked upward and
//     wrapping. A cycle walks up to where the window's lower edge stood when the cycle began. Its slice
//     is that range over pruner_creatingTxSweepBandCycleBlocks, rounded up, but never more than
//     pruner_creatingTxSweepBandMaxHeights heights. Up to 144 x 18 = 2,592 heights at the defaults, a
//     cycle takes at most 144 slice passes; past that the slice stays at 18 and a cycle takes range/18
//     slice passes, growing with the range.
//     The start is the lowest window lower edge read at lanes, recorded once in the blockchain
//     service's state store, so it survives a restart. Each cycle, and the first band read after a
//     start, also reads once the heights below both the start and the window: records from before
//     lanes, those a reorg window found there, and those of blocks validated below it.
//
// A start loses the window's top and the list. The first pass's window then reads at most
// pruner_creatingTxSweepStartLookBack heights below its top. It reaches back that many heights below the
// window top of the lowest block the pruner was told of since the start, whether or not a pass ran for
// it. When that reach lies above the band's recorded start and below the window, the band's first
// cycle after the start begins there, so it reads what the window left out first, and anything older
// by the end of the next cycle; otherwise the first cycle walks up from the start as usual.
// Off and shadow keep today's query: there the mined write clears unminedSince, so the range holds
// only the unmined pool.

// creatingSweepBandStartKey names the state entry that records the band's start height.
const creatingSweepBandStartKey = "PrunerCreatingSweepBandStart"

// Defaults of the lanes window settings whose 0 means "use the default".
const (
	defaultCreatingStartLookBack  = 36
	defaultCreatingListLimit      = 200000
	defaultCreatingBandCycle      = 144
	defaultCreatingBandMaxHeights = 18

	// creatingForkSearchDepth bounds how far back a reorg's fork is looked for. A deeper fork reaches
	// back that far, and the band finds the rest.
	creatingForkSearchDepth = 1000

	// creatingListReadBatch bounds one batch read of listed records, below Aerospike's default
	// batch-max-requests of 5,000.
	creatingListReadBatch = 1000
)

// creatingWindow is the sweep's state at lanes. The sweep runs on the pruner processor's goroutine
// only, so it needs no lock.
type creatingWindow struct {
	// started says a pass has run since the start; nextFrom is the lower edge of the next window.
	started  bool
	nextFrom uint32

	// tipHeight and tipHash name the main-chain block at the last pass's height, to see a reorg.
	tipHeight uint32
	tipHash   chainhash.Hash

	list map[chainhash.Hash]uint64 // hash -> turn; lower turns are taken first
	turn uint64
	// freshAfter is the last fresh hash taken, so rotation survives a change in query order.
	freshAfter    chainhash.Hash
	hasFreshAfter bool

	bandStart     uint32 // 0 until read or recorded
	bandNext      uint32
	bandEnd       uint32 // the top of this cycle: the window's lower edge when the cycle began
	bandFloorRead bool   // the heights below bandStart were read this cycle
	bandAnchor    uint32 // the lowest window lower edge read while bandStart is 0; the start to record
	bandResume    uint32 // the first pass's reach: the first cycle begins there if above bandStart and below the window

	passes uint64 // passes that read listed records, to share an odd cap's last slot
}

// lanesCreatingWindow reports whether the sweep reads the window, the list and the band.
func (s *Server) lanesCreatingWindow() bool {
	return s.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes
}

// staleCreatingTxs returns the hashes of the creating records this pass heals, at most maxPerPass.
// At off and shadow it is today's query over [1, blockHeight-minAge).
func (s *Server) staleCreatingTxs(ctx context.Context, blockHeight, minAge uint32, maxPerPass int) ([]chainhash.Hash, error) {
	if !s.lanesCreatingWindow() {
		return s.utxoStore.QueryStaleCreatingTxs(ctx, blockHeight-minAge, maxPerPass)
	}

	return s.lanesCreatingTxs(ctx, blockHeight, blockHeight-minAge, maxPerPass), nil
}

// lanesCreatingTxs reads the window and the band, lists what they found, and returns the records the
// pass heals: those found first, then listed ones in turn. A failed read is logged and the pass heals
// what it has; a window that failed is read again from the same edge by the next pass.
func (s *Server) lanesCreatingTxs(ctx context.Context, blockHeight, top uint32, maxPerPass int) []chainhash.Hash {
	w := &s.creatingWin
	p := s.settings.Pruner

	if w.list == nil {
		w.list = make(map[chainhash.Hash]uint64)
	}

	from := w.nextFrom
	reach := from

	if !w.started {
		lookBack := p.CreatingTxSweepStartLookBack
		if lookBack == 0 {
			lookBack = defaultCreatingStartLookBack
		}

		// The first pass reaches back from the lowest block this process was told of, though the
		// pruner skipped or replaced it, so a record filed while no pass ran is read once. Its window
		// reads at most lookBack heights below the top and the band walks the rest of the reach, so a
		// pass after a long catch-up never reads one wide range.
		firstTop := top
		if low := s.lowestNotified.Load(); low != 0 {
			firstTop = min(top, saturatingSub(low, blockHeight-top))
		}

		reach = max(saturatingSub(firstTop, lookBack), 1)
		from = max(reach, saturatingSub(top, lookBack))
		w.bandResume = reach
	}

	if fork, reorged := s.creatingReorgFork(ctx, blockHeight); reorged && fork < from {
		s.logger.Infof("[pruner][creating-sweep][%d] the chain forked at %d since the last pass, the window reaches back to it", blockHeight, fork)
		from = fork
	}

	from = max(from, 1)

	var (
		found      []utxo.CreatingTx
		windowRead bool
	)

	if from < top {
		window, err := s.utxoStore.QueryCreatingTxsInRange(ctx, from, top)
		if err != nil {
			s.logger.Errorf("[pruner][creating-sweep][%d] reading the window [%d, %d) failed, the next pass reads it again: %v", blockHeight, from, top, err)
		} else {
			found, windowRead = window, true
		}
	} else {
		windowRead = true
	}

	windowCount := len(found)

	// Until the band's start is recorded, it is the lowest edge any window read or the first pass
	// reached, so a failed record never leaves a record below the start a later pass records.
	if edge := min(from, reach); w.bandStart == 0 && (w.bandAnchor == 0 || edge < w.bandAnchor) {
		w.bandAnchor = edge
	}

	found = append(found, s.readCreatingBand(ctx, blockHeight, min(from, top))...)

	fresh, unlistedFloor := s.listCreating(found, windowCount)

	w.started = true
	if windowRead {
		w.nextFrom = saturatingSub(top, p.CreatingTxSweepWindowMargin)
		if unlistedFloor != 0 && unlistedFloor < w.nextFrom {
			w.nextFrom = unlistedFloor
		}
	} else {
		w.nextFrom = from
	}

	taken := s.takeListed(ctx, blockHeight, fresh, maxPerPass)

	prunerCreatingSweepListed.Set(float64(len(w.list)))

	s.logger.Debugf("[pruner][creating-sweep][%d] window [%d, %d) found %d, band found %d, %d listed, taking %d", blockHeight, from, top, windowCount, len(found)-windowCount, len(w.list), len(taken))

	return taken
}

// listCreating puts the records found on the list and returns those not listed before, in the order
// found. A window record that does not fit the list is still returned, so the pass may heal it, and
// unlistedFloor is the lowest height of such a record, so the next window starts no higher. The first
// windowCount records of found came from the window; a band record that does not fit is found again
// by a later cycle.
func (s *Server) listCreating(found []utxo.CreatingTx, windowCount int) (fresh []chainhash.Hash, unlistedFloor uint32) {
	w := &s.creatingWin

	limit := int(s.settings.Pruner.CreatingTxSweepListLimit)
	if limit == 0 {
		limit = defaultCreatingListLimit
	}

	seen := make(map[chainhash.Hash]struct{}, len(found))

	for i, rec := range found {
		if _, dup := seen[rec.Hash]; dup {
			continue
		}

		seen[rec.Hash] = struct{}{}

		if _, listed := w.list[rec.Hash]; listed {
			continue
		}

		fresh = append(fresh, rec.Hash)

		if len(w.list) >= limit {
			if i < windowCount && rec.UnminedSince != 0 && (unlistedFloor == 0 || rec.UnminedSince < unlistedFloor) {
				unlistedFloor = rec.UnminedSince
			}

			continue
		}

		w.list[rec.Hash] = w.turn
		w.turn++
	}

	if unlistedFloor != 0 {
		s.logger.Warnf("[pruner][creating-sweep] the list holds %d records, its limit, so a record the window found from height %d on is not listed and the next window reads it again", limit, unlistedFloor)
	}

	return fresh, unlistedFloor
}

// turnOf is a listed record and its place in the turn order.
type turnOf struct {
	hash chainhash.Hash
	turn uint64
}

// takeListed returns what the pass heals, up to maxPerPass: fresh records in turn, then listed records
// in turn order. While records wait on the list, the fresh ones take at most half the pass, so the list
// keeps moving when the window finds more than the pass heals. It reads each listed record it takes by
// key and drops it from the list when it is gone or no longer creating; a record whose read failed is
// taken and kept. Every listed record taken goes to the back of the turn order, so a record that stays
// stuck does not hold back the others.
func (s *Server) takeListed(ctx context.Context, blockHeight uint32, fresh []chainhash.Hash, maxPerPass int) []chainhash.Hash {
	w := &s.creatingWin

	freshSet := make(map[chainhash.Hash]struct{}, len(fresh))
	for _, h := range fresh {
		freshSet[h] = struct{}{}
	}

	queue := make([]turnOf, 0, len(w.list))

	for h, t := range w.list {
		if _, isFresh := freshSet[h]; !isFresh {
			queue = append(queue, turnOf{hash: h, turn: t})
		}
	}

	slices.SortFunc(queue, func(a, b turnOf) int { return cmp.Compare(a.turn, b.turn) })

	// An odd cap's last slot goes to the listed records on every other pass, so a cap of 1 alternates.
	w.passes++
	reserved := min(len(queue), (maxPerPass+int(w.passes%2))/2) //nolint:gosec // passes%2 is 0 or 1

	freshSlots := min(len(fresh), maxPerPass-reserved)
	out := make([]chainhash.Hash, 0, freshSlots)
	if freshSlots > 0 {
		slices.SortFunc(fresh, func(a, b chainhash.Hash) int { return bytes.Compare(a[:], b[:]) })
		from := 0
		if w.hasFreshAfter {
			from = slices.IndexFunc(fresh, func(h chainhash.Hash) bool { return bytes.Compare(h[:], w.freshAfter[:]) > 0 })
			if from < 0 {
				from = 0
			}
		}
		for i := 0; i < freshSlots; i++ {
			out = append(out, fresh[(from+i)%len(fresh)])
		}
		w.freshAfter, w.hasFreshAfter = out[len(out)-1], true
	}

	queue = queue[:min(len(queue), maxPerPass-len(out))]

	for chunk := range slices.Chunk(queue, creatingListReadBatch) {
		out = append(out, s.readListed(ctx, blockHeight, chunk)...)
	}

	return out
}

// readListed reads one batch of listed records by key, drops those gone or no longer creating, moves the
// rest to the back of the turn order and returns them.
func (s *Server) readListed(ctx context.Context, blockHeight uint32, chunk []turnOf) []chainhash.Hash {
	w := &s.creatingWin

	reads := make([]*utxo.UnresolvedMetaData, len(chunk))
	for i, q := range chunk {
		reads[i] = &utxo.UnresolvedMetaData{Hash: q.hash, Idx: i, Fields: []fields.FieldName{fields.Creating}}
	}

	batchErr := s.utxoStore.BatchDecorate(ctx, reads, fields.Creating)
	if batchErr != nil {
		s.logger.Warnf("[pruner][creating-sweep][%d] reading %d listed records failed, they are taken as they are: %v", blockHeight, len(reads), batchErr)
	}

	out := make([]chainhash.Hash, 0, len(reads))

	for _, r := range reads {
		if batchErr == nil {
			switch {
			case r.Err != nil && errors.Is(r.Err, errors.ErrTxNotFound):
				delete(w.list, r.Hash)
				continue
			case r.Err == nil && r.Data != nil && !r.Data.Creating && !r.Data.Hold:
				delete(w.list, r.Hash)
				continue
			}
		}

		w.list[r.Hash] = w.turn
		w.turn++

		out = append(out, r.Hash)
	}

	return out
}

// readCreatingBand reads the band's slice below the window's lower edge below, and moves the band on.
// When a cycle starts, it first reads the heights below both the band's start and below, if there are
// any: that range holds the records still unmined when the node switched to lanes (lanes leaves
// unminedSince set), those a reorg window found there, and those of blocks validated below the start.
// It is small only on a node that started at lanes.
func (s *Server) readCreatingBand(ctx context.Context, blockHeight, below uint32) []utxo.CreatingTx {
	w := &s.creatingWin

	start, ok := s.creatingBandStart(ctx, blockHeight, w.bandAnchor)
	if !ok {
		return nil
	}

	// A cycle walks from the start up to where the window's lower edge stood when the cycle began, so
	// it ends however fast the window moves; heights the window passed since are in the next cycle.
	if w.bandNext < start || w.bandNext >= w.bandEnd {
		w.bandNext, w.bandEnd, w.bandFloorRead = start, below, false

		// The first cycle after a start begins at the first pass's reach when the capped first window
		// left heights out above the start, so they are read first, not at the end of a cycle.
		if w.bandResume > start && w.bandResume < below {
			w.bandNext = w.bandResume
		}

		w.bandResume = 0
	}

	if !w.bandFloorRead {
		if floorTop := min(start, below); floorTop > 1 {
			floor, err := s.utxoStore.QueryCreatingTxsInRange(ctx, 1, floorTop)
			if err != nil {
				s.logger.Errorf("[pruner][creating-sweep][%d] reading below the band's start [1, %d) failed, the next pass reads it again: %v", blockHeight, floorTop, err)

				return nil
			}

			w.bandFloorRead = true

			return floor
		}

		w.bandFloorRead = true
	}

	if start >= w.bandEnd {
		return nil
	}

	cycle := s.settings.Pruner.CreatingTxSweepBandCycleBlocks
	if cycle == 0 {
		cycle = defaultCreatingBandCycle
	}

	maxHeights := s.settings.Pruner.CreatingTxSweepBandMaxHeights
	if maxHeights == 0 {
		maxHeights = defaultCreatingBandMaxHeights
	}

	span := uint64(w.bandEnd - start)
	slice := uint32(min(max((span+uint64(cycle)-1)/uint64(cycle), 1), uint64(maxHeights))) //nolint:gosec // at most maxHeights

	end := w.bandNext + min(slice, w.bandEnd-w.bandNext)

	band, err := s.utxoStore.QueryCreatingTxsInRange(ctx, w.bandNext, end)
	if err != nil {
		s.logger.Errorf("[pruner][creating-sweep][%d] reading the band [%d, %d) failed, the next pass reads it again: %v", blockHeight, w.bandNext, end, err)

		return nil
	}

	w.bandNext = end

	return band
}

// creatingBandStart returns the band's start height: the first window lower edge at lanes, recorded
// once in the blockchain service's state store. It reads the record once per process and writes it
// when there is none, with firstFrom, the lowest window lower edge this process has read. A read or
// write that fails leaves the band out of this pass. With no blockchain client it keeps the height in
// memory only.
func (s *Server) creatingBandStart(ctx context.Context, blockHeight, firstFrom uint32) (uint32, bool) {
	w := &s.creatingWin
	if w.bandStart != 0 {
		return w.bandStart, true
	}

	firstFrom = max(firstFrom, 1)

	if s.blockchainClient == nil {
		w.bandStart = firstFrom

		return w.bandStart, true
	}

	data, err := s.blockchainClient.GetState(ctx, creatingSweepBandStartKey)

	switch {
	case err == nil && len(data) == 4 && binary.LittleEndian.Uint32(data) != 0:
		w.bandStart = binary.LittleEndian.Uint32(data)

		return w.bandStart, true
	case err != nil && !isNoStateEntry(err):
		s.logger.Warnf("[pruner][creating-sweep][%d] reading the band's start height failed, the band is left out of this pass: %v", blockHeight, err)

		return 0, false
	case err == nil:
		s.logger.Errorf("[pruner][creating-sweep][%d] the recorded band start height holds %d bytes, not a height; the band is left out until it is repaired", blockHeight, len(data))

		return 0, false
	}

	var buf [4]byte

	binary.LittleEndian.PutUint32(buf[:], firstFrom)

	if err = s.blockchainClient.SetState(ctx, creatingSweepBandStartKey, buf[:]); err != nil {
		s.logger.Warnf("[pruner][creating-sweep][%d] recording the band's start height %d failed, the band is left out of this pass: %v", blockHeight, firstFrom, err)

		return 0, false
	}

	s.logger.Infof("[pruner][creating-sweep][%d] recorded the band's start height %d, the first height the sweep read at lanes", blockHeight, firstFrom)

	w.bandStart = firstFrom

	return w.bandStart, true
}

// isNoStateEntry reports whether a state read failed only because the key holds nothing. The SQL
// store answers a missing key with sql.ErrNoRows, which reaches a gRPC client as its text.
func isNoStateEntry(err error) bool {
	return errors.Is(err, errors.ErrNotFound) || strings.Contains(err.Error(), "no rows in result set")
}

// creatingReorgFork reports the height the main chain forked from the block the last pass saw at its
// height, when the chain has moved off it, and records the main-chain block at blockHeight for the
// next pass. When a header read fails it keeps the block it last recorded, so the next pass compares
// against it again. With no blockchain client it reports no reorg.
func (s *Server) creatingReorgFork(ctx context.Context, blockHeight uint32) (uint32, bool) {
	w := &s.creatingWin

	if s.blockchainClient == nil {
		return 0, false
	}

	prevHeight, prevHash := w.tipHeight, w.tipHash

	headers, _, err := s.blockchainClient.GetBlockHeadersByHeight(ctx, blockHeight, blockHeight)
	if err != nil || len(headers) != 1 {
		s.logger.Warnf("[pruner][creating-sweep][%d] reading the main-chain block at this height failed, the next pass looks for a reorg since height %d: %v", blockHeight, prevHeight, err)

		return 0, false
	}

	if prevHeight == 0 {
		w.tipHeight, w.tipHash = blockHeight, *headers[0].Hash()

		return 0, false
	}

	now, _, err := s.blockchainClient.GetBlockHeadersByHeight(ctx, prevHeight, prevHeight)
	if err != nil || len(now) != 1 {
		s.logger.Warnf("[pruner][creating-sweep][%d] reading the main-chain block at height %d failed, the next pass looks for a reorg again: %v", blockHeight, prevHeight, err)

		return 0, false
	}

	w.tipHeight, w.tipHash = blockHeight, *headers[0].Hash()

	if *now[0].Hash() == prevHash {
		return 0, false
	}

	depth := min(uint64(prevHeight), creatingForkSearchDepth)
	lowest := prevHeight - uint32(depth) + 1 //nolint:gosec // depth is at most prevHeight

	old, oldMetas, err := s.blockchainClient.GetBlockHeaders(ctx, &prevHash, depth)
	if err != nil || len(old) != len(oldMetas) {
		s.logger.Warnf("[pruner][creating-sweep][%d] the chain moved off block %s at height %d, and reading its ancestors failed, the window reaches back %d heights: %v", blockHeight, prevHash, prevHeight, depth, err)

		return lowest, true
	}

	main, mainMetas, err := s.blockchainClient.GetBlockHeadersByHeight(ctx, lowest, prevHeight)
	if err != nil || len(main) != len(mainMetas) {
		s.logger.Warnf("[pruner][creating-sweep][%d] the chain moved off block %s at height %d, and reading the main chain below it failed, the window reaches back %d heights: %v", blockHeight, prevHash, prevHeight, depth, err)

		return lowest, true
	}

	onMain := make(map[uint32]chainhash.Hash, len(main))
	for i, h := range main {
		onMain[mainMetas[i].Height] = *h.Hash()
	}

	for i, h := range old {
		if hash, ok := onMain[oldMetas[i].Height]; ok && hash == *h.Hash() {
			return oldMetas[i].Height, true
		}
	}

	s.logger.Warnf("[pruner][creating-sweep][%d] the chain moved off block %s at height %d and forked more than %d heights below it, the window reaches back that far", blockHeight, prevHash, prevHeight, depth)

	return lowest, true
}

// saturatingSub returns a-b, or 0 when b is larger.
func saturatingSub(a, b uint32) uint32 {
	if b >= a {
		return 0
	}

	return a - b
}
