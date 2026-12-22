package pruner

import (
	"context"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
)

// THE LANE FLOOR WRITER. At utxostore_laneMigration shadow and later, on every block, the pruner
// computes each lane's floor from the lane map alone (lanereader.ComputeFloors) at the anchor the
// lane depth (settings.LaneDepth, 288 blocks at the default retention) below the tip, and stores
// every lane's floor there, moved or not. A floor at the newest anchor for every lane keeps each
// run's walk to the blocks since the last run, one block in normal running. The store deletes a
// lane's floors more than twice the lane depth below its newest one, but for the era floors below. It
// runs on its own goroutine, the lane floor worker, for every UTXO store: the processor hands it each
// cycle's signal once the cycle's start conditions pass, as it does the stamp worker, and goes on to
// the pruning phases without waiting.
//
// So a cycle's floors can land after its deletes, which is safe for a reader. A reader that starts
// from these floors takes the newest one whose anchor is an ancestor of its tip and reads the lane
// rows from its tip down to that anchor: about the lane depth in normal running, more while a run
// is slow or keeps failing, every row before the first run stores a floor. The pruning phases, the
// stamp worker and the blob deletion worker delete UTXO records, utxoset partitions and blob files,
// never a lane row, so a lagging floor makes that read longer, never wrong.
//
// Take a cycle at tip 1,450 with a lane depth of 100: the anchor is the tip's ancestor at 1,350.
// Every writer, and the same writer after a restart, picks height 1,350 for that tip, and the same
// block there whenever their tips share that ancestor, so a second write finds its floors stored
// and writes nothing. Cycles coalesce while the pruner is busy; a cycle that skips blocks anchors
// at its own tip and walks the blocks it skipped.
//
// ERA FLOORS. The writer also keeps every lane's floor at each era height (lane.EraHeights), the
// last block before Genesis and before Chronicle, for good: a reader takes from them the script
// rules of a coin whose record holds no height. A run whose anchor is past an era height stores the
// floors at exactly it: before the normal floors when a floor other than an era floor is stored below
// the era height, so their insert cannot delete it first, and after them otherwise, so a walk to
// genesis never delays them. The worker also does this at its start, on the best block, and every
// laneEraRetryDelay with no signal: until every era height's floors are stored, and after that when
// the late-rows count has moved.
//
// The writer reads the late-rows count before it computes and passes it with the floors. A row
// insert at least the late-row depth (settings.LaneLateRowDepth) deep, or under a stored floor's
// anchor on its chain, bumps the count and deletes the floors above its block, and the store
// refuses floors computed before that bump. The next cycle computes again, and because the count
// moved it asks about every lane with no floor, so a lane the delete left with none is rebuilt.
//
// No run holds back the pruning phases, however long its walk: a first run walks to genesis, and so
// does a run that finds a lane with rows and no stored floor, until that lane is stored. A failed run is logged and counted, and
// the next signal tries again. Every call the run makes to the blockchain service, the floor insert's
// wait for the store's floor lock among them, gets at most laneFloorCallTimeout, so a stalled service
// or a stuck lock holder holds up only the floor worker, and only for that long. A lane whose floor
// cannot be made keeps its older floor; the others are stored.

// laneFloorCallTimeout bounds each call the floor run makes to the blockchain service, the floor
// insert's wait on the store's floor lock included. A var so a test can shorten it.
var laneFloorCallTimeout = time.Minute

// laneEraRetryDelay is how long the floor worker waits before it checks the era floors again with no
// block signal. A var so a test can shorten it.
var laneEraRetryDelay = time.Minute

// The lane floor writer's outcomes per lane, the outcome label of teranode_pruner_lane_floors_total:
// a floor that moved, one stored again at the new anchor unchanged, and a lane given no floor.
const (
	laneFloorMoved     = "moved"
	laneFloorUnchanged = "unchanged"
	laneFloorRefused   = "refused"
)

// laneFloorAnchorHeight returns the anchor height for a cycle at tip, the lane depth
// (settings.LaneDepth) below it, and false while the tip is not above it.
func (s *Server) laneFloorAnchorHeight(tip uint32) (uint32, bool) {
	depth := s.settings.LaneDepth()
	if tip <= depth {
		return 0, false
	}

	return tip - depth, true
}

// laneFloorsOn says whether this node writes lane floors: from utxostore_laneMigration shadow on,
// with a blockchain client to compute and store them through.
func (s *Server) laneFloorsOn() bool {
	return s.blockchainClient != nil && s.settings != nil && s.settings.UtxoStore.LaneMigration.Stamps()
}

// startLaneFloorWorker starts the lane floor worker when this node writes lane floors.
func (s *Server) startLaneFloorWorker(ctx context.Context) {
	if s.laneFloorsOn() {
		go s.laneFloorWorker(ctx)
	}
}

// laneFloorWorker is the lane floor worker's goroutine. One wake is one floor run. A signal that
// arrives during a run waits in the one-slot channel, replacing any older one, and starts the next.
// It checks the era floors at its start, and again after laneEraRetryDelay with no signal: a pruner
// that skips catchup gets none, while the chain may pass an era height and need its floors.
func (s *Server) laneFloorWorker(ctx context.Context) {
	s.checkEraFloors(ctx)

	for {
		var (
			timer *time.Timer
			retry <-chan time.Time
		)

		if len(lane.EraHeights(s.settings.ChainCfgParams)) > 0 {
			timer = time.NewTimer(laneEraRetryDelay)
			retry = timer.C
		}

		select {
		case <-ctx.Done():
			return
		case sig := <-s.laneFloorNotify:
			s.writeLaneFloors(ctx, sig)
		case <-retry:
			s.checkEraFloors(ctx)
		}

		if timer != nil {
			timer.Stop()
		}
	}
}

// writeLaneFloors writes the lane floors for the cycle at sig, unless a floor at its anchor height or
// above is already stored, and any era floors still to check. It runs on the lane floor worker's
// goroutine only, which owns laneFloorsAnchor and the era state.
func (s *Server) writeLaneFloors(ctx context.Context, sig pruneSignal) {
	if !s.laneFloorsOn() {
		return
	}

	anchorHeight, ok := s.laneFloorAnchorHeight(sig.blockHeight)
	if !ok {
		return
	}

	write := !s.laneFloorsWritten || anchorHeight > s.laneFloorsAnchor

	// An anchor already written still leaves an era height's floors to check.
	eras := s.laneEras(anchorHeight)
	if !write && !slices.ContainsFunc(eras, func(era uint32) bool { _, done := s.laneErasDone[era]; return !done }) {
		return
	}

	client := boundedFloorClient{s.blockchainClient}
	s.laneEraRetry = false

	// Read before any floor or row, so a late row insert after any of those reads changes it.
	lateRows, err := client.LaneLateRows(ctx)
	if err != nil {
		s.laneFloorsFailed(ctx, sig, anchorHeight, errors.NewServiceError("reading the late lane map rows count", err))
		s.laneEraRetry = len(eras) > 0

		return
	}

	// The eras that must go before the normal floors go now; the rest after them.
	var after []uint32

	for _, era := range eras {
		if !write || (era != anchorHeight && !s.writeEraFloors(ctx, client, sig, era, lateRows, true)) {
			after = append(after, era)
		}
	}

	if write {
		s.writeAnchorFloors(ctx, client, sig, anchorHeight, lateRows)
	}

	for _, era := range after {
		s.writeEraFloors(ctx, client, sig, era, lateRows, false)
	}
}

// writeAnchorFloors writes the floors at the anchor at anchorHeight below sig's block, and reports
// the run.
func (s *Server) writeAnchorFloors(ctx context.Context, client boundedFloorClient, sig pruneSignal, anchorHeight uint32, lateRows uint64) {
	start := time.Now()

	counts, anchor, err := s.computeAndInsertLaneFloors(ctx, client, sig, anchorHeight, lateRows)
	if err != nil {
		s.laneFloorsFailed(ctx, sig, anchorHeight, err)

		return
	}

	s.laneFloorsWritten, s.laneFloorsAnchor = true, anchorHeight

	elapsed := time.Since(start)
	prunerDuration.WithLabelValues("lane_floors").Observe(elapsed.Seconds())

	s.reportLaneFloors(sig, anchor, anchorHeight, counts, elapsed)
}

// laneFloorsFailed logs and counts a failed floor run, which the next signal tries again.
func (s *Server) laneFloorsFailed(ctx context.Context, sig pruneSignal, anchorHeight uint32, err error) {
	s.laneFloorsAsked = false

	if ctx.Err() != nil {
		return
	}

	s.logger.Warnf("[pruner][%s:%d] lane floors at height %d not written, the next cycle tries again: %v", sig.blockHash.String(), sig.blockHeight, anchorHeight, err)
	prunerErrors.WithLabelValues("lane_floors").Inc()
}

// reportLaneFloors counts and logs the floors stored at anchor.
func (s *Server) reportLaneFloors(sig pruneSignal, anchor chainhash.Hash, anchorHeight uint32, counts map[string]int, elapsed time.Duration) {
	for outcome, n := range counts {
		if n > 0 {
			prunerLaneFloors.WithLabelValues(outcome).Add(float64(n))
		}
	}

	s.logger.Infof("[pruner][%s:%d] lane floors at anchor %s height %d: %d moved, %d unchanged, %d refused, in %s",
		sig.blockHash.String(), sig.blockHeight, anchor.String(), anchorHeight,
		counts[laneFloorMoved], counts[laneFloorUnchanged], counts[laneFloorRefused], elapsed)
}

// computeAndInsertLaneFloors computes the floors at the anchor at anchorHeight below sig's block
// and stores every lane's, returning how many lanes had each outcome. lateRows is the late-rows
// count read before the run.
func (s *Server) computeAndInsertLaneFloors(ctx context.Context, client boundedFloorClient, sig pruneSignal, anchorHeight uint32, lateRows uint64) (map[string]int, chainhash.Hash, error) {
	anchor, ok, err := lanereader.FloorAnchor(ctx, client, sig.blockHash, sig.blockHeight-anchorHeight)
	if err != nil {
		return nil, chainhash.Hash{}, err
	}

	if !ok {
		return nil, chainhash.Hash{}, errors.NewProcessingError("block %s at height %d has no ancestor at height %d", sig.blockHash.String(), sig.blockHeight, anchorHeight)
	}

	// A late insert deletes its lanes' floors and moves the count. So the run asks about lanes with no
	// floor when the count moved, on the worker's first run, and after a run that failed. A refused
	// lane is not asked about again: its rows refuse it until a late insert or a new row changes them.
	// A lane whose only rows are on forks waits for the next ask or its first main-chain row.
	ask := !s.laneFloorsAsked || lateRows != s.laneFloorsAskedAt

	counts, err := s.computeAndStoreFloors(ctx, client, sig, anchor, ask, lateRows)
	if err != nil {
		return nil, anchor, err
	}

	s.laneFloorsAsked, s.laneFloorsAskedAt = true, lateRows

	return counts, anchor, nil
}

// computeAndStoreFloors computes the floors at anchor (lanereader.ComputeFloors, with askUnfloored
// ask) and stores every lane's with the late-rows count lateRows.
func (s *Server) computeAndStoreFloors(ctx context.Context, client boundedFloorClient, sig pruneSignal, anchor chainhash.Hash, ask bool, lateRows uint64) (map[string]int, error) {
	floors, err := lanereader.ComputeFloors(ctx, client, anchor, ask)
	if err != nil {
		return nil, err
	}

	counts := map[string]int{}
	store := make([]lane.Floor, 0, len(floors))

	for _, f := range floors {
		switch {
		case f.Err != nil:
			counts[laneFloorRefused]++
			s.logger.Warnf("[pruner][%s:%d] lane %d gets no floor at anchor %s, it keeps its older one: %v", sig.blockHash.String(), sig.blockHeight, f.Lane, anchor.String(), f.Err)

			continue
		case f.Changed:
			counts[laneFloorMoved]++
		default:
			counts[laneFloorUnchanged]++
		}

		store = append(store, f.Floor)
	}

	if len(store) > 0 {
		if err = client.InsertLaneFloors(ctx, &anchor, lateRows, store); err != nil {
			return nil, errors.NewServiceError("storing %d lane floors at anchor %s", len(store), anchor.String(), err)
		}
	}

	return counts, nil
}

// laneEraDone is the era block, and the late-rows count, an era height's floors were last found
// stored at.
type laneEraDone struct {
	block    chainhash.Hash
	lateRows uint64
}

// laneEras is the era heights at anchorHeight or below.
func (s *Server) laneEras(anchorHeight uint32) []uint32 {
	eras := lane.EraHeights(s.settings.ChainCfgParams)

	for i, era := range eras {
		if era > anchorHeight {
			return eras[:i]
		}
	}

	return eras
}

// checkEraFloors is the era check with no signal, on the best block: at the worker's start and on
// its retry timer. Once every era height's floors have been found stored, and with no check waiting to
// be retried, it goes on only if the late-rows count has moved since.
func (s *Server) checkEraFloors(ctx context.Context) {
	all := len(lane.EraHeights(s.settings.ChainCfgParams))
	if !s.laneFloorsOn() || all == 0 {
		return
	}

	client := boundedFloorClient{s.blockchainClient}

	fail := func(what string, err error) {
		s.laneEraRetry = true

		if ctx.Err() != nil {
			return
		}

		s.logger.Warnf("[pruner] lane era floors not checked, trying again in %s: %s: %v", laneEraRetryDelay, what, err)
		prunerErrors.WithLabelValues("lane_floors").Inc()
	}

	if !s.laneEraRetry && len(s.laneErasDone) == all {
		lateRows, err := client.LaneLateRows(ctx)
		if err != nil {
			fail("reading the late lane map rows count", err)

			return
		}

		moved := false
		for _, done := range s.laneErasDone {
			moved = moved || done.lateRows != lateRows
		}

		if !moved {
			return
		}
	}

	header, meta, err := client.GetBestBlockHeader(ctx)
	if err != nil {
		fail("reading the best block", err)

		return
	}

	s.laneEraRetry = false

	anchorHeight, ok := s.laneFloorAnchorHeight(meta.Height)
	if !ok {
		return
	}

	eras := s.laneEras(anchorHeight)
	if len(eras) == 0 {
		return
	}

	lateRows, err := client.LaneLateRows(ctx)
	if err != nil {
		fail("reading the late lane map rows count", err)

		return
	}

	sig := pruneSignal{blockHeight: meta.Height, blockHash: *header.Hash()}
	genesisLong := false

	for _, era := range eras {
		if !s.writeEraFloors(ctx, client, sig, era, lateRows, true) {
			genesisLong = true
		}
	}

	// With no stored floor below an era height the walk is genesis-long, so the normal floors go
	// first, as on a signal.
	if genesisLong {
		s.writeLaneFloors(ctx, sig)
	}
}

// writeEraFloors makes sure every lane's floor at the era height era on sig's chain is stored. With
// onlyAboveStored it does nothing, and reports false, when floors are missing and no stored floor on
// the chain is below the era height. A failure is logged, counted and left to be tried again.
func (s *Server) writeEraFloors(ctx context.Context, client boundedFloorClient, sig pruneSignal, era uint32, lateRows uint64, onlyAboveStored bool) bool {
	handled, err := s.ensureEraFloors(ctx, client, sig, era, lateRows, onlyAboveStored)
	if err != nil {
		delete(s.laneErasDone, era)
		s.laneEraRetry = true

		if ctx.Err() == nil {
			s.logger.Warnf("[pruner][%s:%d] lane floors at era height %d not written, trying again: %v", sig.blockHash.String(), sig.blockHeight, era, err)
			prunerErrors.WithLabelValues("lane_floors").Inc()
		}

		return true
	}

	return handled
}

// ensureEraFloors is writeEraFloors without its failure handling. It records in laneErasDone where
// it found or stored the floors, and asks nothing while the era block and lateRows stay the same.
func (s *Server) ensureEraFloors(ctx context.Context, client boundedFloorClient, sig pruneSignal, era uint32, lateRows uint64, onlyAboveStored bool) (bool, error) {
	headers, metas, err := client.GetBlockHeadersByHeight(ctx, era, era)
	if err != nil {
		return false, errors.NewServiceError("reading the main chain block at height %d", era, err)
	}

	if len(headers) != 1 || len(metas) != 1 || metas[0].Height != era {
		return false, errors.NewProcessingError("no single main chain block at height %d", era)
	}

	block := *headers[0].Hash()
	found := laneEraDone{block: block, lateRows: lateRows}

	if done, ok := s.laneErasDone[era]; ok && done == found {
		return true, nil
	}

	onChain, err := client.CheckBlockIsAncestorOfBlock(ctx, []uint32{metas[0].ID}, &sig.blockHash)
	if err != nil {
		return false, errors.NewServiceError("checking whether block %s is on the signal's chain", block.String(), err)
	}

	// The signal is a fork's below the era height: a later one on the main chain does it.
	if !onChain {
		delete(s.laneErasDone, era)

		return true, nil
	}

	missing, err := eraFloorsMissing(ctx, client, era, metas[0].ID, block)
	if err != nil {
		return false, err
	}

	if missing {
		delete(s.laneErasDone, era)

		if onlyAboveStored {
			below, err := floorStoredBelow(ctx, client, era, lane.EraHeights(s.settings.ChainCfgParams), sig.blockHash)
			if err != nil || !below {
				return false, err
			}
		}

		start := time.Now()

		counts, err := s.computeAndStoreFloors(ctx, client, sig, block, true, lateRows)
		if err != nil {
			return false, err
		}

		s.reportLaneFloors(sig, block, era, counts, time.Since(start))
	}

	// A refused lane is left without its floor until the count moves.
	if s.laneErasDone == nil {
		s.laneErasDone = map[uint32]laneEraDone{}
	}

	s.laneErasDone[era] = found

	return true, nil
}

// eraFloorsMissing reports whether a lane with a row on the chain of the era block has no floor
// stored at it. With no floor stored at that block, any lane with a row at or below era counts, a
// fork's rows included: reading a lane's rows to tell them apart could outlast the call's bound on
// every try, and a compute gives a lane whose rows are all on forks no floor.
func eraFloorsMissing(ctx context.Context, client boundedFloorClient, era, blockID uint32, block chainhash.Hash) (bool, error) {
	anchors, err := client.LaneFloorAnchors(ctx, era)
	if err != nil {
		return false, errors.NewServiceError("listing the lane floor anchors from height %d", era, err)
	}

	var (
		stored [lane.MaxLane + 1]bool
		found  bool
	)

	for _, a := range anchors {
		if a.AnchorBlockID == blockID {
			stored[a.Lane], found = true, true
		}
	}

	for l := 0; l <= lane.MaxLane; l++ {
		laneNum := uint8(l) //nolint:gosec // l is at most MaxLane
		if stored[laneNum] {
			continue
		}

		var has bool

		if found {
			has, err = lanereader.LaneHasChainRows(ctx, client, laneNum, era, block)
		} else if has, err = client.LaneHasRowsAtOrBelow(ctx, laneNum, era); err != nil {
			err = errors.NewServiceError("reading whether lane %d has rows at height %d or below", laneNum, era, err)
		}

		if err != nil || has {
			return has, err
		}
	}

	return false, nil
}

// floorStoredBelow reports whether a floor anchored below height on the chain of tip is stored. One
// anchored at a height of eras does not count: the store does not delete it for its age.
func floorStoredBelow(ctx context.Context, client boundedFloorClient, height uint32, eras []uint32, tip chainhash.Hash) (bool, error) {
	anchors, err := client.LaneFloorAnchors(ctx, 0)
	if err != nil {
		return false, errors.NewServiceError("listing the stored lane floor anchors", err)
	}

	asked := map[uint32]bool{}

	for _, a := range anchors {
		if a.AnchorHeight >= height || slices.Contains(eras, a.AnchorHeight) || asked[a.AnchorBlockID] {
			continue
		}

		asked[a.AnchorBlockID] = true

		ok, err := client.CheckBlockIsAncestorOfBlock(ctx, []uint32{a.AnchorBlockID}, &tip)
		if err != nil {
			return false, errors.NewServiceError("checking whether block %d is an ancestor of %s", a.AnchorBlockID, tip.String(), err)
		}

		if ok {
			return true, nil
		}
	}

	return false, nil
}

// boundedFloorClient gives each call of the floor run at most laneFloorCallTimeout.
type boundedFloorClient struct {
	c blockchain.ClientI
}

func (b boundedFloorClient) GetBlockHeader(ctx context.Context, blockHash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.GetBlockHeader(ctx, blockHash)
}

func (b boundedFloorClient) GetBlockHeaders(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.GetBlockHeaders(ctx, blockHash, numberOfHeaders)
}

func (b boundedFloorClient) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.GetBestBlockHeader(ctx)
}

func (b boundedFloorClient) GetBlockHeadersByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.GetBlockHeadersByHeight(ctx, startHeight, endHeight)
}

func (b boundedFloorClient) LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.LaneMapRowsEndingAbove(ctx, laneNum, above, maxHeight)
}

func (b boundedFloorClient) GetBlockByID(ctx context.Context, id uint64) (*model.Block, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.GetBlockByID(ctx, id)
}

func (b boundedFloorClient) CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.CheckBlockIsAncestorOfBlock(ctx, blockIDs, blockHash)
}

func (b boundedFloorClient) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.LaneMapRows(ctx, blockID)
}

func (b boundedFloorClient) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.LaneFloorAnchors(ctx, minAnchorHeight)
}

func (b boundedFloorClient) LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.LaneFloor(ctx, laneNum, anchorBlockID)
}

func (b boundedFloorClient) NewestLaneFloors(ctx context.Context, belowHeight uint32) ([]lane.StoredFloor, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.NewestLaneFloors(ctx, belowHeight)
}

func (b boundedFloorClient) LaneMapRowsEndingAboveFloors(ctx context.Context, bounds []lane.RowsAbove) ([]lane.BlockMapRow, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.LaneMapRowsEndingAboveFloors(ctx, bounds)
}

func (b boundedFloorClient) LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.LaneHasRowsAtOrBelow(ctx, laneNum, maxHeight)
}

func (b boundedFloorClient) LaneLateRows(ctx context.Context) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.LaneLateRows(ctx)
}

func (b boundedFloorClient) InsertLaneFloors(ctx context.Context, anchor *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.InsertLaneFloors(ctx, anchor, lateRows, floors)
}
