package pruner

import (
	"context"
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
// lane's floors more than twice the lane depth below its newest one. It runs on its own goroutine,
// the lane floor worker, for every UTXO store: the processor hands it each cycle's signal once the
// cycle's start conditions pass, as it does the stamp worker, and goes on to the pruning phases
// without waiting.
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
func (s *Server) laneFloorWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case sig := <-s.laneFloorNotify:
			s.writeLaneFloors(ctx, sig)
		}
	}
}

// writeLaneFloors writes the lane floors for the cycle at sig, unless a floor at its anchor height or
// above is already stored. It runs on the lane floor worker's goroutine only, which owns
// laneFloorsAnchor.
func (s *Server) writeLaneFloors(ctx context.Context, sig pruneSignal) {
	if !s.laneFloorsOn() {
		return
	}

	anchorHeight, ok := s.laneFloorAnchorHeight(sig.blockHeight)
	if !ok || (s.laneFloorsWritten && anchorHeight <= s.laneFloorsAnchor) {
		return
	}

	start := time.Now()

	counts, anchor, err := s.computeAndInsertLaneFloors(ctx, boundedFloorClient{s.blockchainClient}, sig, anchorHeight)
	if err != nil {
		s.laneFloorsAsked = false

		if ctx.Err() != nil {
			return
		}

		s.logger.Warnf("[pruner][%s:%d] lane floors at height %d not written, the next cycle tries again: %v", sig.blockHash.String(), sig.blockHeight, anchorHeight, err)
		prunerErrors.WithLabelValues("lane_floors").Inc()

		return
	}

	s.laneFloorsWritten, s.laneFloorsAnchor = true, anchorHeight

	elapsed := time.Since(start)
	prunerDuration.WithLabelValues("lane_floors").Observe(elapsed.Seconds())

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
// and stores every lane's, returning how many lanes had each outcome.
func (s *Server) computeAndInsertLaneFloors(ctx context.Context, client boundedFloorClient, sig pruneSignal, anchorHeight uint32) (map[string]int, chainhash.Hash, error) {
	// Read before any floor or row, so a late row insert after any of those reads changes it.
	lateRows, err := client.LaneLateRows(ctx)
	if err != nil {
		return nil, chainhash.Hash{}, errors.NewServiceError("reading the late lane map rows count", err)
	}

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

	floors, err := lanereader.ComputeFloors(ctx, client, anchor, ask)
	if err != nil {
		return nil, anchor, err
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
			return nil, anchor, errors.NewServiceError("storing %d lane floors at anchor %s", len(store), anchor.String(), err)
		}
	}

	s.laneFloorsAsked, s.laneFloorsAskedAt = true, lateRows

	return counts, anchor, nil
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
