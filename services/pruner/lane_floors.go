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

// THE LANE FLOOR WRITER. At utxostore_laneMigration shadow and later, once per 144 blocks, the
// pruner computes each lane's floor from the lane map alone (lanereader.ComputeFloors) and stores
// every lane's floor that moved or whose list changed. It runs at the start of the pruner's cycle,
// before any delete, on the processor's own goroutine, for every UTXO store. Nothing reads the
// floors yet; readers start from them in a later step.
//
// Take a cycle at tip 1,450. The newest multiple of 144 at or below it is 1,440, so the anchor is
// the tip's ancestor at 1,340, the settle depth (100) below 1,440. Later cycles compute nothing until
// the tip reaches 1,584. Every writer, and the same writer after a restart, picks height 1,340 for
// that period, and the same block there whenever their tips share that ancestor, so a second write
// of a period finds its floors stored and writes nothing. A reorg deeper than the anchor after a
// period's floors are stored leaves that period's floors on the old chain; the next period computes
// on the new one from its own ancestors' floors.
//
// The writer reads the late-rows count before it computes and passes it with the floors. A row
// insert at least 100 blocks deep bumps the count and deletes the floors above its block, and the
// store refuses floors computed before that bump. The next cycle computes again.
//
// A failed run never holds back the cycle's deletes: it is logged and counted, and the next cycle
// tries the period again. Every call the run makes to the blockchain service, the floor insert's
// wait for the store's floor lock among them, gets at most laneFloorCallTimeout, so a stalled
// service or a stuck lock holder cannot stop the deletes either. The walk as a whole has no limit:
// a first run walks to genesis. A lane whose floor cannot be
// made keeps its older floor until the next period; the others are stored.

// laneFloorPeriod is how many blocks apart floors are computed: once a day.
const laneFloorPeriod uint32 = 144

// laneFloorCallTimeout bounds each call the floor run makes to the blockchain service, the floor
// insert's wait on the store's floor lock included. A var so a test can shorten it.
var laneFloorCallTimeout = time.Minute

// The lane floor writer's outcomes per lane, the outcome label of teranode_pruner_lane_floors_total.
const (
	laneFloorWritten   = "written"
	laneFloorUnchanged = "unchanged"
	laneFloorRefused   = "refused"
)

// laneFloorAnchorHeight returns the anchor height for a cycle at tip: the settle depth (100) below
// the newest multiple of 144 at or below the tip. It returns false below the first period with a
// block to anchor at.
func laneFloorAnchorHeight(tip uint32) (uint32, bool) {
	period := tip / laneFloorPeriod * laneFloorPeriod
	if period <= lane.DefaultSettleDepth {
		return 0, false
	}

	return period - lane.DefaultSettleDepth, true
}

// writeLaneFloors writes the lane floors for the cycle at sig once per period. It runs on the
// pruner processor's goroutine only, which owns laneFloorsAnchor.
func (s *Server) writeLaneFloors(ctx context.Context, sig pruneSignal) {
	if s.blockchainClient == nil || s.settings == nil || !s.settings.UtxoStore.LaneMigration.Stamps() {
		return
	}

	anchorHeight, ok := laneFloorAnchorHeight(sig.blockHeight)
	if !ok || (s.laneFloorsWritten && anchorHeight <= s.laneFloorsAnchor) {
		return
	}

	start := time.Now()

	counts, anchor, err := s.computeAndInsertLaneFloors(ctx, boundedFloorClient{s.blockchainClient}, sig, anchorHeight)
	if err != nil {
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

	s.logger.Infof("[pruner][%s:%d] lane floors at anchor %s height %d: %d written, %d unchanged, %d refused, in %s",
		sig.blockHash.String(), sig.blockHeight, anchor.String(), anchorHeight,
		counts[laneFloorWritten], counts[laneFloorUnchanged], counts[laneFloorRefused], elapsed)
}

// computeAndInsertLaneFloors computes the floors at the anchor at anchorHeight below sig's block
// and stores the changed ones, returning how many lanes had each outcome.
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

	floors, err := lanereader.ComputeFloors(ctx, client, anchor)
	if err != nil {
		return nil, anchor, err
	}

	counts := map[string]int{}
	changed := make([]lane.Floor, 0, len(floors))

	for _, f := range floors {
		switch {
		case f.Err != nil:
			counts[laneFloorRefused]++
			s.logger.Warnf("[pruner][%s:%d] lane %d gets no floor at anchor %s, it keeps its older one: %v", sig.blockHash.String(), sig.blockHeight, f.Lane, anchor.String(), f.Err)
		case f.Changed:
			counts[laneFloorWritten]++
			changed = append(changed, f.Floor)
		default:
			counts[laneFloorUnchanged]++
		}
	}

	if len(changed) > 0 {
		if err = client.InsertLaneFloors(ctx, &anchor, lateRows, changed); err != nil {
			return nil, anchor, errors.NewServiceError("storing %d lane floors at anchor %s", len(changed), anchor.String(), err)
		}
	}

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

func (b boundedFloorClient) LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error) {
	ctx, cancel := context.WithTimeout(ctx, laneFloorCallTimeout)
	defer cancel()

	return b.c.LaneMapRowsEndingAbove(ctx, laneNum, above, maxHeight)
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
