package lanereader

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/util/lane"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// The floor calculator's loader: it computes each lane's floor at an anchor block from the map
// alone, independent of a running pruner, so the pruner's floor writer and the historical
// conversion call the same code.
//
// Take an anchor at height 10,000, and lane 7 whose newest floor on the anchor's chain is anchored
// at 9,856. The loader walks the headers from 10,000 down to 9,857, reads each block's rows and
// folds lane 7's into that floor. It then folds the lane 7 rows of blocks at or below 9,856 on the
// chain whose range ends above that floor, which a floor this calculator wrote never has. A lane
// with no valid floor, met in a block's rows, is folded from position 1 over every row of the
// lane on the anchor's chain, and the walk goes on to genesis. A lane found only by asking
// (askUnfloored) whose rows are all on forks gets no floor. A row ending above a floor whose
// block is below the walk sends the walk down to that block's height.
//
// Every block the walk folds must have its mined step finished (mined_set): the mined step inserts
// a block's rows before it sets the flag, so an unfinished block may still get rows, which a floor
// that passed it would never fold. Such a block fails the call, and no floor is made at the anchor.
// A later floor reads again only the rows ending above the floor before it, so rows added to a
// block at or below a stored floor's anchor, ending at or below that floor, would never be folded.
// The store prevents it: a row insert for a block at least the late-row depth deep
// (settings.LaneLateRowDepth, which no live floor writer with the same retention settings anchors
// shallower than), or under a stored floor's anchor on its chain, deletes its lanes' floors
// anchored at or above the block and bumps the late-rows count, which refuses floors computed
// before it (stores/blockchain/sql markLateRows), whichever writer inserts the rows. A lane the
// delete left with no floor is computed from position 1 when the caller asks about lanes with no
// floor (askUnfloored), as the pruner does after the count moves. The seeder writes rows for blocks
// already marked mined, so it relies on its documented procedure of running with the node's
// services stopped; beside a live pruner, a row it inserts one block short of the late-row depth
// can commit after a floor at that block was stored.
//
// The loader reads no lease, hand-out or close data, and no restore gap: FloorSource has none.

// FloorSource is what the floor calculator reads: the blockchain client or the blockchain store.
type FloorSource interface {
	GetBlockHeader(ctx context.Context, blockHash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	GetBlockHeaders(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
	GetBlockByID(ctx context.Context, id uint64) (*model.Block, error)
	CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error)
	LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error)
	LaneMapRowsEndingAboveFloors(ctx context.Context, bounds []lane.RowsAbove) ([]lane.BlockMapRow, error)
	LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error)
	LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error)
	NewestLaneFloors(ctx context.Context, belowHeight uint32) ([]lane.StoredFloor, error)
	LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error)
}

// BoundedFloorSource gives each call to Source at most Timeout.
type BoundedFloorSource struct {
	Source  FloorSource
	Timeout time.Duration
}

func (b BoundedFloorSource) GetBlockHeader(ctx context.Context, blockHash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Timeout)
	defer cancel()

	return b.Source.GetBlockHeader(ctx, blockHash)
}

func (b BoundedFloorSource) GetBlockHeaders(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Timeout)
	defer cancel()

	return b.Source.GetBlockHeaders(ctx, blockHash, numberOfHeaders)
}

func (b BoundedFloorSource) GetBlockByID(ctx context.Context, id uint64) (*model.Block, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Timeout)
	defer cancel()

	return b.Source.GetBlockByID(ctx, id)
}

func (b BoundedFloorSource) CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Timeout)
	defer cancel()

	return b.Source.CheckBlockIsAncestorOfBlock(ctx, blockIDs, blockHash)
}

func (b BoundedFloorSource) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Timeout)
	defer cancel()

	return b.Source.LaneMapRows(ctx, blockID)
}

func (b BoundedFloorSource) LaneMapRowsEndingAboveFloors(ctx context.Context, bounds []lane.RowsAbove) ([]lane.BlockMapRow, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Timeout)
	defer cancel()

	return b.Source.LaneMapRowsEndingAboveFloors(ctx, bounds)
}

func (b BoundedFloorSource) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Timeout)
	defer cancel()

	return b.Source.LaneFloorAnchors(ctx, minAnchorHeight)
}

func (b BoundedFloorSource) LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Timeout)
	defer cancel()

	return b.Source.LaneFloor(ctx, laneNum, anchorBlockID)
}

func (b BoundedFloorSource) NewestLaneFloors(ctx context.Context, belowHeight uint32) ([]lane.StoredFloor, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Timeout)
	defer cancel()

	return b.Source.NewestLaneFloors(ctx, belowHeight)
}

func (b BoundedFloorSource) LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, b.Timeout)
	defer cancel()

	return b.Source.LaneHasRowsAtOrBelow(ctx, laneNum, maxHeight)
}

// ComputedFloor is one lane's floor at an anchor, as ComputeFloors made it.
type ComputedFloor struct {
	lane.Floor
	// Prev is the stored floor it was computed from, nil when the lane had no valid floor.
	Prev *lane.StoredFloor
	// Changed is set when the floor differs from Prev, and always without one: the floor to write.
	Changed bool
	// Err is set, and Floor empty but for its lane, when the lane's floor could not be made: a row
	// too far above its previous floor, or listed positions past lane.MaxFloorListedBytes. Readers
	// then keep the lane's older floor.
	Err error
}

// floorWalkBatch is how many headers one step of the floor walk reads, and floorReadConcurrency
// how many blocks' rows it reads at once. floorReadBudget caps the sum of those reads' estimates
// (rowBytesEstimate); a block whose estimate reaches the budget is read alone.
const (
	floorWalkBatch       = 1_000
	floorReadConcurrency = 8
	floorReadBudget      = 256 << 20
)

// rowBytesEstimate estimates what one block's rows take in memory as read and parsed, from its
// transaction count: a block takes one position per transaction, and 64 bytes covers a parsed
// Roaring container of its own for each, the widest scatter, plus 1 MiB for the rest.
func rowBytesEstimate(txCount uint64) int64 {
	const perPosition, allowance = 64, 1 << 20

	if txCount >= uint64(floorReadBudget-allowance)/perPosition {
		return floorReadBudget
	}

	return int64(txCount)*perPosition + allowance //nolint:gosec // bounded above
}

// FloorAnchor returns the anchor for floors computed at tip: its ancestor depth blocks below it, the
// lane depth (settings.LaneDepth) outside tests. It returns false when the chain is not that long.
func FloorAnchor(ctx context.Context, src FloorSource, tip chainhash.Hash, depth uint32) (chainhash.Hash, bool, error) {
	headers, metas, err := src.GetBlockHeaders(ctx, &tip, uint64(depth)+1)
	if err != nil {
		return chainhash.Hash{}, false, errors.NewServiceError("reading the %d headers below tip %s", depth, tip.String(), err)
	}

	if len(headers) == 0 || len(headers) != len(metas) {
		return chainhash.Hash{}, false, errors.NewProcessingError("tip %s is not stored", tip.String())
	}

	if metas[0].Height < depth {
		return chainhash.Hash{}, false, nil
	}

	last := len(headers) - 1
	if last != int(depth) || metas[last].Height != metas[0].Height-depth || *headers[0].Hash() != tip {
		return chainhash.Hash{}, false, errors.NewProcessingError("the %d headers below tip %s do not form a chain", depth, tip.String())
	}

	for i := 1; i <= last; i++ {
		if headers[i-1].HashPrevBlock == nil || *headers[i].Hash() != *headers[i-1].HashPrevBlock {
			return chainhash.Hash{}, false, errors.NewProcessingError("the %d headers below tip %s do not form a chain", depth, tip.String())
		}
	}

	return *headers[last].Hash(), true, nil
}

// ComputeFloors computes, for every lane with a valid floor on the anchor's chain or a row in a
// block the walk reads, the lane's floor at the anchor, by lane. A lane's valid floor is its
// newest stored floor whose anchor is an ancestor of anchor, below it; the walk goes down to the
// oldest of them, so a lane whose floor stopped changing long ago makes the walk that long.
// With askUnfloored, or when no lane has a valid floor, it also asks, for each lane with neither,
// whether the lane has a row in a stored block at or below the anchor, and computes such a lane from
// position 1 (chooseUnfloored). A lane with no valid floor and no row on the anchor's chain gets none.
func ComputeFloors(ctx context.Context, src FloorSource, anchor chainhash.Hash, askUnfloored bool) ([]ComputedFloor, error) {
	_, anchorMeta, err := src.GetBlockHeader(ctx, &anchor)
	if err != nil {
		return nil, errors.NewServiceError("reading floor anchor %s", anchor.String(), err)
	}

	if anchorMeta == nil {
		return nil, errors.NewProcessingError("no metadata for floor anchor %s", anchor.String())
	}

	if anchorMeta.Invalid {
		return nil, errors.NewProcessingError("floor anchor %s is invalid", anchor.String())
	}

	c := &floorCalc{src: src, askUnfloored: askUnfloored, anchor: anchor, anchorHeight: anchorMeta.Height, from: anchor, next: int64(anchorMeta.Height), below: int64(anchorMeta.Height), prev: map[uint8]*lane.StoredFloor{}, builders: map[uint8]*lane.FloorBuilder{}, folded: map[uint8]bool{}, asked: map[uint8]bool{}, ancestor: map[uint32]bool{}, walked: map[uint32]uint32{}}

	if err = c.choosePrev(ctx); err != nil {
		return nil, err
	}

	if err = c.walk(ctx); err != nil {
		return nil, err
	}

	// The store's ancestor check reads main-chain flags; the walk is the proof.
	for l, f := range c.prev {
		if h, ok := c.walked[f.AnchorBlockID]; !ok || h != f.AnchorHeight {
			return nil, errors.NewProcessingError("lane %d floor's anchor block %d is not on floor anchor %s's chain, though the store said it is an ancestor", l, f.AnchorBlockID, anchor.String())
		}
	}

	if err = c.foldOlder(ctx); err != nil {
		return nil, err
	}

	return c.results()
}

type floorCalc struct {
	src FloorSource
	// askUnfloored makes choosePrev ask about each lane with no valid floor (chooseUnfloored).
	askUnfloored bool
	anchor       chainhash.Hash
	anchorHeight uint32
	// prev is each lane's valid floor.
	prev map[uint8]*lane.StoredFloor
	// ancestor caches whether a block ID is an ancestor of the anchor.
	ancestor map[uint32]bool
	// walked is every block the walk read, by ID, with its height: blocks on the anchor's chain.
	walked map[uint32]uint32
	// from and next are where the walk goes on: the hash and height of the next block to read.
	from chainhash.Hash
	next int64
	// toGenesis is set once the walk must reach genesis: a lane with no valid floor has rows.
	toGenesis bool
	// below is the height the walk must also stop above: one below the lowest block a row ending
	// above a floor names, when that block is below the walk.
	below int64

	mu       sync.Mutex
	builders map[uint8]*lane.FloorBuilder
	// folded is every lane a row was folded into, and asked every lane chooseUnfloored started.
	folded, asked map[uint8]bool
}

// choosePrev picks each lane's valid floor: the newest stored floor anchored below the anchor, on
// its chain. It reads each lane's newest floor below the anchor in one call, and keeps those on the
// chain. Only for a lane whose newest floor is off the chain (a fork's) does it list that lane's
// anchors and read the one it picks. A picked floor gone by the time it is read (its anchor block
// deleted) leaves the lane with no valid floor: it starts from position 1 and the walk goes to
// genesis. NewestLaneFloors returns no floor that settles nothing; choosePrevOffChain, which picks
// from every stored anchor, passes one over.
func (c *floorCalc) choosePrev(ctx context.Context) error {
	newest, err := c.src.NewestLaneFloors(ctx, c.anchorHeight)
	if err != nil {
		return errors.NewServiceError("reading the newest stored lane floors below height %d", c.anchorHeight, err)
	}

	offChain := map[uint8]bool{}

	for i := range newest {
		f := &newest[i]

		ok, err := c.isAncestor(ctx, f.AnchorBlockID)
		if err != nil {
			return err
		}

		if !ok {
			offChain[f.Lane] = true

			continue
		}

		if err = c.startFrom(f); err != nil {
			return err
		}
	}

	gone, err := c.choosePrevOffChain(ctx, offChain)
	if err != nil {
		return err
	}

	// A lane whose floor is gone has its rows folded from the whole chain. With no valid floor for any
	// lane, the walk goes to genesis only for a lane with a row at or below the anchor: until the first
	// rows are that deep, as just after the migration is switched on, there is nothing to walk.
	c.toGenesis = gone

	if !c.askUnfloored && (len(c.prev) > 0 || gone) {
		return nil
	}

	return c.chooseUnfloored(ctx)
}

// chooseUnfloored starts from position 1 every lane with no valid floor and a row in a stored block at
// or below the anchor, and sends the walk to genesis. The walk alone would miss such a lane when all
// its rows sit below every walked block: a late insert that deleted all its floors, or a row the
// seeder wrote below the other lanes' floors. A lane whose rows are all on forks folds nothing and
// gets no floor (results), so no later run's walk goes down to its fork rows. It asks once per lane
// with no builder, as the reader's start does (unflooredLaneHasRows).
func (c *floorCalc) chooseUnfloored(ctx context.Context) error {
	for l := 0; l <= lane.MaxLane; l++ {
		laneNum := uint8(l) //nolint:gosec // l is at most MaxLane
		if _, ok := c.builders[laneNum]; ok {
			continue
		}

		has, err := c.src.LaneHasRowsAtOrBelow(ctx, laneNum, c.anchorHeight)
		if err != nil {
			return errors.NewServiceError("reading whether lane %d, which has no floor, has rows at height %d or below", laneNum, c.anchorHeight, err)
		}

		if !has {
			continue
		}

		b, err := lane.NewFloorBuilder(laneNum, nil)
		if err != nil {
			return err
		}

		c.builders[laneNum] = b
		c.asked[laneNum] = true
		c.toGenesis = true
	}

	return nil
}

// choosePrevOffChain picks the floors of the lanes whose newest floor is off the anchor's chain from
// every stored anchor, and says whether a lane is left with no valid floor: none on the chain, or
// the one it picked gone when read.
func (c *floorCalc) choosePrevOffChain(ctx context.Context, lanes map[uint8]bool) (bool, error) {
	if len(lanes) == 0 {
		return false, nil
	}

	anchors, err := c.src.LaneFloorAnchors(ctx, 0)
	if err != nil {
		return false, errors.NewServiceError("listing the stored lane floor anchors", err)
	}

	picked := map[uint8]uint32{}

	for _, a := range anchors {
		if _, chosen := picked[a.Lane]; chosen || !lanes[a.Lane] || a.AnchorHeight >= c.anchorHeight {
			continue
		}

		ok, err := c.isAncestor(ctx, a.AnchorBlockID)
		if err != nil {
			return false, err
		}

		if ok {
			picked[a.Lane] = a.AnchorBlockID
		}
	}

	gone := false

	// A lane whose every floor is a fork's has no valid floor: it starts from position 1, and the
	// walk goes to genesis for its rows below the other lanes' floors.
	for l := range lanes {
		if _, chosen := picked[l]; chosen {
			continue
		}

		b, err := lane.NewFloorBuilder(l, nil)
		if err != nil {
			return false, err
		}

		c.builders[l] = b
		gone = true
	}

	for l, anchorID := range picked {
		f, err := c.src.LaneFloor(ctx, l, anchorID)
		if err != nil {
			return false, errors.NewServiceError("reading lane %d's floor at anchor block %d", l, anchorID, err)
		}

		if f == nil {
			b, err := lane.NewFloorBuilder(l, nil)
			if err != nil {
				return false, err
			}

			c.builders[l] = b
			gone = true

			continue
		}

		if f.SettlesNothing() {
			continue
		}

		if err = c.startFrom(f); err != nil {
			return false, err
		}
	}

	return gone, nil
}

// startFrom makes a lane's builder start from its picked floor.
func (c *floorCalc) startFrom(f *lane.StoredFloor) error {
	b, err := lane.NewFloorBuilder(f.Lane, &f.Floor)
	if err != nil {
		return errors.NewProcessingError("lane %d floor at anchor block %d", f.Lane, f.AnchorBlockID, err)
	}

	c.prev[f.Lane] = f
	c.builders[f.Lane] = b

	return nil
}

// newestFloors picks each lane's valid floor for a chain: its newest stored floor anchored below
// height below whose anchor isAncestor says is on the chain. It lists the anchors first and reads only
// the floors it picks. A picked floor gone by the time it is read (its anchor block deleted) leaves
// its lane in gone, with no valid floor; a picked floor that settles nothing leaves its lane out of
// both. The reader's start uses it. The floor calculator picks by the
// same rule in choosePrev, which first reads each lane's newest floor in one call; each proves the
// anchors are on its chain by walking to them.
func newestFloors(ctx context.Context, src FloorSource, below uint32, isAncestor func(context.Context, uint32) (bool, error)) (map[uint8]*lane.StoredFloor, []uint8, error) {
	anchors, err := src.LaneFloorAnchors(ctx, 0)
	if err != nil {
		return nil, nil, errors.NewServiceError("listing the stored lane floor anchors", err)
	}

	picked := map[uint8]uint32{}

	// The anchors come newest first within each lane.
	for _, a := range anchors {
		if _, chosen := picked[a.Lane]; chosen || a.AnchorHeight >= below {
			continue
		}

		ok, err := isAncestor(ctx, a.AnchorBlockID)
		if err != nil {
			return nil, nil, err
		}

		if ok {
			picked[a.Lane] = a.AnchorBlockID
		}
	}

	floors := map[uint8]*lane.StoredFloor{}

	var gone []uint8

	for l, anchorID := range picked {
		f, err := src.LaneFloor(ctx, l, anchorID)
		if err != nil {
			return nil, nil, errors.NewServiceError("reading lane %d's floor at anchor block %d", l, anchorID, err)
		}

		if f == nil {
			gone = append(gone, l)

			continue
		}

		if f.SettlesNothing() {
			continue
		}

		floors[l] = f
	}

	return floors, gone, nil
}

func (c *floorCalc) isAncestor(ctx context.Context, blockID uint32) (bool, error) {
	if ok, cached := c.ancestor[blockID]; cached {
		return ok, nil
	}

	ok, err := c.src.CheckBlockIsAncestorOfBlock(ctx, []uint32{blockID}, &c.anchor)
	if err != nil {
		return false, errors.NewServiceError("checking whether block %d is an ancestor of floor anchor %s", blockID, c.anchor.String(), err)
	}

	c.ancestor[blockID] = ok

	return ok, nil
}

// stopHeight is the height the walk stops above: one below the oldest valid floor's anchor, so
// the walk proves every valid floor's anchor is on the chain, or none (-1) once it must reach
// genesis.
func (c *floorCalc) stopHeight() int64 {
	c.mu.Lock()
	toGenesis := c.toGenesis
	c.mu.Unlock()

	if toGenesis {
		return -1
	}

	lowest := c.below
	for _, f := range c.prev {
		lowest = min(lowest, int64(f.AnchorHeight)-1)
	}

	return lowest
}

// walk reads the anchor's chain from the anchor down, folding each block's rows into the lanes
// whose valid floor is anchored below it.
func (c *floorCalc) walk(ctx context.Context) error {
	for c.next > c.stopHeight() {
		from, next := c.from, c.next

		// Ask only for the headers down to where the walk stops now; a lane or an older row met on
		// the way can lower the stop, and the loop then reads on.
		headers, metas, err := c.src.GetBlockHeaders(ctx, &from, uint64(min(int64(floorWalkBatch), next-c.stopHeight()))) //nolint:gosec // next is above the stop
		if err != nil {
			return errors.NewServiceError("reading the headers below %s", from.String(), err)
		}

		if len(headers) == 0 || len(headers) != len(metas) {
			return errors.NewProcessingError("the headers below %s did not come back", from.String())
		}

		g, gCtx := errgroup.WithContext(ctx)
		g.SetLimit(floorReadConcurrency)

		budget := semaphore.NewWeighted(floorReadBudget)

		for i, h := range headers {
			m := metas[i]

			if *h.Hash() != from || int64(m.Height) != next || (m.Height > 0 && h.HashPrevBlock == nil) {
				_ = g.Wait()

				return errors.NewProcessingError("block %s at height %d breaks the walk at %s, height %d", h.Hash().String(), m.Height, from.String(), next)
			}

			if !m.MinedSet {
				_ = g.Wait()

				return errors.NewProcessingError("block %s at height %d on floor anchor %s's chain has not finished its mined step", h.Hash().String(), m.Height, c.anchor.String())
			}

			c.walked[m.ID] = m.Height

			weight := rowBytesEstimate(m.TxCount)
			if err = budget.Acquire(gCtx, weight); err != nil {
				if waitErr := g.Wait(); waitErr != nil {
					return waitErr
				}

				return err
			}

			g.Go(func() error {
				defer budget.Release(weight)

				return c.foldBlock(gCtx, h, m)
			})

			next--

			if m.Height > 0 {
				from = *h.HashPrevBlock
			}

			if next <= c.stopHeight() {
				break
			}
		}

		if err = g.Wait(); err != nil {
			return err
		}

		c.from, c.next = from, next
	}

	return nil
}

// foldBlock folds one walked block's rows into each lane whose valid floor is anchored below it,
// and into lanes with no valid floor, which it starts from position 1. The mined flag and generation
// must hold across the row read: a mined-again coinbase-only block may get its first row then.
func (c *floorCalc) foldBlock(ctx context.Context, h *model.BlockHeader, m *model.BlockHeaderMeta) error {
	// Batched headers do not carry the generation; read it before the rows, as the reader does.
	_, before, err := c.src.GetBlockHeader(ctx, h.Hash())
	if err != nil {
		return errors.NewServiceError("reading the metadata of block %d before its lane map rows", m.ID, err)
	}

	if before == nil || !before.MinedSet {
		return errors.NewProcessingError("block %d has not finished its mined step", m.ID)
	}

	rows, err := c.src.LaneMapRows(ctx, m.ID)
	if err != nil {
		return errors.NewServiceError("reading the lane map rows of block %d", m.ID, err)
	}

	_, after, err := c.src.GetBlockHeader(ctx, h.Hash())
	if err != nil {
		return errors.NewServiceError("reading the metadata of block %d after its lane map rows", m.ID, err)
	}

	if after == nil || !after.MinedSet || after.MinedSetGeneration != before.MinedSetGeneration {
		return errors.NewProcessingError("block %d changed its mined step while its lane map rows were read", m.ID)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	for _, r := range rows {
		f, hasFloor := c.prev[r.Lane]
		if hasFloor && m.Height <= f.AnchorHeight {
			continue
		}

		b, ok := c.builders[r.Lane]
		if !ok {
			if b, err = lane.NewFloorBuilder(r.Lane, nil); err != nil {
				return err
			}

			c.builders[r.Lane] = b
			// A lane with no valid floor needs every row of the lane on the chain.
			c.toGenesis = true
		}

		c.fold(b, m.ID, r)
	}

	return nil
}

// fold folds one row into its lane's builder. A row the builder refuses fails that lane alone: the
// builder keeps the error, and results returns it as the lane's Err. The caller holds c.mu or runs
// alone.
func (c *floorCalc) fold(b *lane.FloorBuilder, blockID uint32, r lane.MapRow) {
	c.folded[r.Lane] = true
	_ = b.Fold(blockID, r)
}

// foldOlder folds, for each lane with a valid floor, the rows of blocks at or below its anchor on
// the anchor's chain whose range ends above that floor. A floor this calculator wrote has none. A
// row whose block is below the walk sends the walk on down to that block, and one whose block is
// in the walked heights but was not walked is a fork's, so only the walk decides which rows are on
// the chain.
func (c *floorCalc) foldOlder(ctx context.Context) error {
	older := map[uint8][]lane.BlockMapRow{}
	heights := map[uint32]uint32{}

	bounds := make([]lane.RowsAbove, 0, len(c.prev))
	for l, f := range c.prev {
		bounds = append(bounds, lane.RowsAbove{Lane: l, Above: f.Position - 1, MaxHeight: f.AnchorHeight})
	}

	rows, err := c.src.LaneMapRowsEndingAboveFloors(ctx, bounds)
	if err != nil {
		return errors.NewServiceError("reading the rows of %d lanes ending above their floors", len(bounds), err)
	}

	for _, r := range rows {
		f, asked := c.prev[r.Lane]
		if !asked {
			return errors.NewProcessingError("lane %d row of block %d came back unasked for", r.Lane, r.BlockID)
		}

		older[r.Lane] = append(older[r.Lane], r)

		if _, walked := c.walked[r.BlockID]; walked || c.next < 0 {
			continue
		}

		h, known := heights[r.BlockID]
		if !known {
			blk, err := c.src.GetBlockByID(ctx, uint64(r.BlockID))
			if err != nil {
				return errors.NewServiceError("reading block %d, whose lane %d row ends above floor %d", r.BlockID, r.Lane, f.Position, err)
			}

			h = blk.Height
			heights[r.BlockID] = h
		}

		c.below = min(c.below, int64(h)-1)
	}

	if err := c.walk(ctx); err != nil {
		return err
	}

	for l, rows := range older {
		f := c.prev[l]

		for _, r := range rows {
			if h, onChain := c.walked[r.BlockID]; !onChain || h > f.AnchorHeight {
				continue
			}

			c.fold(c.builders[l], r.BlockID, r.MapRow)
		}
	}

	return nil
}

func (c *floorCalc) results() ([]ComputedFloor, error) {
	out := make([]ComputedFloor, 0, len(c.builders))

	for l, b := range c.builders {
		// A floor at position 1 for a lane whose rows are all on forks would send every later walk
		// down to those rows, as they end above it.
		if c.asked[l] && !c.folded[l] {
			continue
		}

		cf := ComputedFloor{Prev: c.prev[l]}

		f, err := b.Floor()
		if err != nil {
			cf.Floor.Lane, cf.Err = l, err
			out = append(out, cf)

			continue
		}

		cf.Floor, cf.Changed = f, true

		if cf.Prev != nil {
			same, err := lane.SameFloor(cf.Prev.Floor, f)
			if err != nil {
				return nil, errors.NewProcessingError("lane %d floor at anchor block %d", l, cf.Prev.AnchorBlockID, err)
			}

			cf.Changed = !same
		}

		out = append(out, cf)
	}

	slices.SortFunc(out, func(a, b ComputedFloor) int { return int(a.Lane) - int(b.Lane) })

	return out, nil
}
