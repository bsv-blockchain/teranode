package audit

import (
	"context"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// HeaderSource is the part of the blockchain store the chain walk reads. The best block is read
// past the store's response cache, so a block another process stored is seen.
type HeaderSource interface {
	GetBestBlockHeaderUncached(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	GetBlockHeadersByParentLinks(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
}

// ConversionRowOnly reports that rows are exactly the map row listing lane 255 position 1, the row
// the conversion's fill writes at genesis for the placeholder it gives a spender or a parent with no
// record.
func ConversionRowOnly(rows []lane.MapRow) (bool, error) {
	want, err := lane.BuildMapRows(lane.BackfillLane, roaring64.BitmapOf(lane.BackfillSlotSentinel))
	if err != nil || len(rows) != len(want) {
		return false, err
	}

	for i := range want {
		if same, sErr := lane.SameRow(rows[i], want[i]); sErr != nil || !same {
			return false, sErr
		}
	}

	return true, nil
}

// RowSource is the part of the blockchain store the rows check reads.
type RowSource interface {
	LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error)
}

// Tip is the best block when a walk read it.
type Tip struct {
	Hash   chainhash.Hash
	Height uint32
}

// walkBatch is the headers one parent-link read returns.
const walkBatch = 10_000

// BestTip reads the best block.
func BestTip(ctx context.Context, src HeaderSource) (Tip, error) {
	header, meta, err := src.GetBestBlockHeaderUncached(ctx)
	if err != nil {
		return Tip{}, errors.NewStorageError("could not read the best block", err)
	}

	return Tip{Hash: *header.Hash(), Height: meta.Height}, nil
}

// WalkMainChain reads the main chain from the best block down to fromHeight by parent links, and
// checks each header hashes to the parent hash of the one above it, so the chain is proved by its
// hashes rather than by the store's main-chain flag.
func WalkMainChain(ctx context.Context, src HeaderSource, fromHeight uint32) (*Chain, Tip, error) {
	tip, err := BestTip(ctx, src)
	if err != nil {
		return nil, Tip{}, err
	}

	if fromHeight > tip.Height {
		return nil, tip, errors.NewInvalidArgumentError("--from-height %d is above the best block at %d", fromHeight, tip.Height)
	}

	var (
		down   []Block
		expect = tip.Hash
	)

	for {
		next := expect

		headers, metas, err := src.GetBlockHeadersByParentLinks(ctx, &next, walkBatch)
		if err != nil {
			return nil, tip, errors.NewStorageError("could not read headers below %s", next, err)
		}

		if len(headers) == 0 || len(headers) != len(metas) {
			return nil, tip, errors.NewProcessingError("the chain below %s ends before height %d", next, fromHeight)
		}

		for i, h := range headers {
			if *h.Hash() != expect {
				return nil, tip, errors.NewProcessingError("header %s at height %d is not the parent %s the block above names", h.Hash(), metas[i].Height, expect)
			}

			down = append(down, Block{ID: metas[i].ID, Height: metas[i].Height, Hash: *h.Hash(), MinedSet: metas[i].MinedSet})

			if metas[i].Height <= fromHeight {
				blocks := make([]Block, len(down))
				for j := range down {
					blocks[len(down)-1-j] = down[j]
				}

				return NewChain(blocks, fromHeight), tip, nil
			}

			expect = *h.HashPrevBlock
		}
	}
}

// Compare reads every walked block's map rows, in rising height, and checks the positions queued
// for that block against them. It counts blocks with and without rows, and returns up to
// maxSamples findings by place. Positions are released block by block.
func Compare(ctx context.Context, src RowSource, t *Tally, maxSamples int) ([]Sample, error) {
	var (
		samples  []Sample
		seenRows bool
	)

	sample := func(s Sample) {
		if len(samples) < maxSamples {
			samples = append(samples, s)
		}
	}

	for _, b := range t.chain.Blocks {
		if err := ctx.Err(); err != nil {
			return samples, err
		}

		rows, err := src.LaneMapRows(ctx, b.ID)

		switch {
		case err != nil && errors.Is(err, errors.ErrProcessing):
			// The store refuses a block whose stored rows fail their check: a fault in the rows,
			// so the audit counts the block and its queued positions and goes on.
			seenRows = true
			t.Counts[BlocksBadRows]++
			sample(Sample{Height: b.Height, BlockID: b.ID, What: BlocksBadRows, Detail: err.Error()})

			for _, bm := range t.want[b.ID] {
				t.Counts[CoverBadRow] += int64(bm.GetCardinality()) //nolint:gosec // a lane's positions fit int64
			}

			delete(t.want, b.ID)

			continue
		case err != nil:
			return samples, errors.NewStorageError("could not read the map rows of block ID %d at height %d", b.ID, b.Height, err)
		}

		hasRows := len(rows) > 0
		if hasRows && b.Height == 0 {
			// A genesis holding only the conversion's placeholder row counts as a genesis without
			// rows, so blocks without rows above it still count as from before shadow.
			only, oErr := ConversionRowOnly(rows)
			if oErr != nil {
				return samples, oErr
			}

			hasRows = !only
		}

		want := t.want[b.ID]
		delete(t.want, b.ID)

		queued := false
		for _, bm := range want {
			queued = queued || !bm.IsEmpty()
		}

		// The rows the conversion writes, in the coinbase lane 254 and the conversion lane 255, can sit
		// on blocks from before shadow; only a row in lanes 0 to 253, which a mined step writes, marks
		// where shadow's blocks start. Below that, a block without rows is from before shadow.
		switch {
		case hasRows && (seenRows || !t.ConversionWrites || holdsSharedLane(rows)):
			seenRows = true
			t.Counts[BlocksWithRows]++
		case hasRows:
			t.Counts[BlocksReservedOnly]++
		case !seenRows && t.chain.FromHeight > 0:
			// A block below the walk may have rows, so these may be gaps; the report says so.
			t.Counts[BlocksBeforeWalk]++
		case !seenRows:
			t.Counts[BlocksBefore]++
		case t.ConversionWrites && b.MinedSet && !queued:
			// Its mined step ran and wrote no row, since none of its transactions held a lane 0 to 253
			// position (a block of only a coinbase, before coinbases took lane 254). The store holds no
			// position in it, so, as below the first with rows, the conversion numbers what it holds.
			t.Counts[BlocksGapNothingQueued]++
		default:
			t.Counts[BlocksGap]++

			if b.MinedSet {
				t.Counts[BlocksGapMined]++
				sample(Sample{Height: b.Height, BlockID: b.ID, What: BlocksGapMined})
			}
		}

		for l, bm := range want {
			taken, err := takenBy(rows, l)
			if err != nil {
				// A row that fails its check is a fault in the rows; the audit counts it and goes on.
				t.Counts[CoverBadRow] += int64(bm.GetCardinality()) //nolint:gosec // a lane's positions fit int64
				sample(Sample{Height: b.Height, BlockID: b.ID, Lane: l, What: CoverBadRow})

				continue
			}

			it := bm.Iterator()
			for it.HasNext() {
				p := it.Next()

				switch {
				case len(rows) == 0:
					t.Counts[CoverNoRows]++
				case taken(p):
					t.Counts[CoverCovered]++
				default:
					t.Counts[CoverMissed]++
					sample(Sample{Height: b.Height, BlockID: b.ID, Lane: l, Position: p, What: CoverMissed})
				}
			}
		}
	}

	return samples, nil
}

// holdsSharedLane reports whether rows hold a row in lanes 0 to 253, the lanes leases grant.
func holdsSharedLane(rows []lane.MapRow) bool {
	for _, r := range rows {
		if r.Lane < lane.CoinbaseLane {
			return true
		}
	}

	return false
}

// takenBy returns whether the rows of lane l list a position.
func takenBy(rows []lane.MapRow, l uint8) (func(uint64) bool, error) {
	var checks []func(uint64) bool

	for _, r := range rows {
		if r.Lane != l {
			continue
		}

		// The store checked the row when it read it; Check here parses its hole data once.
		holes, err := r.Check()
		if err != nil {
			return nil, err
		}

		row := r
		checks = append(checks, func(p uint64) bool {
			ok, err := row.Taken(p, holes)
			return err == nil && ok
		})
	}

	return func(p uint64) bool {
		for _, taken := range checks {
			if taken(p) {
				return true
			}
		}

		return false
	}, nil
}
