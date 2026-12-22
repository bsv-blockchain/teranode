package teranodecli

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

// What a run that writes does on utxoset, after the scan and before the audit's verdict:
//
//  1. It repairs rows (repairRows): a block whose rows miss a lane 0 to 253 position the store says
//     it took gets that position added. Hetzner mainnet holds blocks whose lane 8 rows a
//     late-November build wrote short, and coinbases stored before coinbases took lane 254.
//  2. It numbers (the manifest, as --count-only writes it) and records the segment, so every lane 255
//     value it then writes lies inside a recorded segment.
//  3. It writes every block's lane 255 row, then every lane 254 row of a coinbase it gives a
//     position, in batches of blocks. No position is written before every row is.
//  4. It writes the positions the position files hold on the rows of tx_ident, tx_mined,
//     preserved_parent and spend_journal that hold none: the manifest's, each coinbase's lane 254
//     one, and each one copied from another row; then the unspent outputs' positions, and the parent
//     copies it can.
//
// Every step writes only what is missing, so a run killed at any point and run again resumes: a
// recorded segment is written again from its manifest, never numbered afresh. A run that wrote
// then audits the written store in the same invocation and records the segment complete
// (runLaneConversion).

// conversionWriteBlocks is how many manifest blocks one InsertLaneConversionBlocks call records. A
// variable so a test can lower it.
var conversionWriteBlocks = 10_000

// conversionRowBatch is how many blocks one lane map batch call writes. A variable so a test can
// lower it.
var conversionRowBatch = 1_000

// conversionRowCalls is how many lane map batch calls run at once.
const conversionRowCalls = 4

// conversionRowProgress is how many blocks a row write passes between its progress lines.
const conversionRowProgress = 100_000

// laneMapAddTimeout bounds one lane map addition or batch, its lock waits included, so a lock
// another database session holds fails the run, which the next run resumes, rather than hanging it.
var laneMapAddTimeout = 2 * time.Minute

// addLaneMapPositions is src.AddLaneMapPositions under laneMapAddTimeout.
func addLaneMapPositions(ctx context.Context, src laneConversionChain, blockID uint32, l uint8, positions *roaring64.Bitmap) (uint64, uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, laneMapAddTimeout)
	defer cancel()

	return src.AddLaneMapPositions(ctx, blockID, l, positions)
}

// writeLaneMapBatch is src.WriteLaneMapBatch in union mode under laneMapAddTimeout: each block's
// rows of the lanes given become the union of what they list and the given positions.
func writeLaneMapBatch(ctx context.Context, src laneConversionChain, blocks []lane.BlockRowSet) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, laneMapAddTimeout)
	defer cancel()

	return src.WriteLaneMapBatch(ctx, lane.RowsUnion, blocks)
}

// writeLaneRows writes the rows build gives for each of n blocks, conversionRowBatch blocks a call and
// up to conversionRowCalls calls at once, and returns how many blocks it changed. Each block must be
// listed once. Rows are built as their call is made, and a progress line for lane l goes out every
// conversionRowProgress blocks. A call that fails stops the rest, and the calls made stay.
func writeLaneRows(ctx context.Context, src laneConversionChain, n int, l uint8, build func(i int) (lane.BlockRowSet, error), out io.Writer) (int64, error) {
	var (
		changed, done atomic.Int64
		outMu         sync.Mutex
	)

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(conversionRowCalls)

	for start := 0; start < n && gctx.Err() == nil; start += conversionRowBatch {
		end := min(start+conversionRowBatch, n)
		sets := make([]lane.BlockRowSet, 0, end-start)

		for i := start; i < end; i++ {
			set, err := build(i)
			if err != nil {
				_ = g.Wait()
				return changed.Load(), err
			}

			sets = append(sets, set)
		}

		g.Go(func() error {
			wrote, err := writeLaneMapBatch(gctx, src, sets)
			if err != nil {
				return err
			}

			changed.Add(int64(wrote))

			if before, after := done.Load(), done.Add(int64(len(sets))); before/conversionRowProgress != after/conversionRowProgress {
				outMu.Lock()
				_, _ = fmt.Fprintf(out, "write: lane %d rows: %d of %d blocks done\n", l, after, n)
				outMu.Unlock()
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return changed.Load(), err
	}

	return changed.Load(), ctx.Err()
}

// coinbaseFillBlocks is how many blocks fillCoinbaseRows reads at once.
const coinbaseFillBlocks = 16

// coinbaseFillProgress is how many blocks fillCoinbaseRows checks between its progress lines.
const coinbaseFillProgress = 100_000

// coinbaseFill is what fillCoinbaseRows found: blocks whose rows already list a lane 254 position,
// blocks it added one to (or would add one to, when it wrote nothing), and blocks it left because
// their mined step has not run, which writes their rows itself.
type coinbaseFill struct{ present, added, left int64 }

// fillCoinbaseRows gives each main-chain block except the one with ID 0 whose rows hold no lane 254
// position the row that lists its own ID, the position of its coinbase. A block whose mined step has not run is left, since that step writes its
// rows. It reads the blocks' rows 16 at a time, then writes the rows it found missing in batches
// (writeLaneRows), which keep the block's other rows and write nothing on a repeat. Any read or
// write error stops the run, and the batches already written stay. With write false it reads only.
func fillCoinbaseRows(ctx context.Context, src laneConversionChain, blocks []audit.Block, write bool, out io.Writer) (coinbaseFill, error) {
	var (
		present, added, left, checked atomic.Int64
		outMu                         sync.Mutex
		need                          []audit.Block
	)

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(coinbaseFillBlocks)

	for _, b := range blocks {
		if b.ID == 0 {
			continue
		}

		if gctx.Err() != nil {
			break
		}

		g.Go(func() error {
			missing, err := coinbaseRowMissing(gctx, src, b, &present, &left)
			if err != nil {
				return err
			}

			if missing {
				if write {
					outMu.Lock()
					need = append(need, b)
					outMu.Unlock()
				} else {
					added.Add(1)
				}
			}

			if n := checked.Add(1); n%coinbaseFillProgress == 0 {
				outMu.Lock()
				_, _ = fmt.Fprintf(out, "coinbase rows: checked %d of %d blocks\n", n, len(blocks))
				outMu.Unlock()
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return coinbaseFill{}, err
	}

	// The loop above stops early on a cancelled context, which g.Wait may not report.
	if err := ctx.Err(); err != nil {
		return coinbaseFill{}, err
	}

	if len(need) > 0 {
		slices.SortFunc(need, func(a, b audit.Block) int { return cmp.Compare(a.ID, b.ID) })

		changed, err := writeLaneRows(ctx, src, len(need), lane.CoinbaseLane, func(i int) (lane.BlockRowSet, error) {
			rows, rErr := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(uint64(need[i].ID)))
			return lane.BlockRowSet{BlockID: need[i].ID, Rows: rows}, rErr
		}, out)
		if err != nil {
			return coinbaseFill{}, errors.NewStorageError("could not add the coinbase rows of %d blocks", len(need), err)
		}

		added.Add(changed)
		present.Add(int64(len(need)) - changed)
	}

	fill := coinbaseFill{present: present.Load(), added: added.Load(), left: left.Load()}

	verb := "added"
	if !write {
		verb = "would be added"
	}

	_, _ = fmt.Fprintf(out, "coinbase rows: %d blocks already list their coinbase, %d %s, %d left for the mined step\n", fill.present, fill.added, verb, fill.left)

	return fill, nil
}

// coinbaseRowMissing reads one block's rows and reports whether the block needs its coinbase row. A
// block that lists a lane 254 position is counted in present, and a block whose mined step has not
// run in left.
func coinbaseRowMissing(ctx context.Context, src laneConversionChain, b audit.Block, present, left *atomic.Int64) (bool, error) {
	readCtx, cancel := context.WithTimeout(ctx, laneMapAddTimeout)
	defer cancel()

	rows, err := src.LaneMapRows(readCtx, b.ID)
	if err != nil {
		return false, errors.NewStorageError("could not read the map rows of block ID %d at height %d", b.ID, b.Height, err)
	}

	if slices.ContainsFunc(rows, func(r lane.MapRow) bool { return r.Lane == lane.CoinbaseLane }) {
		present.Add(1)
		return false, nil
	}

	if !b.MinedSet {
		left.Add(1)
		return false, nil
	}

	return true, nil
}

// databaseFreeDisk reads the free disk of the database the coin step writes to. A variable so a
// test, whose database has no disk of its own to read, can replace it.
var databaseFreeDisk = utxoset.DatabaseFreeDisk

// utxosetConversionWriter is the utxoset store's writer.
type utxosetConversionWriter struct{ pool *pgxpool.Pool }

func (w utxosetConversionWriter) WriteRecords(ctx context.Context, source utxoset.CoinSource, out io.Writer) (utxoset.LaneWriteCounts, int64, error) {
	return utxoset.WriteLaneRecordPositions(ctx, w.pool, source, out)
}

func (w utxosetConversionWriter) FillParentCopies(ctx context.Context, sentinelRow func(context.Context) error) (utxoset.ParentCopyFill, error) {
	return utxoset.FillLaneParentCopies(ctx, w.pool, sentinelRow)
}

func (w utxosetConversionWriter) WriteCoins(ctx context.Context, source utxoset.CoinSource, out io.Writer) (int64, error) {
	return utxoset.WriteLaneCoinPositions(ctx, w.pool, source, utxoset.CoinWriteOptions{
		MinFree: utxoset.LaneCoinMinFree, FreeDisk: databaseFreeDisk(w.pool), Out: out,
	})
}

func (w utxosetConversionWriter) RecoverCoinStep(ctx context.Context, out io.Writer) error {
	return utxoset.RecoverLaneCoinStep(ctx, w.pool, out)
}

// asDryRunRows is src as dryRunRows, which can list rows a run would write without writing them.
func asDryRunRows(src laneConversionChain) *dryRunRows {
	if d, ok := src.(*dryRunRows); ok {
		return d
	}

	return &dryRunRows{laneConversionChain: src}
}

// repairRows adds to each walked main-chain block's rows the lane 0 to 253 positions the store says
// it took and its rows miss (audit.Tally.Repairs), and prints one "repair:" line per block and lane
// with the positions its rows listed before and after. A run that writes adds them
// (AddLaneMapPositions); otherwise they are listed in view, so the audit counts the block as a run
// leaves it. A block whose stored rows fail their check is left to the audit, which counts it as a
// fault. A position another main-chain block's rows already list in that lane is never added, since
// each position belongs to one transaction: the run stops instead. It returns how many block lanes
// it repaired.
func repairRows(ctx context.Context, src laneConversionChain, view *dryRunRows, chain *audit.Chain, tally *audit.Tally, write bool, out io.Writer) (int, error) {
	repairs := tally.Repairs()
	if len(repairs) == 0 {
		return 0, nil
	}

	lanes := map[uint8]bool{}
	for _, byLane := range repairs {
		for l := range byLane {
			lanes[l] = true
		}
	}

	// Every walked block's rows in the repaired lanes, and those of the repaired blocks by block. A
	// block whose rows fail their check may list a position a repair would add elsewhere, so with any
	// such block the repairs are only listed, and the audit's fault for those rows stops the run.
	listed := map[uint8]*roaring64.Bitmap{}
	unchecked := 0
	taken := map[uint32]map[uint8]*roaring64.Bitmap{}

	for _, b := range chain.Blocks {
		rows, err := src.LaneMapRows(ctx, b.ID)
		if err != nil {
			if errors.Is(err, errors.ErrProcessing) {
				unchecked++
				continue
			}

			return 0, errors.NewStorageError("could not read the map rows of block ID %d at height %d", b.ID, b.Height, err)
		}

		byLane, err := rowPositions(rows)
		if err != nil {
			unchecked++
			continue
		}

		if _, ok := repairs[b.ID]; ok {
			taken[b.ID] = byLane
		}

		for l, bm := range byLane {
			if !lanes[l] {
				continue
			}

			if have := listed[l]; have != nil {
				have.Or(bm)
			} else {
				listed[l] = bm.Clone()
			}
		}
	}

	// Every repair is planned and checked before any is written, so a clash leaves the rows as they were.
	type repair struct {
		block   audit.Block
		lane    uint8
		missing *roaring64.Bitmap
		before  uint64
	}

	var plan []repair

	for _, b := range chain.Blocks {
		byLane, ok := repairs[b.ID]
		if !ok {
			continue
		}

		have, ok := taken[b.ID]
		if !ok {
			continue
		}

		for _, l := range slices.Sorted(maps.Keys(byLane)) {
			missing := byLane[l].Clone()
			if own := have[l]; own != nil {
				missing.AndNot(own)
			}

			if missing.IsEmpty() {
				continue
			}

			if other := listed[l]; other != nil && other.Intersects(missing) {
				clash := roaring64.And(other, missing)

				return 0, errors.NewProcessingError("block %s at height %d: the store holds %d lane %d positions its rows miss that another main-chain block's rows already list, or another block's repair adds, position %d first; nothing was repaired",
					b.Hash, b.Height, clash.GetCardinality(), l, clash.Minimum())
			}

			// A later block missing the same position is then refused.
			if listed[l] == nil {
				listed[l] = roaring64.New()
			}

			listed[l].Or(missing)

			before := uint64(0)
			if own := have[l]; own != nil {
				before = own.GetCardinality()
			}

			plan = append(plan, repair{block: b, lane: l, missing: missing, before: before})
		}
	}

	if unchecked > 0 {
		write = false
	}

	for i, r := range plan {
		before, after := r.before, r.before+r.missing.GetCardinality()

		if write {
			var err error
			if before, after, err = addLaneMapPositions(ctx, src, r.block.ID, r.lane, r.missing); err != nil {
				return i, err
			}
		} else {
			view.add(r.block.ID, r.lane, r.missing)
		}

		_, _ = fmt.Fprintf(out, "repair: block %s at height %d lane %d: %d positions listed before, %d after\n", r.block.Hash, r.block.Height, r.lane, before, after)
	}

	return len(plan), nil
}

// rowPositions is the positions rows list, by lane.
func rowPositions(rows []lane.MapRow) (map[uint8]*roaring64.Bitmap, error) {
	out := map[uint8]*roaring64.Bitmap{}

	for _, r := range rows {
		p, err := r.Positions()
		if err != nil {
			return nil, err
		}

		if have := out[r.Lane]; have != nil {
			have.Or(p)
		} else {
			out[r.Lane] = p
		}
	}

	return out, nil
}

// writeConversion makes a run's writes and returns how many rows and lane map additions it wrote;
// none means the store holds every write already, and the run goes on to complete the segment. The
// map rows go first, every lane 255 row and then every lane 254 row, so no record holds a position
// its block's rows do not list. Then come the records' and journal rows' positions, the unspent
// outputs (the coin step), and parent copies.
func writeConversion(ctx context.Context, src laneConversionChain, w laneConversionWriter, plan segmentPlan, index *backfill.SourceIndex,
	chain *audit.Chain, tally *audit.Tally, work string, opts laneConversionOptions, out io.Writer) (int64, error) {
	var wrote int64

	m, err := conversionManifest(ctx, src, plan, index, chain, tally, work, opts, out)
	if err != nil {
		return 0, err
	}

	if m != nil {
		defer func() { _ = m.Close() }()
	}

	// The position files are built when there is a numbering, a coinbase to number or a position to
	// copy, in the work directory, before this function writes any lane row or position: a run killed
	// while it builds them leaves the manifest and its recorded segment, and any block row the repair
	// (repairRows) wrote before, all of which the next run resumes or finds in place.
	var coins *backfill.PositionFiles

	anyFills, err := hasCopyFills(ctx, index)
	if err != nil {
		return 0, err
	}

	if m != nil || anyFills || tally.Counts[audit.NumberCoinbase] > 0 {
		if coins, err = backfill.WritePositionFiles(ctx, filepath.Join(work, "positions"), m, index); err != nil {
			return 0, err
		}
	}

	if m != nil {
		n, wErr := writeManifest(ctx, src, m, index.SeededBlocks(), out)
		wrote += n

		if wErr != nil {
			return wrote, wErr
		}
	}

	n, err := writeCoinbases(ctx, src, index, out)
	wrote += n

	if err != nil {
		return wrote, err
	}

	if coins != nil {
		// Every row is in place: a record's position is written only once the rows of its block list it.
		counts, none, rErr := w.WriteRecords(ctx, coinSource(coins), out)
		wrote += sumCounts(counts)

		if rErr != nil {
			return wrote, rErr
		}

		_, _ = fmt.Fprintf(out, "write: positions on rows: %s; %d transactions with a row and no position are in no position file\n", formatCounts(counts), none)

		// The scan judged every row, so each transaction without a position is in a position file.
		if none > 0 {
			return wrote, errors.NewProcessingError("%d transactions have a row with no position and are in no position file; everything else of the records was written, the unspent outputs were not, and the conversion is not complete", none)
		}

		written, cErr := w.WriteCoins(ctx, coinSource(coins), out)
		wrote += written

		if cErr != nil {
			return wrote, cErr
		}

		_, _ = fmt.Fprintf(out, "write: %d unspent outputs took their transaction's position\n", written)
	}

	// A run stopped after its last coin write, before putting max_wal_size back, leaves the next run
	// no coin to write, so it is recovered here too.
	if err = w.RecoverCoinStep(ctx, out); err != nil {
		return wrote, err
	}

	// A parent with no rows gets lane 255 position 1, covered by the genesis row the scan's fill
	// writes for a spent slot too.
	fill, err := w.FillParentCopies(ctx, backfillSentinelRow(src, chain))
	if err != nil {
		return wrote, err
	}

	wrote += fill.Written
	_, _ = fmt.Fprintf(out, "write: parent copies written %d rows; transactions whose copy holds lane 255 position 1 for a parent with no rows %d, once per table; not written: a parent's rows hold no position %d, a parent's rows hold different positions %d, inpoints unreadable %d\n",
		fill.Written, fill.Marked, fill.ParentNoPosition, fill.ParentsDiffer, fill.InpointsFaulty)

	return wrote, nil
}

// coinSource loads one partition's positions from the position files: the manifest's, each
// unpositioned coinbase's lane 254 one, and each position copied between rows. The files hold every
// partition, so the leaf rule stays the store's.
func coinSource(files *backfill.PositionFiles) utxoset.CoinSource {
	return func(ctx context.Context, leaf int16) (utxoset.CoinPositions, error) {
		positions, err := files.Load(ctx, func(firstByte byte) bool { return utxoset.LeafFor([]byte{firstByte}) == leaf })
		if err != nil {
			return nil, err
		}

		return positions, nil
	}
}

// errFillFound stops hasCopyFills at the first fill.
var errFillFound = errors.NewProcessingError("a fill is found")

// hasCopyFills reports whether the index holds a position to copy between rows.
func hasCopyFills(ctx context.Context, index *backfill.SourceIndex) (bool, error) {
	err := index.CopyFills(ctx, func(chainhash.Hash, uint64) error { return errFillFound })
	if errors.Is(err, errFillFound) {
		return true, nil
	}

	return false, err
}

// conversionManifest is the manifest whose positions the run writes, its segment recorded: the
// recorded segment's when the run resumes one, a new numbering when the scan found transactions to
// number, and nil when there is nothing to number.
func conversionManifest(ctx context.Context, src laneConversionChain, plan segmentPlan, index *backfill.SourceIndex,
	chain *audit.Chain, tally *audit.Tally, work string, opts laneConversionOptions, out io.Writer) (*backfill.Manifest, error) {
	numbered := tally.Counts[audit.NumberInBlock] + tally.Counts[audit.NumberInSuffix]

	switch {
	case plan.resume != nil && numbered == 0:
		// Every transaction the recorded manifest numbers holds its position, and its rows went in
		// before it (writeManifest), so nothing of the manifest is left to write.
		return nil, nil
	case plan.resume != nil:
	case tally.Counts[audit.NumberInBlock]+tally.Counts[audit.NumberInSuffix] > 0:
		seg, _, err := numberManifest(ctx, opts, plan.header, index, chain, work, out)
		if err != nil {
			return nil, err
		}

		// Recorded before any position is written, so every lane 255 value a killed run leaves lies
		// inside a recorded segment, and the next run resumes it.
		if err = src.InsertLaneConversionSegment(ctx, seg); err != nil {
			return nil, err
		}

		_, _ = fmt.Fprintf(out, "recorded conversion segment %d: positions %d to %d, best block %s, manifest %s\n", seg.ID, seg.First, seg.Last, seg.SourceTipHash, seg.ManifestDigest)
		plan.resume = &seg
	default:
		return nil, nil
	}

	m, err := backfill.OpenManifest(opts.manifest)
	if err != nil {
		return nil, errors.NewProcessingError("conversion segment %d is recorded and its manifest %s is needed to write its positions", plan.resume.ID, opts.manifest, err)
	}

	if err = checkManifestHeader(opts.manifest, m, plan.header); err != nil {
		_ = m.Close()
		return nil, err
	}

	got, err := m.Segment()
	if err == nil && got != *plan.resume {
		err = errors.NewProcessingError("manifest %s gives segment %d with digest %s; the recorded segment %d has digest %s", opts.manifest, got.ID, got.ManifestDigest, plan.resume.ID, plan.resume.ManifestDigest)
	}

	if err != nil {
		_ = m.Close()
		return nil, err
	}

	return m, nil
}

// writeManifest records the manifest's blocks with the segment, then writes each block's lane 255
// row in batches (writeLaneRows), tagged seeded for a block in seeded. It writes no position: a
// record's position is written once every row is.
func writeManifest(ctx context.Context, src laneConversionChain, m *backfill.Manifest, seeded *roaring.Bitmap, out io.Writer) (int64, error) {
	blocks := m.Blocks()

	seg, err := m.Segment()
	if err != nil {
		return 0, err
	}

	for start := 0; start < len(blocks); start += conversionWriteBlocks {
		if err = src.InsertLaneConversionBlocks(ctx, seg.ID, blocks[start:min(start+conversionWriteBlocks, len(blocks))]); err != nil {
			return 0, err
		}
	}

	rows, err := writeLaneRows(ctx, src, len(blocks), lane.BackfillLane, func(i int) (lane.BlockRowSet, error) {
		b := blocks[i]

		bm := roaring64.New()
		bm.AddRange(b.First, b.First+b.Count)

		built, bErr := lane.BuildMapRows(lane.BackfillLane, bm)
		if bErr == nil && seeded.Contains(b.BlockID) {
			built, bErr = seededRange(built)
		}

		return lane.BlockRowSet{BlockID: b.BlockID, Rows: built}, bErr
	}, out)
	if err != nil {
		return rows, err
	}

	_, _ = fmt.Fprintf(out, "write: segment %d lane %d rows added to %d of %d blocks\n", seg.ID, lane.BackfillLane, rows, len(blocks))

	return rows, nil
}

// seededRange tags the one range row of a seeded block as the seeder does (lane.RowTagSeededRange),
// and refuses rows that are not one range, which the tag cannot describe.
func seededRange(built []lane.MapRow) ([]lane.MapRow, error) {
	if len(built) != 1 || built[0].Tag != lane.RowTagRange {
		return nil, errors.NewProcessingError("the rows of a seeded block's lane are not one range row: %d rows", len(built))
	}

	built[0].Tag = lane.RowTagSeededRange

	return built, nil
}

// writeCoinbases adds the lane 254 row, which lists the block's ID, to each block that has a
// coinbase the scan found without a position, in batches (writeLaneRows); a block a seeded copy
// places the coinbase in gets the seeded tag. It writes no position.
func writeCoinbases(ctx context.Context, src laneConversionChain, index *backfill.SourceIndex, out io.Writer) (int64, error) {
	seeded := index.SeededBlocks()

	var (
		ids  []uint32
		seen = map[uint32]struct{}{}
	)

	err := index.Coinbases(ctx, func(_ chainhash.Hash, blockID uint32) error {
		if _, err := backfill.CoinbasePosition(blockID); err != nil {
			return err
		}

		// Two coinbases can name one block, whose row is written once.
		if _, ok := seen[blockID]; !ok {
			seen[blockID] = struct{}{}
			ids = append(ids, blockID)
		}

		return nil
	})
	if err != nil || len(ids) == 0 {
		return 0, err
	}

	slices.Sort(ids)

	rows, err := writeLaneRows(ctx, src, len(ids), lane.CoinbaseLane, func(i int) (lane.BlockRowSet, error) {
		built, bErr := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(uint64(ids[i])))
		if bErr == nil && seeded.Contains(ids[i]) {
			built, bErr = seededRange(built)
		}

		return lane.BlockRowSet{BlockID: ids[i], Rows: built}, bErr
	}, out)
	if err != nil {
		return rows, err
	}

	_, _ = fmt.Fprintf(out, "write: lane %d rows added to %d of %d blocks that hold a coinbase without a position\n", lane.CoinbaseLane, rows, len(ids))

	return rows, nil
}

func sumCounts(c utxoset.LaneWriteCounts) int64 {
	var n int64
	for _, v := range c {
		n += v
	}

	return n
}

func formatCounts(c utxoset.LaneWriteCounts) string {
	s := ""
	for _, table := range slices.Sorted(maps.Keys(c)) {
		if s != "" {
			s += ", "
		}

		s += fmt.Sprintf("%s %d", table, c[table])
	}

	if s == "" {
		return "none"
	}

	return s
}

// dryRunWrites prints what a run that writes would write, from the scan's counts, and records
// nothing.
func dryRunWrites(tally *audit.Tally, plan segmentPlan, out io.Writer) error {
	if r := plan.resume; r != nil {
		_, _ = fmt.Fprintf(out, "dry run: a run would write what recorded conversion segment %d, positions %d to %d, still lacks, from its manifest, then audit the written store and complete the segment. Nothing written\n",
			r.ID, r.First, r.Last)

		return nil
	}

	_, _ = fmt.Fprintf(out, "dry run: a run would number %d transactions in main-chain blocks and %d in the suffix as segment %d from position %d, give %d coinbases their lane %d position, copy positions to rows without one and write the parent copies it can, then audit the written store and complete the segment. Nothing written\n",
		tally.Counts[audit.NumberInBlock], tally.Counts[audit.NumberInSuffix], plan.header.Segment, plan.header.First, tally.Counts[audit.NumberCoinbase], lane.CoinbaseLane)

	return nil
}

// add lists positions a run would add to a block's rows of one lane.
func (d *dryRunRows) add(blockID uint32, l uint8, positions *roaring64.Bitmap) {
	if d.extra == nil {
		d.extra = map[uint32]map[uint8]*roaring64.Bitmap{}
	}

	if d.extra[blockID] == nil {
		d.extra[blockID] = map[uint8]*roaring64.Bitmap{}
	}

	if have := d.extra[blockID][l]; have != nil {
		have.Or(positions)
	} else {
		d.extra[blockID][l] = positions.Clone()
	}
}

// withExtra returns a block's rows with the positions add listed for it folded in, lane by lane.
func (d *dryRunRows) withExtra(blockID uint32, rows []lane.MapRow) ([]lane.MapRow, error) {
	extra := d.extra[blockID]
	if len(extra) == 0 {
		return rows, nil
	}

	taken, err := rowPositions(rows)
	if err != nil {
		return nil, err
	}

	for l, bm := range extra {
		if have := taken[l]; have != nil {
			have.Or(bm)
		} else {
			taken[l] = bm.Clone()
		}
	}

	var out []lane.MapRow

	for _, l := range slices.Sorted(maps.Keys(taken)) {
		built, bErr := lane.BuildMapRows(l, taken[l])
		if bErr != nil {
			return nil, bErr
		}

		out = append(out, built...)
	}

	return out, nil
}
