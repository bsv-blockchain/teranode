package teranodecli

import (
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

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
//  3. Block by block, it adds the block's lane 255 row, then writes its numbered transactions'
//     positions on their rows. It gives each coinbase without a position its lane 254 row, then its
//     position; copies a position a transaction holds on one row to its rows without one; writes
//     the unspent outputs' positions; and writes the parent copies it can.
//
// Every step writes only what is missing, so a run killed at any point and run again resumes: a
// recorded segment is written again from its manifest, never numbered afresh. The run then stops;
// a second run audits the written store and records the segment complete.

// conversionWriteBlocks is how many manifest blocks' rows, then positions, one write step covers. A
// variable so a test can lower it.
var conversionWriteBlocks = 10_000

// conversionFillBatch is how many copy fills the run holds and writes at a time.
var conversionFillBatch = 100_000

// laneMapAddTimeout bounds one lane map addition, its lock waits included, so a lock another
// database session holds fails the run, which the next run resumes, rather than hanging it.
var laneMapAddTimeout = 2 * time.Minute

// addLaneMapPositions is src.AddLaneMapPositions under laneMapAddTimeout.
func addLaneMapPositions(ctx context.Context, src laneConversionChain, blockID uint32, l uint8, positions *roaring64.Bitmap) (uint64, uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, laneMapAddTimeout)
	defer cancel()

	return src.AddLaneMapPositions(ctx, blockID, l, positions)
}

// coinbaseFillBlocks is how many blocks fillCoinbaseRows reads and writes at once.
const coinbaseFillBlocks = 16

// coinbaseFillProgress is how many blocks fillCoinbaseRows checks between its progress lines.
const coinbaseFillProgress = 100_000

// coinbaseFill is what fillCoinbaseRows found: blocks whose rows already list a lane 254 position,
// blocks it added one to (or would add one to, when it wrote nothing), and blocks it left because
// their mined step has not run, which writes their rows itself.
type coinbaseFill struct{ present, added, left int64 }

// fillCoinbaseRows gives each main-chain block except the one with ID 0 whose rows hold no lane 254
// position the row that lists its own ID, the position of its coinbase. A block whose mined step has not run is left, since that step writes its
// rows. Each addition keeps the block's other rows and does nothing on a repeat
// (addLaneMapPositions). Any read or write error stops the run, and the blocks already written stay.
// With write false it reads only.
func fillCoinbaseRows(ctx context.Context, src laneConversionChain, blocks []audit.Block, write bool, out io.Writer) (coinbaseFill, error) {
	var (
		present, added, left, checked atomic.Int64
		outMu                         sync.Mutex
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
			err := fillCoinbaseRow(gctx, src, b, write, &present, &added, &left)
			if err != nil {
				return err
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

	fill := coinbaseFill{present: present.Load(), added: added.Load(), left: left.Load()}

	verb := "added"
	if !write {
		verb = "would be added"
	}

	_, _ = fmt.Fprintf(out, "coinbase rows: %d blocks already list their coinbase, %d %s, %d left for the mined step\n", fill.present, fill.added, verb, fill.left)

	return fill, nil
}

// fillCoinbaseRow is fillCoinbaseRows for one block, adding to the counts.
func fillCoinbaseRow(ctx context.Context, src laneConversionChain, b audit.Block, write bool, present, added, left *atomic.Int64) error {
	readCtx, cancel := context.WithTimeout(ctx, laneMapAddTimeout)
	defer cancel()

	rows, err := src.LaneMapRows(readCtx, b.ID)
	if err != nil {
		return errors.NewStorageError("could not read the map rows of block ID %d at height %d", b.ID, b.Height, err)
	}

	if slices.ContainsFunc(rows, func(r lane.MapRow) bool { return r.Lane == lane.CoinbaseLane }) {
		present.Add(1)
		return nil
	}

	if !b.MinedSet {
		left.Add(1)
		return nil
	}

	if write {
		before, after, addErr := addLaneMapPositions(ctx, src, b.ID, lane.CoinbaseLane, roaring64.BitmapOf(uint64(b.ID)))
		if addErr != nil {
			return errors.NewStorageError("could not add the coinbase row of block ID %d at height %d", b.ID, b.Height, addErr)
		}

		if after == before {
			present.Add(1)
			return nil
		}
	}

	added.Add(1)

	return nil
}

// utxosetConversionWriter is the utxoset store's writer.
type utxosetConversionWriter struct{ pool *pgxpool.Pool }

func (w utxosetConversionWriter) WritePositions(ctx context.Context, items []utxoset.LanePosition) (utxoset.LaneWriteCounts, error) {
	return utxoset.WriteLanePositions(ctx, w.pool, items)
}

func (w utxosetConversionWriter) FillParentCopies(ctx context.Context, sentinelRow func(context.Context) error) (utxoset.ParentCopyFill, error) {
	return utxoset.FillLaneParentCopies(ctx, w.pool, sentinelRow)
}

func (w utxosetConversionWriter) WriteCoins(ctx context.Context, source utxoset.CoinSource, out io.Writer) (int64, error) {
	return utxoset.WriteLaneCoinPositions(ctx, w.pool, source, utxoset.CoinWriteOptions{
		MinFree: utxoset.LaneCoinMinFree, FreeDisk: utxoset.DatabaseFreeDisk(w.pool), Out: out,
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
// records and journal rows go first, then the unspent outputs (the coin step), then parent copies.
func writeConversion(ctx context.Context, src laneConversionChain, w laneConversionWriter, plan segmentPlan, index *backfill.SourceIndex,
	chain *audit.Chain, tally *audit.Tally, work string, opts laneConversionOptions, out io.Writer) (int64, error) {
	var wrote int64

	m, err := conversionManifest(ctx, src, plan, index, chain, tally, work, opts, out)
	if err != nil {
		return 0, err
	}

	if m != nil {
		defer func() { _ = m.Close() }()

		n, wErr := writeManifest(ctx, src, w, m, out)
		if wErr != nil {
			return wrote, wErr
		}

		wrote += n
	}

	n, err := writeCoinbases(ctx, src, w, index, out)
	if err != nil {
		return wrote, err
	}

	wrote += n

	// Written a batch at a time: a run killed mid coin step leaves a fill for every transaction whose
	// records it numbered, hundreds of millions on mainnet.
	var (
		fills      = make([]utxoset.LanePosition, 0, conversionFillBatch)
		filled     int64
		fillCounts = utxoset.LaneWriteCounts{}
	)

	flushFills := func() error {
		if len(fills) == 0 {
			return nil
		}

		counts, wErr := w.WritePositions(ctx, fills)
		if wErr != nil {
			return wErr
		}

		for table, n := range counts {
			fillCounts[table] += n
		}

		wrote += sumCounts(counts)
		filled += int64(len(fills))
		fills = fills[:0]

		return nil
	}

	if err = index.CopyFills(ctx, func(txid chainhash.Hash, position uint64) error {
		fills = append(fills, utxoset.LanePosition{TxID: txid, Position: position})
		if len(fills) < conversionFillBatch {
			return nil
		}

		return flushFills()
	}); err != nil {
		return wrote, err
	}

	if err = flushFills(); err != nil {
		return wrote, err
	}

	if filled > 0 {
		_, _ = fmt.Fprintf(out, "write: copied the position %d transactions hold on one row to their rows without one: %s\n", filled, formatCounts(fillCounts))
	}

	if m != nil || filled > 0 || tally.Counts[audit.NumberCoinbase] > 0 {
		coins, cErr := w.WriteCoins(ctx, coinSource(ctx, m, index), out)
		wrote += coins

		if cErr != nil {
			return wrote, cErr
		}

		_, _ = fmt.Fprintf(out, "write: %d unspent outputs took their transaction's position\n", coins)
	}

	// A run stopped after its last coin write, before putting max_wal_size back or dropping the coin
	// positions table, leaves the next run no coin to write, so both are recovered here too.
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
	_, _ = fmt.Fprintf(out, "write: parent copies written %d, of them with lane 255 position 1 for a parent with no rows %d; not written: a parent's rows hold no position %d, a parent's rows hold different positions %d, inpoints unreadable %d\n",
		fill.Written, fill.Marked, fill.ParentNoPosition, fill.ParentsDiffer, fill.InpointsFaulty)

	return wrote, nil
}

// coinSource is every position the coin step writes, by leaf: the manifest's (nil when the run
// writes none), each unpositioned coinbase's lane 254 one, and each position copied between rows.
func coinSource(ctx context.Context, m *backfill.Manifest, index *backfill.SourceIndex) utxoset.CoinSource {
	// A copy fill holding a lane 255 position of m's segment is one of m's transactions that a killed
	// run left part written. Only m's numbering writes those positions, and m gives it already.
	var seg lane.ConversionSegment

	if m != nil {
		var err error
		if seg, err = m.Segment(); err != nil {
			return func(int16, func(chainhash.Hash, uint64) error) error { return err }
		}
	}

	fromManifest := func(position uint64) bool {
		l, p := lane.Unpack(position)
		return m != nil && l == lane.BackfillLane && p >= seg.First && p <= seg.Last
	}

	return func(leaf int16, emit func(chainhash.Hash, uint64) error) error {
		keep := func(txid chainhash.Hash, position uint64) error {
			if utxoset.LeafFor(txid[:]) != leaf {
				return nil
			}

			return emit(txid, position)
		}

		if m != nil {
			for _, b := range m.Blocks() {
				txids, err := m.BlockTxIDs(b.Seq)
				if err != nil {
					return err
				}

				for i, txid := range txids {
					if err = keep(txid, lane.Pack(lane.BackfillLane, b.First+uint64(i))); err != nil {
						return err
					}
				}
			}

			if m.HasSuffix() {
				txids, first, err := m.SuffixTxIDs()
				if err != nil {
					return err
				}

				for i, txid := range txids {
					if err = keep(txid, lane.Pack(lane.BackfillLane, first+uint64(i))); err != nil {
						return err
					}
				}
			}
		}

		if err := index.Coinbases(ctx, func(txid chainhash.Hash, blockID uint32) error {
			position, err := backfill.CoinbasePosition(blockID)
			if err != nil {
				return err
			}

			return keep(txid, position)
		}); err != nil {
			return err
		}

		return index.CopyFills(ctx, func(txid chainhash.Hash, position uint64) error {
			if fromManifest(position) {
				return nil
			}

			return keep(txid, position)
		})
	}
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
		seg, _, err := numberManifest(ctx, opts.manifest, plan.header, index, chain, work, opts.seenCacheMiB, out)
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

// writeManifest records the manifest's blocks with the segment, then writes its positions, a run of
// blocks at a time, each block's lane 255 row before its positions, and then the suffix's positions.
func writeManifest(ctx context.Context, src laneConversionChain, w laneConversionWriter, m *backfill.Manifest, out io.Writer) (int64, error) {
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

	var (
		wrote  int64
		counts = utxoset.LaneWriteCounts{}
		rows   int
	)

	for start := 0; start < len(blocks); start += conversionWriteBlocks {
		run := blocks[start:min(start+conversionWriteBlocks, len(blocks))]
		items := make([]utxoset.LanePosition, 0, utxoset.LaneConversionBatch)
		flushPositions := func() error {
			if len(items) == 0 {
				return nil
			}

			c, wErr := w.WritePositions(ctx, items)
			if wErr != nil {
				return wErr
			}

			counts.Add(c)
			wrote += sumCounts(c)
			items = items[:0]

			return nil
		}

		for _, b := range run {
			txids, tErr := m.BlockTxIDs(b.Seq)
			if tErr != nil {
				return wrote, tErr
			}

			// A block's row goes first: a run killed between the two may leave a row listing positions
			// no record holds yet, which the audit accepts. A position its block's row misses would
			// be a fault that stops every later run before it could resume.
			bm := roaring64.New()
			bm.AddRange(b.First, b.First+b.Count)

			before, after, aErr := addLaneMapPositions(ctx, src, b.BlockID, lane.BackfillLane, bm)
			if aErr != nil {
				return wrote, aErr
			}

			if after != before {
				wrote++
				rows++
			}

			for i, txid := range txids {
				items = append(items, utxoset.LanePosition{TxID: txid, Position: lane.Pack(lane.BackfillLane, b.First+uint64(i))})
				if len(items) == utxoset.LaneConversionBatch {
					if err = flushPositions(); err != nil {
						return wrote, err
					}
				}
			}
		}

		if err = flushPositions(); err != nil {
			return wrote, err
		}

		_, _ = fmt.Fprintf(out, "write: segment %d blocks %d to %d of %d written\n", seg.ID, start+1, start+len(run), len(blocks))
	}

	if m.HasSuffix() {
		txids, first, sErr := m.SuffixTxIDs()
		if sErr != nil {
			return wrote, sErr
		}

		items := make([]utxoset.LanePosition, len(txids))
		for i, txid := range txids {
			items[i] = utxoset.LanePosition{TxID: txid, Position: lane.Pack(lane.BackfillLane, first+uint64(i))}
		}

		c, wErr := w.WritePositions(ctx, items)
		if wErr != nil {
			return wrote, wErr
		}

		counts.Add(c)
		wrote += sumCounts(c)
	}

	_, _ = fmt.Fprintf(out, "write: segment %d positions on rows: %s; lane %d rows added to %d blocks\n", seg.ID, formatCounts(counts), lane.BackfillLane, rows)

	return wrote, nil
}

// writeCoinbases gives each coinbase the scan found without a position its block's coinbase lane
// position, and adds that position to the block's lane 254 rows.
func writeCoinbases(ctx context.Context, src laneConversionChain, w laneConversionWriter, index *backfill.SourceIndex, out io.Writer) (int64, error) {
	var (
		items  []utxoset.LanePosition
		blocks []uint32
	)

	err := index.Coinbases(ctx, func(txid chainhash.Hash, blockID uint32) error {
		position, err := backfill.CoinbasePosition(blockID)
		if err != nil {
			return err
		}

		items = append(items, utxoset.LanePosition{TxID: txid, Position: position})
		blocks = append(blocks, blockID)

		return nil
	})
	if err != nil || len(items) == 0 {
		return 0, err
	}

	// Rows first, as for the numbered positions (writeManifest).
	var wrote int64

	for _, id := range blocks {
		before, after, aErr := addLaneMapPositions(ctx, src, id, lane.CoinbaseLane, roaring64.BitmapOf(uint64(id)))
		if aErr != nil {
			return wrote, aErr
		}

		if after != before {
			wrote++
		}
	}

	counts, err := w.WritePositions(ctx, items)
	if err != nil {
		return wrote, err
	}

	wrote += sumCounts(counts)

	_, _ = fmt.Fprintf(out, "write: %d coinbases took their block's lane %d position: %s\n", len(items), lane.CoinbaseLane, formatCounts(counts))

	return wrote, nil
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
		_, _ = fmt.Fprintf(out, "dry run: a run would write what recorded conversion segment %d, positions %d to %d, still lacks, from its manifest, then stop; a second run audits and completes. Nothing written\n",
			r.ID, r.First, r.Last)

		return nil
	}

	_, _ = fmt.Fprintf(out, "dry run: a run would number %d transactions in main-chain blocks and %d in the suffix as segment %d from position %d, give %d coinbases their lane %d position, copy positions to rows without one and write the parent copies it can, then stop; a second run audits and completes. Nothing written\n",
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
