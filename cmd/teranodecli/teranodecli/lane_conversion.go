package teranodecli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
)

const laneConversionCommand = "convert-lane-history"

const laneConversionLongHelp = `Converts the lane history of a stopped node, or with --count-only numbers it without recording a
segment. Completion makes lane input strict at utxostore_laneMigration shadow from the next start of
every process, and lets a node start at rows once a build allows that step.

One scan of the whole store does two things. It audits it, as audit-lane-coverage does, walking
the main chain from genesis. And it numbers it: every readable transaction without a lane position,
other than a coinbase, takes a position in conversion lane 255, block by block in rising height,
then the transactions in no main-chain block (unmined, mined only off the main chain, or conflict
losers) in txid order. Within a block the order is subtree by subtree, in txid order inside each,
from the block and subtree index an Aerospike record names. On utxoset each block is one subtree in
txid order: its coins name no subtree, and a transaction known only from its coins must take the
place it would with its containment row. Positions are this node's own, so the two stores need not
order a block alike. --count-only writes the numbering to the assignment manifest at --manifest; a
run without it writes the manifest only when the store needs nothing numbered, and a dry run never
writes one. A store synced at shadow numbers nothing.

Before anything is written it checks the reserved lanes. Lane 254 may hold a coinbase's own
position at one of its blocks, which includes both 2010 coinbases that two blocks hold. Lane 255
may hold positions of recorded conversion segments, and in a spent slot the checkpoint marker
(position 0) and the conversion's slot marker (position 1). Anything else in either lane, a spent
slot in lane 254, or a lease hand-out in either lane is a fault.

This build writes no position to the stores. So it completes only a store that needs nothing
numbered or filled: one synced at shadow, where every record already holds its lane position. It
records an empty conversion segment, which assigns no position, at the frozen best block. The
store is complete when the audit finds no fault and every count is one an empty segment accepts:
own positions in lanes 0 to 253, coinbases in lane 254 at one of their blocks, parent copies
holding one entry per distinct parent (or present, where the store keeps no inputs to count them
by), spent slots holding a spender position, the checkpoint marker or a frozen output, pages
holding no position or their master's, pages whose master record is gone, unmined or off-chain
records, records whose block's rows list them, utxoset coins the rows check queued or skipped, and
one main-chain block without rows below the first with rows (genesis). A transaction record whose
own position is in lane 255 is refused, and so is a utxoset coin or journal row holding a lane 255
position outside every recorded segment; positions on pages whose master is gone are not checked
by lane. Anything else is listed as a gap and the command exits 1 having recorded nothing. A read
that fails during the scan is no gap: the command exits 1, recording nothing, and can be run again.

When the store is complete it writes the assignment manifest at --manifest, records the segment
in the blockchain database, reads the best block again, and records the segment complete with a
digest of the audit's counts. Each step can be repeated: run again after a failure at any point
and it continues. A segment already complete at the same best block is left as it is: the run,
with or without --dry-run or --count-only, stops before the scan. If the best block moved after a
segment was recorded but before it completed, the run records a new segment above it, and needs a
new --manifest path.

--count-only writes the manifest of the numbering when the scan finds no fault and no read fails,
gaps or not, prints how many positions it assigns in how many blocks and lists the gaps, and records
no segment and no position. A fault or a failed read stops it before the manifest, as it stops a run
without it, and so does a main-chain block without mined_set: its mined step has not finished, so
its transactions could be counted in the suffix. Run it again with the same --manifest after a
failure: it continues the manifest, and refuses one that the frozen store no longer gives. A store synced at shadow gets the manifest of an empty segment.

The scan builds its numbering index, and a run that numbers a manifest from it also builds the set
of placed transactions, in a new directory under --work-dir (default: the directory of --manifest,
or the system temp directory for a --dry-run without one), and removes it at the end, saying so if
it cannot. The index takes disk in proportion
to the records the scan reads (on utxoset, every row of every table), the set in proportion to the
transactions numbered. Memory holds one block's numbered txids at a time, and the whole suffix
while it is sorted and written: up to five full copies of it (the list read, the sorted and the
ordered copies, the record and its frame), so about 160 bytes a suffix txid before the garbage
collector frees the earlier ones. --seen-cache-mib sets the set's
block cache in MiB (default 64): a larger cache spends memory to read the disk less often for each
transaction placed. Each of the two also holds write buffers, 192 MiB at most while nothing reads
it as it is written. A run that is killed leaves its directory, named convert-lane-history- and a
random suffix, behind: remove it once no run is going.

Stop every teranode process first. The command reads the best block at the start, after the scan
and before it records completion, and fails if it moved. It does not detect a process that writes
records without storing a block.

--dry-run runs the scan and the checks and prints the segment it would record, but writes no
manifest and records no segment. When the newest segment is already complete at the best block it
stops before the scan, as a run without it does.

At utxostore_laneMigration=off, a teranode process that creates records, a seeder run that imports
UTXOs (any run without -skipUTXOs) and seedimport refuse to start when they read the newest segment
as complete, since they would create records without lane positions. A teranode process that cannot read it tries again every 2 seconds,
whatever the error, until a read succeeds, and counts a service too old to have the call as not
converted; a seeder import and seedimport stop. --reopen records an empty segment above a
complete newest one and leaves it unfinished, with no scan; it needs --manifest unless --dry-run,
and refuses --count-only. Every process then reads the conversion as not finished: off may start, and shadow is not strict
until a run without --reopen completes a segment again. Do not run an older build on a store whose
conversion is complete: at off it does not read the conversion record, and at shadow it rejects
the empty segment and fails to start.

Each write to the conversion record waits at most 30 seconds for the segment lock, then up to 5
seconds to name the holder. Run the command again once the holder has finished: it resumes from what it
recorded. --reopen fails with a conflict if another conversion run or reopen recorded the segment
it was about to record.

Like audit-lane-coverage, it opens the blockchain store with its normal startup, which can write
to the blockchain database (its schema steps, the genesis block, background maintenance) even on a
dry run or a run that finds a gap.`

type laneConversionFlags struct {
	manifest      *string
	dryRun        *bool
	countOnly     *bool
	workDir       *string
	seenCacheMiB  *int
	workers       *int
	samples       *int
	parentSamples *int
	reopen        *bool
}

func registerLaneConversionFlags(fs *flag.FlagSet) *laneConversionFlags {
	return &laneConversionFlags{
		manifest:      fs.String("manifest", "", "Path of the assignment manifest to write, or to continue after a failed run"),
		dryRun:        fs.Bool("dry-run", false, "Write no manifest and record no segment; see --help for what it still does"),
		countOnly:     fs.Bool("count-only", false, "Write the numbering's manifest and record no segment"),
		workDir:       fs.String("work-dir", "", "Directory for the numbering's scratch data, removed at the end (default: the directory of --manifest)"),
		seenCacheMiB:  fs.Int("seen-cache-mib", backfill.ScratchCacheMiB, "Block cache, in MiB, of the set of placed transactions"),
		workers:       fs.Int("workers", 8, "Aerospike: partitions scanned at once"),
		samples:       fs.Int("samples", 20, "Findings to list by block and position"),
		parentSamples: fs.Int("parent-samples", 1000, "Records whose parent copy has each entry checked against its parent's own position, one read per parent"),
		reopen:        fs.Bool("reopen", false, "Record an empty, unfinished segment above a complete one, with no audit, so a process may start at off; see --help"),
	}
}

// laneConversionChain is what the command reads and writes of the blockchain store.
type laneConversionChain interface {
	laneAuditChain
	LaneConversionSegments(ctx context.Context) ([]lane.ConversionSegment, error)
	LaneConversionComplete(ctx context.Context, segment uint32) (bool, error)
	InsertLaneConversionSegment(ctx context.Context, seg lane.ConversionSegment) error
	ReopenLaneConversion(ctx context.Context, seg lane.ConversionSegment) error
	CompleteLaneConversionSegment(ctx context.Context, segment uint32, auditDigest chainhash.Hash) error
	LaneCap(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error)
}

// openLaneConversionSeen opens the set of placed transactions; a test replaces it to see the cache.
var openLaneConversionSeen = backfill.OpenDiskSeen

var openLaneConversionChain = func(logger ulogger.Logger, tSettings *settings.Settings) (laneConversionChain, error) {
	return newLaneAuditBlockchainStore(logger, laneAuditStoreURL(tSettings.BlockChain.StoreURL), tSettings)
}

// options are a run's options, from its flags. The work directory defaults to the manifest's.
func (f *laneConversionFlags) options() laneConversionOptions {
	workDir := *f.workDir
	if workDir == "" && *f.manifest != "" {
		workDir = filepath.Dir(*f.manifest)
	}

	return laneConversionOptions{
		manifest: *f.manifest, dryRun: *f.dryRun, countOnly: *f.countOnly, workDir: workDir, seenCacheMiB: *f.seenCacheMiB, samples: *f.samples,
	}
}

type laneConversionOptions struct {
	manifest     string
	dryRun       bool
	countOnly    bool
	workDir      string
	seenCacheMiB int
	samples      int
}

func laneConversionExecute(logger ulogger.Logger, tSettings *settings.Settings, f *laneConversionFlags, out io.Writer) func(args []string) error {
	return func(args []string) error {
		if len(args) > 0 {
			return errors.NewInvalidArgumentError("%s takes no arguments, got %q", laneConversionCommand, args)
		}

		if *f.manifest == "" && !*f.dryRun {
			return errors.NewInvalidArgumentError("%s needs --manifest", laneConversionCommand)
		}

		if *f.countOnly && *f.reopen {
			return errors.NewInvalidArgumentError("%s takes --count-only or --reopen, not both: --reopen records a segment, and --count-only records none", laneConversionCommand)
		}

		if err := backfill.CheckSeenCacheMiB(*f.seenCacheMiB); err != nil {
			return errors.NewInvalidArgumentError("--seen-cache-mib", err)
		}

		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		if *f.reopen {
			chain, err := openLaneConversionChain(logger, tSettings)
			if err != nil {
				return errors.NewStorageError("could not open the blockchain store", err)
			}

			defer closeLaneConversionChain(logger, chain, stop)

			return runLaneReopen(ctx, chain, f.options(), out)
		}

		say, stopProgress := laneAuditProgress(out)
		defer stopProgress()

		scan, release, err := pickLaneAuditScan(ctx, logger, tSettings, wholeStoreAuditFlags(*f.workers, *f.samples, *f.parentSamples), say)
		if err != nil {
			return err
		}

		defer release()

		scanThenFlush := func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
			defer stopProgress()
			return scan(ctx, chain, numbering)
		}

		chain, err := openLaneConversionChain(logger, tSettings)
		if err != nil {
			return errors.NewStorageError("could not open the blockchain store", err)
		}

		defer closeLaneConversionChain(logger, chain, stop)

		return runLaneConversion(ctx, chain, scanThenFlush, f.options(), out)
	}
}

// closeLaneConversionChain closes the blockchain store when the command ends. stop ends the signal
// context first, so a Ctrl-C while the store closes ends the command at once, not after the close.
func closeLaneConversionChain(logger ulogger.Logger, chain laneConversionChain, stop func()) {
	stop()

	closeCtx, cancel := context.WithTimeout(context.Background(), laneAuditCloseTimeout)
	defer cancel()

	if err := chain.Close(closeCtx); err != nil {
		logger.Warnf("[%s] could not close the blockchain store: %v", laneConversionCommand, err)
	}
}

// wholeStoreAuditFlags are the audit's flags for a scan of every Aerospike partition and every
// utxoset table: completion vouches for the whole store, so no part of it may be left unread.
func wholeStoreAuditFlags(workers, samples, parentSamples int) *laneAuditFlags {
	var (
		fromHeight    uint
		fromPartition int
		partitions    int
		tables        = strings.Join(utxoset.LaneAuditTables, ",")
	)

	return &laneAuditFlags{fromHeight: &fromHeight, fromPartition: &fromPartition, partitions: &partitions, workers: &workers, tables: &tables, samples: &samples, parentSamples: &parentSamples}
}

// segmentPlan is the segment a run numbers and records: its manifest header and every segment
// already recorded, or the newest segment when it is already complete at this best block, so there
// is nothing to do.
type segmentPlan struct {
	header   backfill.Header
	segments []lane.ConversionSegment
	done     *lane.ConversionSegment
}

// planSegment chooses the segment a run at this best block numbers. A newest segment that is
// complete at the same best block means the run has nothing to do. A newest segment that assigns
// nothing and is not complete is continued when it was recorded at the same best block; otherwise
// a new segment goes above it. A newest segment that assigned positions and is not complete is
// refused: this build writes no positions, so it cannot finish one.
func planSegment(ctx context.Context, src laneConversionChain, tipID uint32, tipHash chainhash.Hash) (segmentPlan, error) {
	segments, err := src.LaneConversionSegments(ctx)
	if err != nil {
		return segmentPlan{}, err
	}

	plan := segmentPlan{header: backfill.Header{Segment: 1, First: lane.BackfillFirstPosition, SourceTipBlockID: tipID, SourceTipHash: tipHash}, segments: segments}
	continued := false

	if len(segments) == 0 {
		return plan, nil
	}

	newest := segments[0]

	for _, seg := range segments {
		if seg.ID > newest.ID {
			newest = seg
		}

		if seg.Last+1 > plan.header.First {
			plan.header.First = seg.Last + 1
		}
	}

	complete, err := src.LaneConversionComplete(ctx, newest.ID)
	if err != nil {
		return segmentPlan{}, err
	}

	sameTip := newest.SourceTipBlockID == tipID && newest.SourceTipHash == tipHash

	switch {
	case complete && sameTip:
		plan.done = &newest
	case complete:
		// A new segment goes above it.
	case newest.Last >= newest.First:
		return segmentPlan{}, errors.NewProcessingError("conversion segment %d assigned positions %d to %d and is not complete; this build writes no positions, so it cannot finish it", newest.ID, newest.First, newest.Last)
	case sameTip:
		// Recorded by a run that stopped before completing it: continue it.
		plan.header.Segment, plan.header.First = newest.ID, newest.First
		continued = true
	}

	if plan.done != nil {
		return plan, nil
	}

	if !continued {
		if newest.ID == ^uint32(0) {
			return segmentPlan{}, errors.NewProcessingError("conversion segment %d is the last ID; no segment can follow it", newest.ID)
		}

		plan.header.Segment = newest.ID + 1
	}

	return plan, nil
}

// openSegmentManifest creates the manifest of a segment at path, or opens the one already there to
// continue it. A manifest already at path must have the same header, so a run never continues a
// manifest written for another segment or best block.
func openSegmentManifest(path string, h backfill.Header) (*backfill.Manifest, error) {
	var (
		m   *backfill.Manifest
		err error
	)

	_, statErr := os.Stat(path)

	switch {
	case statErr == nil:
		m, err = backfill.ResumeManifest(path)
	case os.IsNotExist(statErr):
		m, err = backfill.CreateManifest(path, h)
	default:
		err = errors.NewStorageError("could not read manifest %s", path, statErr)
	}

	if err != nil {
		return nil, err
	}

	if err = checkManifestHeader(path, m, h); err != nil {
		_ = m.Close()

		return nil, err
	}

	return m, nil
}

// numberManifest writes, or continues, the manifest of the segment from the numbering index, and
// returns its segment and how many blocks it numbers in. NumberStream refuses a continued manifest
// the frozen source no longer gives. The set of placed transactions is built afresh under work on
// every run, a continued one included.
func numberManifest(ctx context.Context, path string, h backfill.Header, index *backfill.SourceIndex, chain *audit.Chain, work string, seenCacheMiB int, out io.Writer) (lane.ConversionSegment, int, error) {
	m, err := openSegmentManifest(path, h)
	if err != nil {
		return lane.ConversionSegment{}, 0, err
	}

	defer func() { _ = m.Close() }()

	seen, err := openLaneConversionSeen(filepath.Join(work, "seen"), seenCacheMiB)
	if err != nil {
		return lane.ConversionSegment{}, 0, err
	}

	// A set that cannot close or be removed is reported, as the numbering index is, and keeps the
	// numbering: each duplicate check read the set before adding to it, and Add refuses once a
	// background error is stored.
	defer func() {
		if closeErr := seen.Close(); closeErr != nil {
			_, _ = fmt.Fprintf(out, "could not close the set of placed transactions in %s: %v\n", work, closeErr)
		}
	}()

	seg, err := index.Number(ctx, m, chain, seen)

	return seg, len(m.Blocks()), err
}

// finishEmptyManifest writes, or continues, the manifest of a segment that assigns nothing, with
// no scan, and returns its segment.
func finishEmptyManifest(path string, h backfill.Header) (lane.ConversionSegment, error) {
	m, err := openSegmentManifest(path, h)
	if err != nil {
		return lane.ConversionSegment{}, err
	}

	defer func() { _ = m.Close() }()

	if err = checkEmptyManifest(path, m, h); err != nil {
		return lane.ConversionSegment{}, err
	}

	return m.Finish()
}

// checkManifestHeader refuses a manifest written for another segment or best block.
func checkManifestHeader(path string, m *backfill.Manifest, h backfill.Header) error {
	if got := m.Header(); got != h {
		return errors.NewProcessingError("manifest %s is for segment %d from position %d at block %s; this run records segment %d from position %d at block %s, so give a new --manifest path",
			path, got.Segment, got.First, got.SourceTipHash, h.Segment, h.First, h.SourceTipHash)
	}

	return nil
}

// checkEmptyManifest refuses a manifest written for another segment or best block, or one that
// assigns positions.
func checkEmptyManifest(path string, m *backfill.Manifest, h backfill.Header) error {
	if err := checkManifestHeader(path, m, h); err != nil {
		return err
	}

	if len(m.Blocks()) > 0 || m.HasSuffix() {
		return errors.NewProcessingError("manifest %s assigns positions; this build records only a segment that assigns nothing", path)
	}

	return nil
}

// checkManifestPath refuses, before the scan and writing nothing, a --manifest path the run would
// refuse after it: a manifest there for another segment or best block, one that assigns positions
// unless the run only counts (which continues it), or a directory that does not exist. A file
// there it cannot read as a manifest is left to the run, which resumes the manifest if it can.
func checkManifestPath(path string, h backfill.Header, countOnly bool) error {
	_, statErr := os.Stat(path)

	switch {
	case statErr == nil:
		m, err := backfill.OpenManifest(path)
		if err != nil {
			return nil //nolint:nilerr // the run reports it, resuming the manifest if it can
		}

		defer func() { _ = m.Close() }()

		if countOnly {
			return checkManifestHeader(path, m, h)
		}

		return checkEmptyManifest(path, m, h)
	case !os.IsNotExist(statErr):
		return errors.NewStorageError("could not read manifest %s", path, statErr)
	}

	if info, err := os.Stat(filepath.Dir(path)); err != nil || !info.IsDir() {
		return errors.NewInvalidArgumentError("the directory of manifest %s does not exist", path)
	}

	return nil
}

// refuseReservedGrants fails when the lease service handed out a grant in the coinbase lane or the
// conversion lane, or when either lane's hand-outs could not be read. It never grants either, so a
// hand-out there means positions the coinbases or the conversion take could collide with ones a
// process took. LaneCap lists a grant for every lane with a hand-out other than a seed's.
func refuseReservedGrants(ctx context.Context, src laneConversionChain, height uint32) error {
	c, err := src.LaneCap(ctx, nil, height)
	if err != nil {
		return err
	}

	for _, l := range c.Unknown {
		if l == lane.CoinbaseLane || l == lane.BackfillLane {
			return errors.NewProcessingError("lane %d's lease hand-outs could not be read, so the run cannot show the lease service never granted in it", l)
		}
	}

	for _, g := range c.Grants {
		if g.Lane == lane.CoinbaseLane || g.Lane == lane.BackfillLane {
			return errors.NewProcessingError("lane %d holds a lease hand-out, which the lease service never grants in a reserved lane; reconcile it or reset the node", g.Lane)
		}
	}

	return nil
}

// runLaneConversion audits and numbers the whole store against the main chain in one scan. With
// countOnly it writes the numbering's manifest and stops. Otherwise, when the store needs nothing
// numbered or filled, it records an empty conversion segment at the best block and completes it.
func runLaneConversion(ctx context.Context, src laneConversionChain, scan laneAuditScan, opts laneConversionOptions, out io.Writer) error {
	started := time.Now()

	chain, tip, err := audit.WalkMainChain(ctx, src, 0)
	if err != nil {
		return err
	}

	tipID := chain.Blocks[len(chain.Blocks)-1].ID

	plan, err := planSegment(ctx, src, tipID, tip.Hash)
	if err != nil {
		return err
	}

	if plan.done != nil {
		_, _ = fmt.Fprintf(out, "conversion segment %d is already complete at best block %s at height %d; nothing to do\n", plan.done.ID, tip.Hash, tip.Height)
		return nil
	}

	if !opts.dryRun {
		if err = checkManifestPath(opts.manifest, plan.header, opts.countOnly); err != nil {
			return err
		}
	}

	_, _ = fmt.Fprintf(out, "best block %s at height %d; %d main-chain blocks\n", tip.Hash, tip.Height, len(chain.Blocks))

	if err = refuseReservedGrants(ctx, src, tip.Height); err != nil {
		return err
	}

	chain.Namespace = &audit.Namespace{Segments: plan.segments}

	work, err := os.MkdirTemp(opts.workDir, laneConversionCommand+"-")
	if err != nil {
		return errors.NewStorageError("could not create a work directory in %q", opts.workDir, err)
	}

	defer func() {
		if rmErr := os.RemoveAll(work); rmErr != nil {
			_, _ = fmt.Fprintf(out, "could not remove the work directory %s, so remove it by hand: %v\n", work, rmErr)
		}
	}()

	index, err := backfill.OpenSourceIndex(filepath.Join(work, "index"))
	if err != nil {
		return err
	}

	defer func() {
		if closeErr := index.Close(); closeErr != nil {
			_, _ = fmt.Fprintf(out, "could not close the numbering index in %s: %v\n", work, closeErr)
		}
	}()

	tally, err := scan(ctx, chain, index)
	if err != nil {
		return err
	}

	found, err := audit.Compare(ctx, src, tally, opts.samples)
	if err != nil {
		return err
	}

	if err = sameBestBlock(ctx, src, tip, "the scan"); err != nil {
		return err
	}

	if err = tally.Report(out, found); err != nil {
		return err
	}

	if n := tally.Faults(); n > 0 {
		return errors.NewProcessingError("%s found %d faults; nothing was recorded", laneConversionCommand, n)
	}

	allGaps, err := tally.EmptySegmentGaps()
	if err != nil {
		return err
	}

	// A failed read is no gap a later build fills: the reads are run again.
	gaps := slices.DeleteFunc(allGaps, func(g audit.Gap) bool { return audit.IsReadFailure(g.What) })

	for _, g := range gaps {
		_, _ = fmt.Fprintf(out, "gap: %s: %d\n", g.What, g.N)

		if hint, ok := laneConversionGapHints[g.What]; ok {
			_, _ = fmt.Fprintf(out, "  what to do: %s\n", hint)
		}
	}

	incomplete := tally.Incomplete()

	if len(gaps) > 0 && !opts.countOnly {
		failed := ""
		if incomplete > 0 {
			failed = fmt.Sprintf(", and %d reads failed", incomplete)
		}

		return errors.NewProcessingError("the store needs %d kinds of record numbered or filled, which this build cannot do%s; nothing was recorded", len(gaps), failed)
	}

	if incomplete > 0 {
		return errors.NewProcessingError("%s is incomplete: %d reads failed, one of them: %s; nothing was recorded, so run it again", laneConversionCommand, incomplete, tally.ReadFailure)
	}

	// A main-chain block without mined_set has not finished its mined step, so its transactions may
	// name no block and a count would put them in the suffix: with rows or without, and on a store
	// with no rows at all.
	if n := unfinishedBlocks(chain); opts.countOnly && n > 0 {
		return errors.NewProcessingError("%d main-chain blocks have no mined_set because their mined step has not run, so their transactions would be counted in the suffix; start teranode so the mined step runs, stop it, and run again; nothing was recorded", n)
	}

	if opts.countOnly {
		return countLaneConversion(ctx, tally, plan, index, chain, work, opts, out)
	}

	if opts.dryRun {
		_, _ = fmt.Fprintf(out, "dry run: would record conversion segment %d, empty, from position %d at best block %s at height %d; no manifest written and no segment recorded\n",
			plan.header.Segment, plan.header.First, tip.Hash, tip.Height)

		return nil
	}

	seg, _, err := numberManifest(ctx, opts.manifest, plan.header, index, chain, work, opts.seenCacheMiB, out)
	if err != nil {
		return err
	}

	if seg.Last >= seg.First {
		return errors.NewProcessingError("manifest %s assigns positions %d to %d; this build writes no positions, so it records only a segment that assigns nothing; remove the manifest before running again", opts.manifest, seg.First, seg.Last)
	}

	if err = src.InsertLaneConversionSegment(ctx, seg); err != nil {
		return err
	}

	if err = sameBestBlock(ctx, src, tip, "recording the segment"); err != nil {
		return err
	}

	digest := tally.Digest(seg)

	if err = src.CompleteLaneConversionSegment(ctx, seg.ID, digest); err != nil {
		return err
	}

	_, _ = fmt.Fprintf(out, "recorded conversion segment %d complete: empty, from position %d, best block %s at height %d, manifest %s, audit digest %s; took %s\n",
		seg.ID, seg.First, tip.Hash, tip.Height, seg.ManifestDigest, digest, time.Since(started).Round(time.Second))
	_, _ = fmt.Fprintln(out, "restart every teranode process: each decides at start whether lane input is strict")

	return nil
}

// unfinishedBlocks counts the walked main-chain blocks without mined_set.
func unfinishedBlocks(chain *audit.Chain) int {
	n := 0

	for _, b := range chain.Blocks {
		if !b.MinedSet {
			n++
		}
	}

	return n
}

// countLaneConversion writes the numbering's manifest, unless the run is a dry run, prints what it
// assigns, and records no segment and no position.
func countLaneConversion(ctx context.Context, tally *audit.Tally, plan segmentPlan, index *backfill.SourceIndex, chain *audit.Chain, work string, opts laneConversionOptions, out io.Writer) error {
	inBlocks, inSuffix := tally.Counts[audit.NumberInBlock], tally.Counts[audit.NumberInSuffix]

	if opts.dryRun {
		_, _ = fmt.Fprintf(out, "dry run: segment %d from position %d would number %d transactions in main-chain blocks and %d in its suffix; no manifest written, no segment recorded\n",
			plan.header.Segment, plan.header.First, inBlocks, inSuffix)

		return nil
	}

	seg, blocks, err := numberManifest(ctx, opts.manifest, plan.header, index, chain, work, opts.seenCacheMiB, out)
	if err != nil {
		return err
	}

	_, _ = fmt.Fprintf(out, "count only: manifest %s numbers segment %d: %d positions in %d main-chain blocks (%d to %d) and %d in the suffix (to %d), manifest digest %s; no segment and no position recorded\n",
		opts.manifest, seg.ID, seg.PrefixLast+1-seg.First, blocks, seg.First, seg.PrefixLast, seg.Last-seg.PrefixLast, seg.Last, seg.ManifestDigest)

	return nil
}

// runLaneReopen records an empty segment above a complete newest one and leaves it unfinished, so
// every process reads the conversion as not finished: a process may start at off, and shadow is
// lenient until a later run of the command audits the store and completes a segment. It reads no
// UTXO store record.
func runLaneReopen(ctx context.Context, src laneConversionChain, opts laneConversionOptions, out io.Writer) error {
	header, meta, err := src.GetBestBlockHeaderUncached(ctx)
	if err != nil {
		return errors.NewStorageError("could not read the best block", err)
	}

	segments, err := src.LaneConversionSegments(ctx)
	if err != nil {
		return err
	}

	if len(segments) == 0 {
		_, _ = fmt.Fprintln(out, "no conversion segment is recorded, so the conversion is not finished; nothing to reopen")
		return nil
	}

	newest, first := segments[0], lane.BackfillFirstPosition

	for _, seg := range segments {
		if seg.ID > newest.ID {
			newest = seg
		}

		if seg.Last+1 > first {
			first = seg.Last + 1
		}
	}

	complete, err := src.LaneConversionComplete(ctx, newest.ID)
	if err != nil {
		return err
	}

	if !complete {
		_, _ = fmt.Fprintf(out, "conversion segment %d is not complete, so the conversion is not finished; nothing to reopen\n", newest.ID)
		return nil
	}

	if newest.ID == ^uint32(0) {
		return errors.NewProcessingError("conversion segment %d is the last ID; no segment can follow it", newest.ID)
	}

	h := backfill.Header{Segment: newest.ID + 1, First: first, SourceTipBlockID: meta.ID, SourceTipHash: *header.Hash()}

	if opts.dryRun {
		_, _ = fmt.Fprintf(out, "dry run: would record conversion segment %d, empty and unfinished, from position %d at best block %s at height %d; no manifest written and no segment recorded\n",
			h.Segment, h.First, h.SourceTipHash, meta.Height)

		return nil
	}

	seg, err := finishEmptyManifest(opts.manifest, h)
	if err != nil {
		return err
	}

	// The store checks again, under the segment lock, that the segment read above is still the
	// newest and complete, so a conversion run that got there first is reported, not overwritten.
	if err = src.ReopenLaneConversion(ctx, seg); err != nil {
		return errors.NewProcessingError("could not record conversion segment %d; the manifest at %s was not recorded and can be removed", seg.ID, opts.manifest, err)
	}

	_, _ = fmt.Fprintf(out, "recorded conversion segment %d, empty and unfinished, from position %d at best block %s at height %d, manifest %s\n",
		seg.ID, seg.First, h.SourceTipHash, meta.Height, seg.ManifestDigest)
	_, _ = fmt.Fprintln(out, "the conversion now reads as not finished: processes may start at off, and shadow is not strict until this command completes a segment again")

	return nil
}

// laneConversionGapHints says what an operator can do about a gap this build cannot fill. A gap
// with no hint needs a later build's conversion, which numbers records or fills slots and copies.
var laneConversionGapHints = map[audit.Count]string{
	audit.BlocksGap:            "a main-chain block's mined step has not run, so it has no rows yet; start teranode so the mined step writes the block's rows, stop it, and run again",
	audit.CoverBlockZero:       "seeded records name block ID 0, which the audit cannot check against a block's rows; this build cannot complete a seeded store",
	audit.CoverCoinbase:        "a coinbase stored before coinbases took lane 254 is listed by no row; this build cannot complete the store",
	audit.OwnCoinbaseElsewhere: "a coinbase stored before coinbases took lane 254 is listed by no row; this build cannot complete the store",
	audit.OwnConversionLane:    "transaction records hold conversion lane 255 positions, which only a numbering conversion assigns; this build cannot complete the store",
	audit.BlocksBefore:         "more than genesis has no rows below the first block with rows, so the store holds blocks from before shadow; it needs the numbering conversion of a later build",
}

// sameBestBlock fails when the best block is no longer tip, which means teranode is running.
func sameBestBlock(ctx context.Context, src audit.HeaderSource, tip audit.Tip, during string) error {
	after, err := audit.BestTip(ctx, src)
	if err != nil {
		return err
	}

	if after != tip {
		return errors.NewProcessingError("the best block moved from %s at %d to %s at %d during %s, so teranode is running; stop it and run again", tip.Hash, tip.Height, after.Hash, after.Height, during)
	}

	return nil
}
