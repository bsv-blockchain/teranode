package teranodecli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
)

const laneConversionCommand = "convert-lane-history"

const laneConversionLongHelp = `Records the historical lane conversion of a stopped node as complete, which makes lane input
strict at utxostore_laneMigration shadow from the next start of every process, and lets a node
start at rows once a build allows that step.

This build converts a store synced at shadow, where every record already holds its lane position,
and records an empty conversion segment, which assigns no position, at the frozen best block.
Numbering records without a position comes in a later build.

On Aerospike the scan also fills what such a store can still lack, on each record as it reads it:
an empty spent slot takes its spender's position, or lane 255 position 1 when legacy pruning
deleted the spender's record (the run first writes the lane 255 row at genesis that lists that
position); a master record without a copy of its parents' positions gets one when every parent's
record holds a position; and each slot move a record lists as owed is made, as the pruner makes
it, and settled. A record's changes are one write, made only if the record is unchanged since it
was read, so a run stopped at any point can be run again and does not write a change twice. Lines
starting "fill:" count what was filled and why anything was not. A utxoset store is only read.

It runs the same scan as audit-lane-coverage over the whole store, walking the main chain from
genesis. The store is complete when the audit finds no fault and every count is one an empty
segment accepts: own positions in lanes 0 to 253, coinbases in lane 254 at one of their blocks,
parent copies holding one entry per distinct parent (or present, where the store keeps no inputs
to count them by), spent slots holding a spender position, the checkpoint marker, a frozen
output or lane 255 position 1 (the fill's placeholder, accepted only while the genesis block
holds the row for it), pages holding no position or their master's, pages whose master record is gone, unmined
or off-chain records, records whose block's rows list them, utxoset coins the rows check queued
or skipped, and one main-chain block without rows below the first with rows (genesis). A
transaction record whose own position is in lane 255, which only a numbering conversion assigns,
is refused; positions in utxoset's coin and journal rows, and on pages whose master is gone, are
not checked by lane. Anything else is listed as a gap and the command exits 1 having recorded
no segment; what the fill wrote stays. A read that fails during the scan is no gap: the command exits 1,
recording no segment, and can be run again.

When the store is complete it writes the assignment manifest at --manifest, records the segment
in the blockchain database, reads the best block again, and records the segment complete with a
digest of the audit's counts. Each step can be repeated: run again after a failure at any point
and it continues. A segment already complete at the same best block is left as it is: the run,
with or without --dry-run, stops before the scan. If the best
block moved after a segment was recorded but before it completed, the run records a new segment
above it, and needs a new --manifest path.

Stop every teranode process first. The command reads the best block at the start, after the scan
and before it records completion, and fails if it moved. It does not detect a process that writes
records without storing a block.

--dry-run runs the scan and the checks and prints the segment it would record, but fills nothing
and writes no lane map row, manifest or segment: the "fill:" lines count what a run would fill, and the
audit counts each record as that run would leave it. When the newest segment is already complete at the best block it
stops before the scan, as a run without it does.

At utxostore_laneMigration=off, a teranode process that creates records, a seeder run that imports
UTXOs (any run without -skipUTXOs) and seedimport refuse to start when they read the newest segment
as complete, since they would create records without lane positions. A teranode process that cannot read it tries again every 2 seconds,
whatever the error, until a read succeeds, and counts a service too old to have the call as not
converted; a seeder import and seedimport stop. --reopen records an empty segment above a
complete newest one and leaves it unfinished, with no scan; it needs --manifest unless --dry-run.
Every process then reads the conversion as not finished: off may start, and shadow is not strict
until a run without --reopen completes a segment again. Do not run an older build on a store whose
conversion is complete: at off it does not read the conversion record, and at shadow it rejects
the empty segment and fails to start.

Each write to the conversion record waits at most 30 seconds for the segment lock, then up to 5
seconds to name the holder. Run the command again once the holder has finished: it resumes from what it
recorded. --reopen fails with a conflict if another conversion run or reopen recorded the segment
it was about to record.

Like audit-lane-coverage, it opens the blockchain store with its normal startup, which can write
to the blockchain database (its schema steps, the genesis block, background maintenance) even on a
dry run or a run that finds a gap. On Aerospike it also opens the UTXO store with its normal
startup, even on a dry run: that registers the Lua module, creates the indexes if they are
missing, writes and deletes one probe record, and, on a namespace that has no layout marker yet,
writes one that records utxostore_utxoBatchSize as this command is configured, so run it with
the node's own settings.`

type laneConversionFlags struct {
	manifest      *string
	dryRun        *bool
	workers       *int
	samples       *int
	parentSamples *int
	reopen        *bool
}

func registerLaneConversionFlags(fs *flag.FlagSet) *laneConversionFlags {
	return &laneConversionFlags{
		manifest:      fs.String("manifest", "", "Path of the assignment manifest to write, or to continue after a failed run"),
		dryRun:        fs.Bool("dry-run", false, "Write no manifest and record no segment; see --help for what it still does"),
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
	laneMapRowInserter
}

// laneMapRowInserter records a block's lane map rows, insert-only (blockchain.Store.InsertLaneMapRows).
type laneMapRowInserter interface {
	InsertLaneMapRows(ctx context.Context, blockID uint32, rows []lane.MapRow) error
}

var openLaneConversionChain = func(logger ulogger.Logger, tSettings *settings.Settings) (laneConversionChain, error) {
	return newLaneAuditBlockchainStore(logger, laneAuditStoreURL(tSettings.BlockChain.StoreURL), tSettings)
}

// options are a run's options, from its flags.
func (f *laneConversionFlags) options() laneConversionOptions {
	return laneConversionOptions{manifest: *f.manifest, dryRun: *f.dryRun, samples: *f.samples}
}

type laneConversionOptions struct {
	manifest string
	dryRun   bool
	samples  int
}

func laneConversionExecute(logger ulogger.Logger, tSettings *settings.Settings, f *laneConversionFlags, out io.Writer) func(args []string) error {
	return func(args []string) error {
		if len(args) > 0 {
			return errors.NewInvalidArgumentError("%s takes no arguments, got %q", laneConversionCommand, args)
		}

		if *f.manifest == "" && !*f.dryRun {
			return errors.NewInvalidArgumentError("%s needs --manifest", laneConversionCommand)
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

		scan, release, err := pickLaneConversionScan(ctx, logger, tSettings, f, say)
		if err != nil {
			return err
		}

		defer release()

		chain, err := openLaneConversionChain(logger, tSettings)
		if err != nil {
			return errors.NewStorageError("could not open the blockchain store", err)
		}

		defer closeLaneConversionChain(logger, chain, stop)

		src := &dryRunRows{laneConversionChain: chain}

		return runLaneConversion(ctx, src, conversionScanThen(scan, chain, src, stopProgress, out), f.options(), out)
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

// laneConversionScan is the conversion's scan of the whole store. On Aerospike it fills what a
// store synced at shadow can lack, as it reads (aerospike.Store.FillLaneCoverage), and returns
// what it filled; rows takes the genesis row for lane 255 position 1. On utxoset it only reads, as
// audit-lane-coverage does, and returns no fill report.
type laneConversionScan func(ctx context.Context, chain *audit.Chain, rows laneMapRowInserter) (*audit.Tally, *aerospike.LaneFillReport, error)

// laneCoverageFiller is the store call the conversion makes on Aerospike; a test stands in for it.
type laneCoverageFiller interface {
	FillLaneCoverage(ctx context.Context, chain *audit.Chain, opts aerospike.LaneFillOptions) (*audit.Tally, *aerospike.LaneFillReport, error)
	Close(ctx context.Context) error
}

var openLaneCoverageFiller = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, storeURL *url.URL) (laneCoverageFiller, error) {
	return aerospike.New(ctx, logger, tSettings, storeURL)
}

// pickLaneConversionScan is laneConversionScanFor; a test replaces it.
var pickLaneConversionScan = laneConversionScanFor

// laneConversionScanFor picks the conversion's scan for the configured UTXO store; release frees
// what it opened for the scan.
func laneConversionScanFor(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, f *laneConversionFlags, say func(string)) (laneConversionScan, func(), error) {
	auditFlags := wholeStoreAuditFlags(*f.workers, *f.samples, *f.parentSamples)

	storeURL := tSettings.UtxoStore.UtxoStore
	if storeURL == nil || storeURL.Scheme == utxo.NettingStoreScheme {
		scan, release, err := pickLaneAuditScan(ctx, logger, tSettings, auditFlags, say)
		if err != nil {
			return nil, release, err
		}

		return func(ctx context.Context, chain *audit.Chain, _ laneMapRowInserter) (*audit.Tally, *aerospike.LaneFillReport, error) {
			tally, err := scan(ctx, chain)
			return tally, nil, err
		}, release, nil
	}

	release := func() {}

	if storeURL.Scheme != "aerospike" {
		return nil, release, errors.NewConfigurationError("%s reads an aerospike or utxoset utxostore, not %s", laneConversionCommand, storeURL.Scheme)
	}

	partitions, err := partitionRange(*auditFlags.fromPartition, *auditFlags.partitions)
	if err != nil {
		return nil, release, err
	}

	if *auditFlags.workers > laneAuditMaxWorkers {
		return nil, release, errors.NewInvalidArgumentError("--workers %d exceeds the maximum of %d", *auditFlags.workers, laneAuditMaxWorkers)
	}

	namespace, set, err := aerospike.LaneAuditTarget(storeURL)
	if err != nil {
		return nil, release, err
	}

	dryRun := *f.dryRun

	return func(ctx context.Context, chain *audit.Chain, rows laneMapRowInserter) (*audit.Tally, *aerospike.LaneFillReport, error) {
		store, err := openLaneCoverageFiller(ctx, logger, tSettings, storeURL)
		if err != nil {
			return nil, nil, errors.NewStorageError("could not open the aerospike utxo store", err)
		}

		defer func() { _ = store.Close(ctx) }()

		// External stays nil: the fill reads external transactions from the store's own external store.
		opts := laneAuditAerospikeOptions(tSettings, auditFlags, partitions, nil)
		opts.Progress = partitionProgress(say, len(partitions))

		tally, report, err := store.FillLaneCoverage(ctx, chain, aerospike.LaneFillOptions{
			LaneAuditOptions: opts,
			DryRun:           dryRun,
			SentinelRow:      backfillSentinelRow(rows, chain),
		})
		if tally != nil {
			tally.Scope = append(tally.Scope, fmt.Sprintf("aerospike %s.%s partitions %d to %d", namespace, set, partitions[0], partitions[len(partitions)-1]))
		}

		return tally, report, err
	}, release, nil
}

// conversionScanThen runs the conversion's scan, writing the genesis row through chain, then waits
// for the progress lines and prints the fill's counts. On a dry run whose fill would have written
// the genesis row, it lists that row in src, so the audit counts genesis as a real run leaves it.
func conversionScanThen(scan laneConversionScan, chain laneMapRowInserter, src *dryRunRows, stopProgress func(), out io.Writer) laneAuditScan {
	return func(ctx context.Context, walked *audit.Chain) (*audit.Tally, error) {
		tally, report, err := scan(ctx, walked, chain)
		stopProgress()

		if report == nil {
			return tally, err
		}

		if wErr := report.Write(out); wErr != nil && err == nil {
			err = wErr
		}

		if err == nil && report.DryRun && report.Counts[aerospike.FillSlotSentinel] > 0 && len(walked.Blocks) > 0 {
			// A run would insert the row, which the store refuses when genesis holds other rows.
			if err = sentinelRowFits(ctx, src.laneConversionChain, walked.Blocks[0].ID); err == nil {
				src.sentinelAt(walked.Blocks[0].ID)
			}
		}

		return tally, err
	}
}

// slotMarkerWithoutRow is the gap of spent slots holding lane 255 position 1 while the genesis
// block holds no row for that position.
const slotMarkerWithoutRow audit.Count = "spent slot: conversion marker, with no genesis row for it"

// holdsSentinelRow reports that the genesis block's map rows are exactly the lane 255 position 1 row.
func holdsSentinelRow(ctx context.Context, src audit.RowSource, genesisID uint32) (bool, error) {
	stored, err := src.LaneMapRows(ctx, genesisID)
	if err != nil {
		return false, err
	}

	return audit.ConversionRowOnly(stored)
}

// sentinelRowFits fails when the genesis block already holds map rows other than the lane 255
// position 1 row, since a run's insert-only write of that row would then be refused.
func sentinelRowFits(ctx context.Context, src audit.RowSource, genesisID uint32) error {
	stored, err := src.LaneMapRows(ctx, genesisID)
	if err != nil || len(stored) == 0 {
		return err
	}

	same, err := holdsSentinelRow(ctx, src, genesisID)
	if err != nil {
		return err
	}

	if !same {
		return errors.NewProcessingError("genesis block ID %d already holds lane map rows other than the row of lane %d position %d, so a run could not write that row", genesisID, lane.BackfillLane, lane.BackfillSlotSentinel)
	}

	return nil
}

// dryRunRows is the blockchain store as the conversion reads it. After sentinelAt, a block with no
// rows of its own reads as holding the genesis row for lane 255 position 1, which a dry run's fill
// would have written there.
type dryRunRows struct {
	laneConversionChain
	sentinel  bool
	genesisID uint32
}

func (d *dryRunRows) sentinelAt(genesisID uint32) {
	d.sentinel, d.genesisID = true, genesisID
}

func (d *dryRunRows) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	rows, err := d.laneConversionChain.LaneMapRows(ctx, blockID)
	if err != nil || !d.sentinel || blockID != d.genesisID || len(rows) > 0 {
		return rows, err
	}

	return sentinelMapRows()
}

// sentinelMapRows is the map row that lists lane 255 position 1.
func sentinelMapRows() ([]lane.MapRow, error) {
	return lane.BuildMapRows(lane.BackfillLane, roaring64.BitmapOf(lane.BackfillSlotSentinel))
}

// backfillSentinelRow records the map row that lists lane 255 position 1 at the genesis block, the
// position the fill gives a spent slot whose spender has no record. The row is insert-only, so a
// run after one that wrote it writes nothing.
func backfillSentinelRow(rows laneMapRowInserter, chain *audit.Chain) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		if len(chain.Blocks) == 0 || chain.Blocks[0].Height != 0 {
			return errors.NewProcessingError("the walk did not start at genesis, so it has no block for the row of lane %d position %d", lane.BackfillLane, lane.BackfillSlotSentinel)
		}

		built, err := sentinelMapRows()
		if err != nil {
			return err
		}

		return rows.InsertLaneMapRows(ctx, chain.Blocks[0].ID, built)
	}
}

// emptySegmentPlan is what a run records: the manifest header of the segment, or that the newest
// segment is already complete at this best block, so there is nothing to do.
type emptySegmentPlan struct {
	header backfill.Header
	done   *lane.ConversionSegment
}

// planEmptySegment chooses the segment a run at this best block records. A newest segment that is
// complete at the same best block means the run has nothing to do. A newest segment that assigns
// nothing and is not complete is continued when it was recorded at the same best block; otherwise
// a new segment goes above it. A newest segment that assigned positions and is not complete is
// refused: only the run that numbered it can finish it.
func planEmptySegment(ctx context.Context, src laneConversionChain, tipID uint32, tipHash chainhash.Hash) (emptySegmentPlan, error) {
	segments, err := src.LaneConversionSegments(ctx)
	if err != nil {
		return emptySegmentPlan{}, err
	}

	plan := emptySegmentPlan{header: backfill.Header{Segment: 1, First: lane.BackfillFirstPosition, SourceTipBlockID: tipID, SourceTipHash: tipHash}}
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
		return emptySegmentPlan{}, err
	}

	sameTip := newest.SourceTipBlockID == tipID && newest.SourceTipHash == tipHash

	switch {
	case complete && sameTip:
		plan.done = &newest
	case complete:
		// A new segment goes above it.
	case newest.Last >= newest.First:
		return emptySegmentPlan{}, errors.NewProcessingError("conversion segment %d assigned positions %d to %d and is not complete; this build records only a segment that assigns nothing, and cannot finish it", newest.ID, newest.First, newest.Last)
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
			return emptySegmentPlan{}, errors.NewProcessingError("conversion segment %d is the last ID; no segment can follow it", newest.ID)
		}

		plan.header.Segment = newest.ID + 1
	}

	return plan, nil
}

// finishEmptyManifest writes, or continues, the manifest of a segment that assigns nothing and
// returns its segment. A manifest already at path must have the same header, so a run never
// records a manifest written for another segment or best block.
func finishEmptyManifest(path string, h backfill.Header) (lane.ConversionSegment, error) {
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
		return lane.ConversionSegment{}, err
	}

	defer func() { _ = m.Close() }()

	if err = checkEmptyManifest(path, m, h); err != nil {
		return lane.ConversionSegment{}, err
	}

	return m.Finish()
}

// checkEmptyManifest refuses a manifest written for another segment or best block, or one that
// assigns positions.
func checkEmptyManifest(path string, m *backfill.Manifest, h backfill.Header) error {
	if got := m.Header(); got != h {
		return errors.NewProcessingError("manifest %s is for segment %d from position %d at block %s; this run records segment %d from position %d at block %s, so give a new --manifest path",
			path, got.Segment, got.First, got.SourceTipHash, h.Segment, h.First, h.SourceTipHash)
	}

	if len(m.Blocks()) > 0 || m.HasSuffix() {
		return errors.NewProcessingError("manifest %s assigns positions; this build records only a segment that assigns nothing", path)
	}

	return nil
}

// checkManifestPath refuses, before the scan and writing nothing, a --manifest path the run would
// refuse after it: a manifest there that checkEmptyManifest refuses, or a directory that does not
// exist. A file there it cannot read as a manifest is left to finishEmptyManifest.
func checkManifestPath(path string, h backfill.Header) error {
	_, statErr := os.Stat(path)

	switch {
	case statErr == nil:
		m, err := backfill.OpenManifest(path)
		if err != nil {
			return nil //nolint:nilerr // finishEmptyManifest reports it, resuming the manifest if it can
		}

		defer func() { _ = m.Close() }()

		return checkEmptyManifest(path, m, h)
	case !os.IsNotExist(statErr):
		return errors.NewStorageError("could not read manifest %s", path, statErr)
	}

	if info, err := os.Stat(filepath.Dir(path)); err != nil || !info.IsDir() {
		return errors.NewInvalidArgumentError("the directory of manifest %s does not exist", path)
	}

	return nil
}

// runLaneConversion audits the whole store against the main chain, through a scan that may fill
// records as it reads them (laneConversionScan), and, when nothing is left to number or fill,
// records an empty conversion segment at the best block and completes it.
func runLaneConversion(ctx context.Context, src laneConversionChain, scan laneAuditScan, opts laneConversionOptions, out io.Writer) error {
	started := time.Now()

	chain, tip, err := audit.WalkMainChain(ctx, src, 0)
	if err != nil {
		return err
	}

	tipID := chain.Blocks[len(chain.Blocks)-1].ID

	plan, err := planEmptySegment(ctx, src, tipID, tip.Hash)
	if err != nil {
		return err
	}

	if plan.done != nil {
		_, _ = fmt.Fprintf(out, "conversion segment %d is already complete at best block %s at height %d; nothing to do\n", plan.done.ID, tip.Hash, tip.Height)
		return nil
	}

	if !opts.dryRun {
		if err = checkManifestPath(opts.manifest, plan.header); err != nil {
			return err
		}
	}

	_, _ = fmt.Fprintf(out, "best block %s at height %d; %d main-chain blocks\n", tip.Hash, tip.Height, len(chain.Blocks))

	tally, err := scan(ctx, chain)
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
		return errors.NewProcessingError("%s found %d faults; no conversion segment was recorded, and what the fill wrote stays", laneConversionCommand, n)
	}

	allGaps, err := tally.EmptySegmentGaps()
	if err != nil {
		return err
	}

	// A failed read is no gap a later build fills: the reads are run again.
	gaps := slices.DeleteFunc(allGaps, func(g audit.Gap) bool { return audit.IsReadFailure(g.What) })

	if n := tally.Counts[audit.SlotConversionMarker]; n > 0 {
		held, err := holdsSentinelRow(ctx, src, chain.Blocks[0].ID)
		if err != nil {
			return err
		}

		if !held {
			gaps = append(gaps, audit.Gap{What: slotMarkerWithoutRow, N: n})
		}
	}

	for _, g := range gaps {
		_, _ = fmt.Fprintf(out, "gap: %s: %d\n", g.What, g.N)

		if hint, ok := laneConversionGapHints[g.What]; ok {
			_, _ = fmt.Fprintf(out, "  what to do: %s\n", hint)
		}
	}

	incomplete := tally.Incomplete()

	if len(gaps) > 0 {
		failed := ""
		if incomplete > 0 {
			failed = fmt.Sprintf(", and %d reads failed", incomplete)
		}

		return errors.NewProcessingError("the store needs %d kinds of record numbered or filled that this run did not do%s; no segment was recorded, and what the fill wrote stays", len(gaps), failed)
	}

	if incomplete > 0 {
		return errors.NewProcessingError("%s is incomplete: %d reads failed, one of them: %s; no segment was recorded, and what the fill wrote stays, so run it again", laneConversionCommand, incomplete, tally.ReadFailure)
	}

	if opts.dryRun {
		_, _ = fmt.Fprintf(out, "dry run: would record conversion segment %d, empty, from position %d at best block %s at height %d; no manifest written and no segment recorded\n",
			plan.header.Segment, plan.header.First, tip.Hash, tip.Height)

		return nil
	}

	seg, err := finishEmptyManifest(opts.manifest, plan.header)
	if err != nil {
		return err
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

// laneConversionGapHints says what an operator can do about a gap the run left. A gap with no hint
// needs a later build's conversion, which numbers records.
var laneConversionGapHints = map[audit.Count]string{
	slotMarkerWithoutRow:       "slots hold lane 255 position 1 but the genesis block has no row for it, which happens when the blockchain database is restored apart from the UTXO store; restore both from the same point",
	audit.SlotEmpty:            "spent slots the fill left empty; the fill: lines above say why. A record that changed while being filled can be filled by running again with every teranode process stopped, repeated while the fill: lines still count a changed record; a spender whose record holds no position cannot be filled by this build",
	audit.ParentsMissing:       "parent copies the fill left missing; the fill: lines above say why. A record that changed while being filled can be filled by running again with every teranode process stopped, repeated while the fill: lines still count a changed record; the other reasons cannot be filled by this build",
	audit.OwedMoves:            "slot moves still owed; the fill: lines above say why. A move the store refused, or one on a record that changed, can be made by running again with every teranode process stopped, repeated while the fill: lines still count it; the other reasons cannot be made by this build",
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
