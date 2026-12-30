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

const laneConversionLongHelp = `Converts the lane history of a stopped node, or with --count-only numbers it without recording a
segment. Completion makes lane input strict at utxostore_laneMigration shadow from the next start of
every process. The conversion does not change utxostore_laneMigration: to run at lanes, set it to
lanes on every process while they are stopped, on a store that supports lanes. There is no rows
stage.

One scan of the whole store does two things. It audits it, as audit-lane-coverage does, walking
the main chain from genesis. And it numbers it: every readable transaction without a lane position,
other than a coinbase, takes a position in conversion lane 255, block by block in rising height,
then the transactions in no main-chain block (unmined, mined only off the main chain, or conflict
losers) in txid order. Within a block the order is subtree by subtree, in txid order inside each,
from the block and subtree index an Aerospike record names. On utxoset each block is one subtree in
txid order: its coins name no subtree, and a transaction known only from its coins must take the
place it would with its containment row. Positions are this node's own, so the two stores need not
order a block alike. --count-only writes the numbering to the assignment manifest at --manifest. On
Aerospike a run without it writes the manifest only when the store needs nothing numbered; on
utxoset a run that writes writes it before any position (step 2 below). A dry run never writes one.
A store synced at shadow numbers nothing.

On Aerospike a run without --dry-run or --count-only also fills what a store synced at shadow can
still lack, on each record as it reads it: an empty spent slot takes its spender's position, or
lane 255 position 1 when legacy pruning deleted the spender's record (the run first writes the lane
255 row at genesis that lists that position); a master record without a copy of its parents'
positions gets one when every parent's record holds a position, with lane 255 position 1 for a
parent whose record legacy pruning deleted; and each slot move a record lists
as owed is made, as the pruner makes it, and settled. A record's changes are one write, made only
if the record is unchanged since it was read, so a run stopped at any point can be run again and
does not write a change twice. Lines starting "fill:" count what was filled and why anything was
not. An Aerospike store is only read on a --count-only run.

On utxoset a run without --dry-run or --count-only writes the numbering and what the store lacks,
each write only where a row holds nothing, so a run killed at any point is resumed by the next
with the same --manifest:
  1. Repairs. A main-chain block whose rows miss a lane 0 to 253 position the store says it took
     gets it added, with one "repair:" line per block and lane giving the positions its rows listed
     before and after. The positions come from containment rows naming the block or, for a block
     no containment row names any more, from unspent outputs and spend journal rows whose stored
     block it is, 1,440 or more below the best block; and from preserved rows naming it. A position another main-chain block's rows already list stops the
     run.
  2. The manifest is written and its segment recorded before any position, so every lane 255
     value a killed run leaves lies inside a recorded segment. A recorded segment is written again
     from its manifest, never numbered afresh; if the best block moved since, the node is reset.
  3. The lane map rows, 1,000 blocks a call with up to 4 calls at once: every block's lane 255 row,
     then the lane 254 row of each block whose coinbase takes its position. No position is
     written on a record before every row is.
  4. The positions, on each identity, containment, preserved and spend journal row that holds
     none: the numbering's, each coinbase's lane 254 position of its lowest main-chain block, and
     a position a transaction holds on one row, copied to its rows without one. It reads the txids
     of the rows without a position once, keeps up to 16,000,000, writes them 5,000 transactions
     to a statement with up to 8 statements at once, and goes on, so a store seeded without
     seeding=true, with hundreds of millions of rows without a position, is written in many
     rounds, slowly. A transaction with a row and no position that no position file names stops
     the run before step 5: the scan judged every row, so it is a fault, and the conversion is not
     complete.
  5. The unspent outputs, one partition at a time, with up to 16 connections, by updates that stay
     on their page: each page is written in several bands of the few rows its free room holds, with
     other page ranges written between two bands of one page, so the room of the old row versions
     is freed in between. Before each partition it prints the free disk (the least across the data
     directory, pg_wal and the tablespaces, read on this host, so run it on the database's host)
     and stops if that is below 20 GiB. While it writes a partition it reads the free disk every
     5 seconds and stops that partition's writers, with the reason, when it is below 20 GiB or
     cannot be read: the write-ahead log can grow by tens of GiB within one partition. What was
     written stays; free space and run again. About every minute it prints the pages done. An
     unspent output with no position that no position file names is an error: the rest of its
     partition is written, no later partition is, and the conversion is not complete. It lowers
     max_wal_size to 16GB for this step only, recording the server's
     value first and putting it back when the step ends; a run killed outright leaves it lowered,
     and the line "coins: max_wal_size lowered" gives the statement that puts it back by hand
     (then SELECT pg_reload_conf()); otherwise the next writing run puts it
     back first, once its stores are open (a dry run leaves it). That needs a superuser, or a
     user granted pg_read_all_settings, ALTER SYSTEM ON PARAMETER max_wal_size and EXECUTE ON
     FUNCTION pg_reload_conf(), and CREATE on the schema, for the table that records the
     server's value. Without them it stops first. Reading the free disk needs a superuser or
     pg_read_all_settings too (it reads data_directory), also when max_wal_size is already 16GB
     or lower and is left.
  6. Parent copies, from a record's inputs when each parent's rows hold one position, with lane
     255 position 1 for a parent with no rows, after writing the genesis row that lists it. A
     record written below the checkpoint stores no inputs and gets none.
Lines starting "write:" and "coins:" count what was written. A run that wrote anything then reads
both databases afresh and audits the written store in the same run, as a second run would, and
records the segment complete. If that second pass writes again, the store changed under the run or
the writes did not converge: the run stops, and running it again with the same --manifest, every
process still stopped, continues.

Before anything is written it checks the reserved lanes. Lane 254 may hold a coinbase's own
position at one of its blocks, which includes both 2010 coinbases that two blocks hold. Lane 255
may hold positions of recorded conversion segments, and in a spent slot the checkpoint marker
(position 0) and the conversion's slot marker (position 1). Anything else in either lane, a spent
slot in lane 254, or a lease hand-out in either lane is a fault.

On Aerospike this build writes no numbered position, so it completes only a store that needs
nothing numbered: one synced at shadow, where every record already holds its lane position. It
records an empty conversion segment, which assigns no position, at the frozen best block. The
store is complete when the audit finds no fault and every count is one an empty segment accepts:
own positions in lanes 0 to 253, coinbases in lane 254 at one of their blocks, parent copies
holding one entry per distinct parent (or present, where the store keeps no inputs to count them
by), spent slots holding a spender position, the checkpoint marker, a frozen output or lane 255
position 1 (the fill's placeholder, accepted only while the genesis block holds the row for it),
pages holding no position or their master's, pages whose master record is gone, unmined or
off-chain records, records whose block's rows list them, utxoset coins the rows check queued or
skipped, and one main-chain block without rows below the first with rows (genesis). A transaction
record whose own position is in lane 255 is refused, and so is a utxoset coin or journal row
holding a lane 255 position outside every recorded segment; positions on pages whose master is
gone are not checked by lane. Anything else is listed as a gap and the command exits 1 having
recorded no segment; what the fill wrote stays. A read that fails during the scan is no gap: the
command exits 1, recording no segment, and can be run again.

On utxoset, completion also accepts what its writes leave: lane 255 positions inside recorded
segments, coinbases stored before coinbases took lane 254 (each checked against its block's rows),
records with neither a parent copy nor stored inputs, and any number of main-chain blocks without
rows, or with only lane 254 and 255 rows, below the first block with lane 0 to 253 rows, and
main-chain blocks with mined_set and no rows above it that no record or coin names a position in
(such as a block of only a coinbase, mined before coinbases took lane 254).

On both stores, every main-chain block except genesis whose lane map rows list no lane 254 position
gets one before the segment is recorded complete: the position of its coinbase, which is its block
ID. A block whose mined step has not run is left, since that step writes its rows. Running the
command again on a store already recorded complete adds them and leaves the segment complete. Every
teranode process must be stopped while it runs. --dry-run and --count-only add none.

When the store is complete it writes the assignment manifest at --manifest, records the segment
in the blockchain database, adds those coinbase rows, reads the best block again, and records the
segment complete with a digest of the audit's counts. Each step can be repeated: run again after a
failure at any point and it continues. A segment already complete at the same best block stays
complete: a run adds any coinbase rows that are missing and stops before the scan; with --dry-run or
--count-only it reports how many are missing and stops there too. If the best block moved after a
segment that assigns nothing was recorded but before it completed, the run records a new segment
above it, and needs a new --manifest path. On utxoset a segment that assigned positions is not
replaced: the node is reset (step 2).

--count-only writes the manifest of the numbering when the scan finds no fault and no read fails,
gaps or not, prints how many positions it assigns in how many blocks and lists the gaps, and records
no segment and no position. A fault or a failed read stops it before the manifest, as it stops a run
without it, and so does a main-chain block without mined_set: its mined step has not finished, so
its transactions could be counted in the suffix. Run it again with the same --manifest after a
failure: it writes the manifest again, or checks a finished one against the frozen store and refuses
one that the store no longer gives. A store synced at shadow gets the manifest of an empty segment.

The scan builds its numbering index, and on Aerospike a run that numbers a manifest from it also
builds the set of placed transactions, in a new directory under --work-dir (default: the directory
of --manifest, or the system temp directory for a --dry-run without one), and removes it at the end,
saying so if it cannot. utxoset builds no such set: its index places each transaction once. The
index takes disk in proportion to the records the scan reads (on utxoset, every row of every table),
the set in proportion to the transactions numbered. A utxoset run that writes also builds, in the
same directory, the position files its coin step reads: 40 bytes per transaction written (about 15
GB on mainnet, twice that while they are sorted). Memory holds one block's numbered txids at a time,
and the whole suffix while it is sorted and written: up to five full copies of it (the list read,
the sorted and the ordered copies, the record and its frame), so about 160 bytes a suffix txid
before the garbage collector frees the earlier ones. On Aerospike, --seen-cache-mib sets the set's
block cache in MiB (default 64): a larger cache spends memory to read the disk less often for each
transaction placed. It has no effect on utxoset. Each of the two also holds write buffers: the
numbering index holds up to 768 MiB, and up to twice that while it is read for numbering; the set
holds up to 192 MiB. A run that is killed leaves its directory, named convert-lane-history- and a
random suffix, behind: remove it once no run is going.

Stop every teranode process first. The command reads the best block at the start, after the scan
and before it records completion, and fails if it moved. It does not detect a process that writes
records without storing a block.

--dry-run runs the scan and the checks and prints the segment it would record, but fills nothing
and writes no lane map row, manifest or segment: the "fill:" and "repair:" lines count what a run
would fill or repair, and the audit counts each record as that run would leave it. On utxoset it
also prints how many transactions a run would number and coinbases it would position. When the newest segment is already complete at the best block it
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
dry run or a run that finds a gap. On Aerospike it also opens the UTXO store with its normal
startup, even on a dry run: that registers the Lua module, creates the indexes if they are
missing, writes and deletes one probe record, and, on a namespace that has no layout marker yet,
writes one that records utxostore_utxoBatchSize as this command is configured, so run it with
the node's own settings.`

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
		manifest:      fs.String("manifest", "", "Path of the assignment manifest to write, or to use again after a failed run"),
		dryRun:        fs.Bool("dry-run", false, "Write no manifest and record no segment; see --help for what it still does"),
		countOnly:     fs.Bool("count-only", false, "Write the numbering's manifest and record no segment"),
		workDir:       fs.String("work-dir", "", "Directory for the numbering's scratch data, removed at the end (default: the directory of --manifest)"),
		seenCacheMiB:  fs.Int("seen-cache-mib", backfill.ScratchCacheMiB, "Aerospike only: block cache, in MiB, of the set of placed transactions; utxoset builds no such set"),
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
	InsertLaneConversionBlocks(ctx context.Context, segment uint32, blocks []lane.ConversionBlock) error
	AddLaneMapPositions(ctx context.Context, blockID uint32, laneNum uint8, positions *roaring64.Bitmap) (before, after uint64, err error)
	WriteLaneMapBatch(ctx context.Context, mode lane.RowsMode, blocks []lane.BlockRowSet) (int, error)
	LaneCap(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error)
	laneMapRowInserter
}

// laneMapRowInserter records a block's lane map rows, insert-only (blockchain.Store.InsertLaneMapRows).
type laneMapRowInserter interface {
	InsertLaneMapRows(ctx context.Context, blockID uint32, rows []lane.MapRow) error
}

// openLaneConversionSeen opens the set of placed transactions; a test replaces it to see the cache.
var openLaneConversionSeen = backfill.OpenDiskSeen

var openLaneConversionChain = func(logger ulogger.Logger, tSettings *settings.Settings) (laneConversionChain, error) {
	return newLaneAuditBlockchainStore(logger, laneAuditStoreURL(tSettings.BlockChain.StoreURL), tSettings)
}

// openLaneConversionPool opens the pool the conversion writes utxoset through; a test replaces it.
var openLaneConversionPool = utxoset.OpenLaneConversionPool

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

	// writes is set for a store the conversion writes positions to (utxoset), writer on a run that
	// writes them: neither a dry run nor a --count-only run gets a writer.
	writes bool
	writer laneConversionWriter
}

// laneConversionWriter writes what a run numbered and filled to the UTXO store
// (utxosetConversionWriter); a test stands in for it.
type laneConversionWriter interface {
	WriteRecords(ctx context.Context, source utxoset.CoinSource, out io.Writer) (utxoset.LaneWriteCounts, int64, error)
	FillParentCopies(ctx context.Context, sentinelRow func(context.Context) error) (utxoset.ParentCopyFill, error)
	WriteCoins(ctx context.Context, source utxoset.CoinSource, out io.Writer) (int64, error)
	RecoverCoinStep(ctx context.Context, out io.Writer) error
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

		view := &dryRunRows{laneConversionChain: chain}
		opts := f.options()

		if storeURL := tSettings.UtxoStore.UtxoStore; storeURL != nil && storeURL.Scheme == utxo.NettingStoreScheme {
			opts.writes = true

			if !opts.dryRun && !opts.countOnly {
				pool, pErr := openLaneConversionPool(ctx, storeURL)
				if pErr != nil {
					return pErr
				}

				defer pool.Close()

				opts.writer = utxosetConversionWriter{pool: pool}
			}
		}

		return runLaneConversion(ctx, laneConversionSource(chain, view, !opts.dryRun && !opts.countOnly), conversionScanThen(scan, chain, view, stopProgress, out), opts, out)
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
// what it filled; rows takes the genesis row for lane 255 position 1. On utxoset, and on a
// --count-only run, it only reads, as audit-lane-coverage does, and returns no fill report. Either
// way it numbers into numbering when that is not nil.
type laneConversionScan func(ctx context.Context, chain *audit.Chain, rows laneMapRowInserter, numbering *backfill.SourceIndex) (*audit.Tally, *aerospike.LaneFillReport, error)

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
// what it opened for the scan. A --count-only run takes the audit's read-only scan on Aerospike too,
// so it opens no UTXO store and writes nothing to it.
func laneConversionScanFor(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, f *laneConversionFlags, say func(string)) (laneConversionScan, func(), error) {
	auditFlags := wholeStoreAuditFlags(*f.workers, *f.samples, *f.parentSamples)

	storeURL := tSettings.UtxoStore.UtxoStore
	if storeURL == nil || storeURL.Scheme == utxo.NettingStoreScheme || *f.countOnly {
		scan, release, err := pickLaneAuditScan(ctx, logger, tSettings, auditFlags, say)
		if err != nil {
			return nil, release, err
		}

		return func(ctx context.Context, chain *audit.Chain, _ laneMapRowInserter, numbering *backfill.SourceIndex) (*audit.Tally, *aerospike.LaneFillReport, error) {
			tally, err := scan(ctx, chain, numbering)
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

	return func(ctx context.Context, chain *audit.Chain, rows laneMapRowInserter, numbering *backfill.SourceIndex) (*audit.Tally, *aerospike.LaneFillReport, error) {
		store, err := openLaneCoverageFiller(ctx, logger, tSettings, storeURL)
		if err != nil {
			return nil, nil, errors.NewStorageError("could not open the aerospike utxo store", err)
		}

		defer func() { _ = store.Close(ctx) }()

		// External stays nil: the fill reads external transactions from the store's own external store.
		opts := laneAuditAerospikeOptions(tSettings, auditFlags, partitions, nil, numbering)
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
	return func(ctx context.Context, walked *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
		tally, report, err := scan(ctx, walked, chain, numbering)
		stopProgress()

		if report == nil {
			return tally, err
		}

		if wErr := report.Write(out); wErr != nil && err == nil {
			err = wErr
		}

		if err == nil && report.DryRun && report.Counts[aerospike.FillSlotSentinel]+report.Counts[aerospike.FillCopySentinel] > 0 && len(walked.Blocks) > 0 {
			// A run would insert the row, which the store refuses when genesis holds other rows.
			if err = sentinelRowFits(ctx, src.laneConversionChain, walked.Blocks[0].ID); err == nil {
				src.sentinelAt(walked.Blocks[0].ID)
			}
		}

		return tally, err
	}
}

// slotMarkerWithoutRow and copyMarkerWithoutRow are the gaps of spent slots and parent copies
// holding lane 255 position 1 while the genesis block holds no row for that position.
const (
	slotMarkerWithoutRow audit.Count = "spent slot: conversion marker, with no genesis row for it"
	copyMarkerWithoutRow audit.Count = "parent copy: conversion marker, with no genesis row for it"
)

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

	// extra holds, per block and lane, the positions a run's repair would add (add).
	extra map[uint32]map[uint8]*roaring64.Bitmap
}

// laneConversionSource is the store a run reads and writes through: the blockchain store itself for
// a run that writes, and view, which lists what a run would write and refuses a batch write, for a
// dry run and a --count-only run.
func laneConversionSource(chain laneConversionChain, view *dryRunRows, writes bool) laneConversionChain {
	if writes {
		return chain
	}

	return view
}

// WriteLaneMapBatch refuses: a run reading through d writes no rows.
func (d *dryRunRows) WriteLaneMapBatch(context.Context, lane.RowsMode, []lane.BlockRowSet) (int, error) {
	return 0, errors.NewProcessingError("a dry run writes no lane map rows")
}

func (d *dryRunRows) sentinelAt(genesisID uint32) {
	d.sentinel, d.genesisID = true, genesisID
}

func (d *dryRunRows) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	rows, err := d.laneConversionChain.LaneMapRows(ctx, blockID)
	if err != nil {
		return nil, err
	}

	if d.sentinel && blockID == d.genesisID && len(rows) == 0 {
		if rows, err = sentinelMapRows(); err != nil {
			return nil, err
		}
	}

	return d.withExtra(blockID, rows)
}

// sentinelMapRows is the map row that lists lane 255 position 1.
func sentinelMapRows() ([]lane.MapRow, error) {
	return lane.BuildMapRows(lane.BackfillLane, roaring64.BitmapOf(lane.BackfillSlotSentinel))
}

// backfillSentinelRow records the map row that lists lane 255 position 1 at the genesis block, the
// position the fill gives a spent slot whose spender has no record, or a parent copy entry whose
// parent has no record. The row is insert-only, so a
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

// segmentPlan is the segment a run numbers and records: its manifest header and every segment
// already recorded, or the newest segment when it is already complete at this best block, so there
// is nothing to do.
type segmentPlan struct {
	header   backfill.Header
	segments []lane.ConversionSegment
	done     *lane.ConversionSegment

	// resume is the newest segment when it assigned positions and is not complete at this best
	// block: a run writes its manifest's positions again, writing only what is missing, and never
	// numbers afresh, since a half-written store would number differently.
	resume *lane.ConversionSegment

	// continued is the newest segment when it assigned nothing, is not complete and was recorded
	// at this best block (by --reopen, or by a run that found nothing to number), so the run
	// continues it. A run that finds transactions to number numbers them as a new segment above it.
	continued *lane.ConversionSegment
}

// planSegment chooses the segment a run at this best block numbers. A newest segment that is
// complete at the same best block means the run has nothing to do. A newest segment that assigns
// nothing and is not complete is continued when it was recorded at the same best block; otherwise
// a new segment goes above it. A newest segment that assigned positions and is not complete is
// resumed by a store whose conversion writes positions (writes) at the same best block, and refused
// otherwise: at another best block its manifest no longer matches the chain.
func planSegment(ctx context.Context, src laneConversionChain, tipID uint32, tipHash chainhash.Hash, writes bool) (segmentPlan, error) {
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
	case newest.Last >= newest.First && sameTip && writes:
		// A run that writes positions stopped before completing it: write what it left, from its
		// manifest.
		plan.header.Segment, plan.header.First = newest.ID, newest.First
		plan.resume = &newest

		return plan, nil
	case newest.Last >= newest.First && writes:
		return segmentPlan{}, errors.NewProcessingError("conversion segment %d assigned positions %d to %d and is not complete, and the best block moved since, so its manifest no longer matches the chain; some records may hold its positions, so the node is reset rather than converted", newest.ID, newest.First, newest.Last)
	case newest.Last >= newest.First:
		return segmentPlan{}, errors.NewProcessingError("conversion segment %d assigned positions %d to %d and is not complete; this store's conversion writes no positions, so it cannot finish it", newest.ID, newest.First, newest.Last)
	case sameTip:
		// Recorded by a run that stopped before completing it: continue it.
		plan.header.Segment, plan.header.First = newest.ID, newest.First
		plan.continued = &newest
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
	m, err := existingSegmentManifest(path, h)
	if err != nil || m != nil {
		return m, err
	}

	return backfill.CreateManifest(path, h)
}

// existingSegmentManifest opens the manifest at path for writing, and returns nil when nothing is
// there. A manifest there must have the same header.
func existingSegmentManifest(path string, h backfill.Header) (*backfill.Manifest, error) {
	_, statErr := os.Stat(path)

	switch {
	case statErr == nil:
		m, err := backfill.ResumeManifest(path)
		if err != nil {
			return nil, err
		}

		if err = checkManifestHeader(path, m, h); err != nil {
			_ = m.Close()

			return nil, err
		}

		return m, nil
	case os.IsNotExist(statErr):
		return nil, nil
	default:
		return nil, errors.NewStorageError("could not read manifest %s", path, statErr)
	}
}

// numberManifest writes the manifest of the segment from the numbering index, and returns its
// segment and how many blocks it numbers in. Nothing at opts.manifest: it is written whole. A
// finished manifest with this run's header, left by a run killed before it recorded the segment:
// NumberStream checks it against the index and refuses one the frozen source no longer gives. An
// unfinished one with this run's header, left by a tool that wrote in place, was never recorded as
// a segment, and is replaced. A set of placed transactions is built afresh under work on every run,
// unless the store's conversion writes positions: there the index places each transaction once.
func numberManifest(ctx context.Context, opts laneConversionOptions, h backfill.Header, index *backfill.SourceIndex, chain *audit.Chain, work string, out io.Writer) (lane.ConversionSegment, int, error) {
	m, err := existingSegmentManifest(opts.manifest, h)
	if err != nil {
		return lane.ConversionSegment{}, 0, err
	}

	if m != nil {
		defer func() { _ = m.Close() }()
	}

	var seen backfill.Seen

	if !opts.writes {
		disk, seenErr := openLaneConversionSeen(filepath.Join(work, "seen"), opts.seenCacheMiB)
		if seenErr != nil {
			return lane.ConversionSegment{}, 0, seenErr
		}

		seen = disk

		// A set that cannot close or be removed is reported, as the numbering index is, and keeps the
		// numbering: each duplicate check read the set before adding to it, and Add refuses once a
		// background error is stored.
		defer func() {
			if closeErr := disk.Close(); closeErr != nil {
				_, _ = fmt.Fprintf(out, "could not close the set of placed transactions in %s: %v\n", work, closeErr)
			}
		}()
	}

	number := func(m *backfill.Manifest) (lane.ConversionSegment, error) {
		return index.Number(ctx, m, chain, seen)
	}

	switch {
	case m == nil:
		return backfill.WriteManifest(opts.manifest, h, number)
	case m.Finished():
		seg, err := number(m)

		return seg, len(m.Blocks()), err
	default:
		return backfill.ReplaceManifest(m, number)
	}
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
		return errors.NewProcessingError("manifest %s assigns positions; this store's conversion records only a segment that assigns nothing", path)
	}

	return nil
}

// checkManifestPath refuses, before the scan and writing nothing, a --manifest path the run would
// refuse after it: a manifest there for none of the headers the run may record, one that assigns
// positions unless the run only counts (which continues it), or a directory that does not exist. A
// file there it cannot read as a manifest is left to the run, which resumes the manifest if it can.
func checkManifestPath(path string, headers []backfill.Header, countOnly bool) error {
	_, statErr := os.Stat(path)

	switch {
	case statErr == nil:
		m, err := backfill.OpenManifest(path)
		if err != nil {
			return nil //nolint:nilerr // the run reports it, resuming the manifest if it can
		}

		defer func() { _ = m.Close() }()

		var first error

		for _, h := range headers {
			check := checkEmptyManifest
			if countOnly {
				check = checkManifestHeader
			}

			err = check(path, m, h)
			if err == nil {
				return nil
			}

			if first == nil {
				first = err
			}
		}

		return first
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

// runLaneConversion runs one pass of the conversion (runLaneConversionPass). A pass that wrote
// leaves a store the audit has not yet judged, so a second pass follows in the same run, reading the
// databases afresh as a run started after the first would: it audits what was written and completes
// the segment. A second pass that writes too means the store changed under the run, or the writes did
// not converge, and the run stops.
func runLaneConversion(ctx context.Context, src laneConversionChain, scan laneAuditScan, opts laneConversionOptions, out io.Writer) error {
	started := time.Now()

	wrote, err := runLaneConversionPass(ctx, src, scan, opts, started, out)
	if err != nil || wrote == 0 {
		return err
	}

	_, _ = fmt.Fprintf(out, "wrote %d rows and lane map additions in %s; the audit of the written store starts\n", wrote, time.Since(started).Round(time.Second))

	wrote, err = runLaneConversionPass(ctx, src, scan, opts, started, out)
	if err != nil {
		return err
	}

	if wrote > 0 {
		return errors.NewProcessingError("the audit pass of the written store wrote %d more rows and lane map additions, so the store changed under the run or the run did not converge; the segment is not complete: run %s again with the same --manifest, every teranode process stopped", wrote, laneConversionCommand)
	}

	return nil
}

// runLaneConversionPass audits and numbers the whole store against the main chain in one scan, which
// may fill records as it reads them (laneConversionScan). With countOnly it writes the numbering's
// manifest and stops. Otherwise, when nothing is left to number or fill, it records an empty
// conversion segment at the best block and completes it. A pass that writes returns how many rows
// and lane map additions it wrote, before it judges the store, which the next pass audits; one that
// writes none goes on to complete the segment. started is when the run began, for its timings.
func runLaneConversionPass(ctx context.Context, src laneConversionChain, scan laneAuditScan, opts laneConversionOptions, started time.Time, out io.Writer) (int64, error) {
	// A coin step killed before its end leaves max_wal_size lowered server-wide. A writing run puts
	// it back first, before it reads the chain, so no check that stops it later leaves it lowered.
	if opts.writer != nil && !opts.dryRun && !opts.countOnly {
		if err := opts.writer.RecoverCoinStep(ctx, out); err != nil {
			return 0, err
		}
	}

	chain, tip, err := audit.WalkMainChain(ctx, src, 0)
	if err != nil {
		return 0, err
	}

	tipID := chain.Blocks[len(chain.Blocks)-1].ID

	plan, err := planSegment(ctx, src, tipID, tip.Hash, opts.writes)
	if err != nil {
		return 0, err
	}

	if plan.done != nil {
		// A build before the coinbase rows were written may have recorded this segment, so its blocks
		// may lack the row. The segment stays complete while they are added.
		fill, fillErr := fillCoinbaseRows(ctx, src, chain.Blocks, !opts.dryRun && !opts.countOnly, out)
		if fillErr != nil {
			return 0, fillErr
		}

		if err = sameBestBlock(ctx, src, tip, "the coinbase row fill"); err != nil {
			return 0, err
		}

		switch {
		case fill.added == 0:
			_, _ = fmt.Fprintf(out, "conversion segment %d is already complete at best block %s at height %d; nothing to do\n", plan.done.ID, tip.Hash, tip.Height)
		case opts.dryRun || opts.countOnly:
			_, _ = fmt.Fprintf(out, "conversion segment %d is already complete at best block %s at height %d; a run would add the coinbase row of %d blocks\n", plan.done.ID, tip.Hash, tip.Height, fill.added)
		default:
			_, _ = fmt.Fprintf(out, "conversion segment %d is already complete at best block %s at height %d; added the coinbase row of %d blocks\n", plan.done.ID, tip.Hash, tip.Height, fill.added)
		}

		return 0, nil
	}

	if !opts.dryRun {
		// A run that writes continues a manifest that assigns positions, as a count does. A run that
		// continues an empty segment may number the next one instead (see plan.continued below), so a
		// manifest for either passes here; the run checks the one it uses once the scan decides.
		headers := []backfill.Header{plan.header}
		if c := plan.continued; c != nil && c.ID != ^uint32(0) {
			next := plan.header
			next.Segment = c.ID + 1
			headers = append(headers, next)
		}

		if err = checkManifestPath(opts.manifest, headers, opts.countOnly || opts.writer != nil); err != nil {
			return 0, err
		}
	}

	_, _ = fmt.Fprintf(out, "best block %s at height %d; %d main-chain blocks\n", tip.Hash, tip.Height, len(chain.Blocks))

	if err = refuseReservedGrants(ctx, src, tip.Height); err != nil {
		return 0, err
	}

	chain.Namespace = &audit.Namespace{Segments: plan.segments}

	work, err := os.MkdirTemp(opts.workDir, laneConversionCommand+"-")
	if err != nil {
		return 0, errors.NewStorageError("could not create a work directory in %q", opts.workDir, err)
	}

	defer func() {
		if rmErr := os.RemoveAll(work); rmErr != nil {
			_, _ = fmt.Fprintf(out, "could not remove the work directory %s, so remove it by hand: %v\n", work, rmErr)
		}
	}()

	index, err := backfill.OpenSourceIndex(filepath.Join(work, "index"))
	if err != nil {
		return 0, err
	}

	defer func() {
		if closeErr := index.Close(); closeErr != nil {
			_, _ = fmt.Fprintf(out, "could not close the numbering index in %s: %v\n", work, closeErr)
		}
	}()

	tally, err := scan(ctx, chain, index)
	if err != nil {
		return 0, err
	}

	// A best block that moved during the scan means teranode is running: stop before the repair
	// writes. It narrows the window rather than closing it; the check after the row check repeats it.
	if err = sameBestBlock(ctx, src, tip, "the scan"); err != nil {
		return 0, err
	}

	// The repair writes rows only on a run that writes; otherwise it lists them in view, so the
	// audit counts each block as a run leaves it.
	view := asDryRunRows(src)
	writing := opts.writer != nil && !opts.dryRun && !opts.countOnly

	// Repairs take a block's positions from its records and coins, so a scan with faults or failed
	// reads writes none: they are only listed, and the faults stop the run below. Faults the row
	// comparison finds (audit.Compare, after this) can follow written repairs; each adds only a
	// position the store says its block took, so it stays true and a later run finds it in place.
	repairWrite := writing && tally.Faults() == 0 && tally.Incomplete() == 0

	repaired, err := repairRows(ctx, src, view, chain, tally, repairWrite, out)
	if err != nil {
		return 0, err
	}

	tally.DropRepairs()

	if repaired > 0 && !writing && !opts.dryRun && !opts.countOnly {
		return 0, errors.NewProcessingError("%d block lanes need repairing and this store's run writes none; nothing was recorded", repaired)
	}

	found, err := audit.Compare(ctx, view, tally, opts.samples)
	if err != nil {
		return 0, err
	}

	if err = sameBestBlock(ctx, src, tip, "the repair and the row check"); err != nil {
		return 0, err
	}

	if err = tally.Report(out, found); err != nil {
		return 0, err
	}

	// A utxoset store has no fill: only the repair writes before the segment is recorded.
	left := "what the fill wrote stays"

	switch {
	case opts.writes && repairWrite && repaired > 0:
		left = "what the repair wrote stays"
	case opts.writes:
		left = "this run wrote nothing"
	case repairWrite && repaired > 0:
		left = "what the fill and the repair wrote stays"
	}

	recorded := "no conversion segment was recorded"
	if plan.resume != nil {
		recorded = fmt.Sprintf("conversion segment %d stays recorded and unfinished", plan.resume.ID)
	}

	if n := tally.Faults(); n > 0 {
		return 0, errors.NewProcessingError("%s found %d faults; %s, and %s", laneConversionCommand, n, recorded, left)
	}

	// A segment recorded as assigning nothing cannot take a numbering under its ID, so transactions
	// found to number go in a new segment above it, which leaves it below, unfinished and empty, as a
	// best block that moved would.
	if c := plan.continued; c != nil && tally.Counts[audit.NumberInBlock]+tally.Counts[audit.NumberInSuffix] > 0 {
		if c.ID == ^uint32(0) {
			return 0, errors.NewProcessingError("conversion segment %d is the last ID; no segment can follow it", c.ID)
		}

		plan.header.Segment, plan.continued = c.ID+1, nil
	}

	incomplete := tally.Incomplete()

	if writing {
		// A failed read can hide a transaction, so a run that numbers needs a whole scan; and a block
		// whose mined step has not run would put its transactions in the suffix.
		if incomplete > 0 {
			return 0, errors.NewProcessingError("%s is incomplete: %d reads failed, one of them: %s; %s, nothing was numbered, and %s, so run it again", laneConversionCommand, incomplete, tally.ReadFailure, recorded, left)
		}

		if err = refuseUnwritable(ctx, src, chain, tally, out, recorded, left); err != nil {
			return 0, err
		}

		wrote, wErr := writeConversion(ctx, src, opts.writer, plan, index, chain, tally, work, opts, out)
		if wErr != nil {
			return 0, wErr
		}

		if wrote > 0 {
			return wrote, nil
		}
	}

	allGaps, err := tally.EmptySegmentGaps()
	if err != nil {
		return 0, err
	}

	// A failed read is no gap a later build fills: the reads are run again.
	gaps := slices.DeleteFunc(allGaps, func(g audit.Gap) bool { return audit.IsReadFailure(g.What) })

	slots, copies := tally.Counts[audit.SlotConversionMarker], tally.Counts[audit.ParentsConversionMarker]
	if slots+copies > 0 {
		held, err := holdsSentinelRow(ctx, view, chain.Blocks[0].ID)
		if err != nil {
			return 0, err
		}

		if !held && slots > 0 {
			gaps = append(gaps, audit.Gap{What: slotMarkerWithoutRow, N: slots})
		}

		if !held && copies > 0 {
			gaps = append(gaps, audit.Gap{What: copyMarkerWithoutRow, N: copies})
		}
	}

	for _, g := range gaps {
		_, _ = fmt.Fprintf(out, "gap: %s: %d\n", g.What, g.N)

		hint, ok := laneConversionGapHints[g.What]
		if w, has := laneConversionWriteHints[g.What]; has && opts.writes {
			hint, ok = w, true
		}

		if ok {
			_, _ = fmt.Fprintf(out, "  what to do: %s\n", hint)
		}
	}

	if opts.dryRun && opts.writes && !opts.countOnly && incomplete == 0 {
		// The writing run's checks, with or without gaps, so a dry run never promises what it refuses.
		// A count-only dry run checks what --count-only does, which writes no position.
		if err = refuseUnwritable(ctx, src, chain, tally, out, recorded, left); err != nil {
			return 0, err
		}

		if len(gaps) > 0 {
			return 0, dryRunWrites(tally, plan, out)
		}
	}

	if len(gaps) > 0 && !opts.countOnly {
		failed := ""
		if incomplete > 0 {
			failed = fmt.Sprintf(", and %d reads failed", incomplete)
		}

		return 0, errors.NewProcessingError("the store needs %d kinds of record numbered or filled that this run did not do%s; %s, and %s", len(gaps), failed, recorded, left)
	}

	if incomplete > 0 {
		return 0, errors.NewProcessingError("%s is incomplete: %d reads failed, one of them: %s; %s, and %s, so run it again", laneConversionCommand, incomplete, tally.ReadFailure, recorded, left)
	}

	// A main-chain block without mined_set has not finished its mined step, so its transactions may
	// name no block and a count would put them in the suffix: with rows or without, and on a store
	// with no rows at all.
	if n := unfinishedBlocks(chain); opts.countOnly && n > 0 {
		return 0, errors.NewProcessingError("%d main-chain blocks have no mined_set because their mined step has not run, so their transactions would be counted in the suffix; start teranode so the mined step runs, stop it, and run again; nothing was recorded", n)
	}

	if opts.countOnly {
		return 0, countLaneConversion(ctx, tally, plan, index, chain, work, opts, out)
	}

	if opts.dryRun {
		// A dry run counts the coinbase rows the run would add before it completes the segment.
		if _, err = fillCoinbaseRows(ctx, src, chain.Blocks, false, out); err != nil {
			return 0, err
		}

		if r := plan.resume; r != nil {
			_, _ = fmt.Fprintf(out, "dry run: would record conversion segment %d complete: positions %d to %d, at best block %s at height %d; nothing recorded\n",
				r.ID, r.First, r.Last, tip.Hash, tip.Height)

			return 0, nil
		}

		_, _ = fmt.Fprintf(out, "dry run: would record conversion segment %d, empty, from position %d at best block %s at height %d; no manifest written and no segment recorded\n",
			plan.header.Segment, plan.header.First, tip.Hash, tip.Height)

		return 0, nil
	}

	var seg lane.ConversionSegment

	if plan.resume != nil {
		// Every write of the recorded segment is in place: this run found none left to make.
		seg = *plan.resume
	} else {
		if seg, _, err = numberManifest(ctx, opts, plan.header, index, chain, work, out); err != nil {
			return 0, err
		}

		if seg.Last >= seg.First {
			return 0, errors.NewProcessingError("manifest %s assigns positions %d to %d; this store's conversion writes no positions, so it records only a segment that assigns nothing; remove the manifest before running again", opts.manifest, seg.First, seg.Last)
		}
	}

	if err = src.InsertLaneConversionSegment(ctx, seg); err != nil {
		return 0, err
	}

	if err = sameBestBlock(ctx, src, tip, "recording the segment"); err != nil {
		return 0, err
	}

	// Every main-chain block gets its coinbase row before the segment completes, so a run killed
	// here leaves the segment unfinished and the next run finishes it.
	if _, err = fillCoinbaseRows(ctx, src, chain.Blocks, true, out); err != nil {
		return 0, err
	}

	if err = sameBestBlock(ctx, src, tip, "the coinbase row fill"); err != nil {
		return 0, err
	}

	digest := tally.Digest(seg)

	if err = src.CompleteLaneConversionSegment(ctx, seg.ID, digest); err != nil {
		return 0, err
	}

	if seg.Last >= seg.First {
		_, _ = fmt.Fprintf(out, "recorded conversion segment %d complete: positions %d to %d, best block %s at height %d, manifest %s, audit digest %s; took %s\n",
			seg.ID, seg.First, seg.Last, tip.Hash, tip.Height, seg.ManifestDigest, digest, time.Since(started).Round(time.Second))
	} else {
		_, _ = fmt.Fprintf(out, "recorded conversion segment %d complete: empty, from position %d, best block %s at height %d, manifest %s, audit digest %s; took %s\n",
			seg.ID, seg.First, tip.Hash, tip.Height, seg.ManifestDigest, digest, time.Since(started).Round(time.Second))
	}

	_, _ = fmt.Fprintln(out, "restart every teranode process: each decides at start whether lane input is strict")

	return 0, nil
}

// conversionWritesClose are the counts a conversion that writes positions closes: it numbers each
// transaction without a position and writes it on every record, coin and journal row of it, gives
// each coinbase without one its block's lane 254 position, and builds each missing parent copy.
var conversionWritesClose = map[audit.Count]bool{
	audit.OwnNone: true, audit.CoverNoOwn: true,
	audit.NumberInBlock: true, audit.NumberInSuffix: true, audit.NumberCoinbase: true,
	audit.CoinWithoutPosition: true, audit.JournalWithoutPosition: true,
	audit.ParentsMissing: true,
}

// refuseUnwritable refuses, before the segment is recorded or any position written, a store a
// writing run could not finish: one with blocks whose mined step has not run, a gap no write closes,
// or a genesis block whose rows the lane 255 position 1 row for a parent with no rows could not be
// added to. Repairs (repairRows) run before it and may already be written. A dry run refuses the
// same, so it never promises writes the writing run would not make.
func refuseUnwritable(ctx context.Context, src audit.RowSource, chain *audit.Chain, tally *audit.Tally, out io.Writer, recorded, left string) error {
	if n := unfinishedBlocks(chain); n > 0 {
		return errors.NewProcessingError("%d main-chain blocks have no mined_set because their mined step has not run, so their transactions would be numbered in the suffix; start teranode so the mined step runs, stop it, and run again; %s, nothing was numbered, and %s", n, recorded, left)
	}

	if err := refuseGapsNoWriteCloses(tally, out, recorded, left); err != nil {
		return err
	}

	// A slot or parent copy holding the conversion's marker needs the genesis row that lists it, and
	// the parent copy step writes that row only for a parent it finds with no rows.
	if n := tally.Counts[audit.SlotConversionMarker] + tally.Counts[audit.ParentsConversionMarker]; n > 0 && len(chain.Blocks) > 0 {
		held, err := holdsSentinelRow(ctx, src, chain.Blocks[0].ID)
		if err != nil {
			return err
		}

		if !held {
			return errors.NewProcessingError("%d spent slots and parent copies hold lane %d position %d, and the genesis block has no row for it, which happens when the blockchain database is restored apart from the UTXO store; restore both from the same point; %s, nothing was numbered, and %s", n, lane.BackfillLane, lane.BackfillSlotSentinel, recorded, left)
		}
	}

	if tally.Counts[audit.ParentsMissing] > 0 && len(chain.Blocks) > 0 {
		// The parent copy step inserts that row only where genesis holds no other row.
		return sentinelRowFits(ctx, src, chain.Blocks[0].ID)
	}

	return nil
}

// refuseGapsNoWriteCloses refuses, before the segment is recorded or any position written, a store
// holding a gap the conversion's writes do not close: a segment recorded for it could never complete.
func refuseGapsNoWriteCloses(tally *audit.Tally, out io.Writer, recorded, left string) error {
	gaps, err := tally.EmptySegmentGaps()
	if err != nil {
		return err
	}

	open := slices.DeleteFunc(gaps, func(g audit.Gap) bool { return conversionWritesClose[g.What] || audit.IsReadFailure(g.What) })
	if len(open) == 0 {
		return nil
	}

	for _, g := range open {
		_, _ = fmt.Fprintf(out, "gap no write closes: %s: %d\n", g.What, g.N)
	}

	return errors.NewProcessingError("the store holds %d kinds of gap that the conversion's writes do not close, so a segment recorded now could never complete; %s, nothing was numbered, and %s", len(open), recorded, left)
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

	seg, blocks, err := numberManifest(ctx, opts, plan.header, index, chain, work, out)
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

// laneConversionGapHints says what an operator can do about a gap the run left. A gap with no hint
// needs a later build's conversion, which numbers records.
var laneConversionGapHints = map[audit.Count]string{
	slotMarkerWithoutRow:       "slots hold lane 255 position 1 but the genesis block has no row for it, which happens when the blockchain database is restored apart from the UTXO store; restore both from the same point",
	copyMarkerWithoutRow:       "parent copies hold lane 255 position 1 but the genesis block has no row for it, which happens when the blockchain database is restored apart from the UTXO store; restore both from the same point",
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

// laneConversionWriteHints replace laneConversionGapHints on a store whose conversion writes
// positions, which has no fill.
var laneConversionWriteHints = map[audit.Count]string{
	audit.ParentsMissing: "parent copies not yet written: a writing run writes each one whose parents each have rows holding one position, or no rows at all, and leaves one where a parent's rows hold no position or positions in more than one block, or whose inputs do not decode",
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
