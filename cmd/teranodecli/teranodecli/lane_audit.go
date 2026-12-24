package teranodecli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
)

const laneAuditCommand = "audit-lane-coverage"

const laneAuditMaxWorkers = 64

const laneAuditLongHelp = `Counts how far the UTXO store's records carry lane positions, and checks that the lane map
rows of the main chain list every position a record mined there holds. It reads an Aerospike or
utxoset UTXO store and writes none of its records.

For each transaction record it counts whether the record holds its own position and in which
lane, and whether a record that has parents holds its copy of their positions, with one entry
for each distinct parent its inputs name. On Aerospike the inputs come from the inputs bin, or
from the stored transaction of an external one; on utxoset from tx_inpoints. A record whose
store keeps no inputs (an Aerospike record stored without its body) is counted apart, its copy
not counted; utxoset writes a copy only beside tx_inpoints. The first --parent-samples records with a counted
copy also have each entry checked against the position its parent's records hold. On Aerospike it
also counts the spender position in the slot of every spent output (a position, the checkpoint
marker a record-less spender leaves, the conversion's marker for a spender pruned before it, empty,
or a frozen output), page records with a position, without one, or with
a value that is not a position, and slot moves still owed. A page's position is compared with
its master's. A page whose master holds another position, or holds none, is a fault; a page whose
master is gone is counted apart and is not a fault. A page's master that cannot be read is counted
as INCOMPLETE and the scan goes on; so is a sampled parent that cannot be read, on either store. On
utxoset, sampling stops after the first parent read that fails, since a timed-out lookup may be
waiting on the scan's own table lock. A record whose inputs cannot
be read has its copy counted as malformed, a fault, and the scan goes on. On utxoset it also counts the unspent outputs and spend
journal rows that hold their creator's position, and checks each valid one that names its
creator's block against that block, or for a coinbase in lane 254 against the block its position
names. A coinbase coin mined in a walked main-chain block is a fault when its position names a
block above its own or, on a walk from height 0, a block off the main chain; a walk cut by
--from-height cannot judge a named block it did not reach. A lane 254 position past any block ID is
a fault, and so is a coin in lane 254 whose creator is not a coinbase. Once the stamp has deleted a
transaction's identity row and its tx_mined partition has been dropped, its coins may be the only
rows left holding its position and its block (preserved_parent can keep another copy).

It walks the main chain from the best block down to --from-height by parent hash, then reads each
block's map rows and checks the positions queued against it. A coinbase in lane 254 is checked
against the block its position names only, so a duplicate coinbase (BIP30) is not a fault. A
coinbase in another lane, a record that names only block ID 0 (seeded) and an unmined record are
counted but not checked, because no row lists them, except a seeded coinbase in lane 254: it is checked
against the main-chain block at its height, or counted as below the walk under --from-height. A
record that also names a walked main-chain block is checked against that block. On utxoset, a transaction's identity
row in tx_ident names no block, so it is checked against the blocks its tx_mined rows name. With
--from-height set, blocks without rows below the first walked block with rows are counted apart, since a block below the
walk may have rows.

Counts marked FAULT mean a store or the rows are wrong. Counts marked INCOMPLETE are reads that
failed, so what they would have checked was not checked; the report names one of the errors. The
others count what is not yet filled, which is expected on a store that was synced before lane
positions. The command exits 1 when any fault is found or any read failed.

Stop teranode first. The command reads the best block before and after and fails if it moved. A
node writing unmined transactions without a new block is not caught by that check.

The UTXO store is opened read only: an Aerospike client with no store startup, or a Postgres pool
whose transactions are all read only and whose lock waits fail after 10 seconds. On Aerospike the external transaction store the store URL
names is opened as the node opens it; a file store there creates its directories if they are
missing and, in the background, removes write files left unfinished for over an hour, as every
service does when it opens one. The blockchain store is not: it opens as rewrite-body-records
opens it, with its normal startup. On Postgres that runs its create-if-missing schema steps, sets
the blocks table's autovacuum option, makes sure its chain-write row exists,
stores the genesis block if the database has none, and starts its background
work: a rebuild of its on_main_chain flags, and a periodic sweep that deletes old block-ID
reservation rows whose blocks are stored. The audit reads none of those flags; it walks the chain by
parent hash. On Postgres it opens the store with a lock_timeout of 10 seconds, so a step that would
wait on another session's lock fails the command instead of queuing.

The Aerospike scan reads every record in the chosen partitions with its inputs bin, plus the
stored transaction of each external record with a parent copy, the master of each page holding a
position, and one record per parent for each sampled copy. The utxoset utxo and spend_journal
tables are read row by row, a full scan of each table; the record tables are read with their
tx_inpoints, and each sampled copy costs five lookups per parent: three by key, and the tx_mined
and spend_journal ones probe every height partition of their table. A run limited with --partitions or
--tables counts only what it read; the report prints its scope.

The positions queued for the rows check stay in memory until it runs. Measured on synthetic
positions, that is about 470 bytes for each block and lane plus 3 to 14 bytes a position, by how
densely they pack: 900 million synthetic positions over 900,000 blocks took 2.7 to 3.4 GiB, and at
14 bytes a position they would take about 12 GiB. --from-height bounds it, since nothing
mined only below it is queued.`

type laneAuditFlags struct {
	fromHeight    *uint
	fromPartition *int
	partitions    *int
	workers       *int
	tables        *string
	samples       *int
	parentSamples *int
}

func registerLaneAuditFlags(fs *flag.FlagSet) *laneAuditFlags {
	return &laneAuditFlags{
		fromHeight:    fs.Uint("from-height", 0, "Lowest main-chain height to walk and check; records mined below it are counted but not checked"),
		fromPartition: fs.Int("from-partition", 0, "Aerospike: first of the 4,096 partitions to scan"),
		partitions:    fs.Int("partitions", 0, "Aerospike: how many partitions to scan from --from-partition (0 = to the last)"),
		workers:       fs.Int("workers", 8, "Aerospike: partitions scanned at once, at most 64"),
		tables:        fs.String("tables", strings.Join(utxoset.LaneAuditTables, ","), "utxoset: the tables to read"),
		samples:       fs.Int("samples", 20, "Findings to list by block and position"),
		parentSamples: fs.Int("parent-samples", 1000, "Records whose parent copy has each entry checked against its parent's own position, one read per parent"),
	}
}

// laneAuditChain is what the command reads of the blockchain store, and its Close.
type laneAuditChain interface {
	audit.HeaderSource
	audit.RowSource
	LaneConversionSegments(ctx context.Context) ([]lane.ConversionSegment, error)
	Close(ctx context.Context) error
}

// laneAuditCloseTimeout bounds the wait for the blockchain store's background work to stop.
const laneAuditCloseTimeout = 10 * time.Second

// newLaneAuditBlockchainStore opens the blockchain store; a test replaces it to see the URL it gets.
var newLaneAuditBlockchainStore = blockchainstore.NewStore

var openLaneAuditChain = func(logger ulogger.Logger, tSettings *settings.Settings) (laneAuditChain, error) {
	return newLaneAuditBlockchainStore(logger, laneAuditStoreURL(tSettings.BlockChain.StoreURL), tSettings)
}

// laneAuditLockTimeout bounds each lock wait while the blockchain store opens. Its schema steps
// would otherwise queue behind another session's lock and hold up that table's readers.
const laneAuditLockTimeout = "10s"

// laneAuditStoreURL returns a copy of a PostgreSQL store URL with laneAuditLockTimeout set; any
// other URL is returned as it is.
func laneAuditStoreURL(u *url.URL) *url.URL {
	if u == nil || u.Scheme != "postgres" {
		return u
	}

	withTimeout := *u
	query := withTimeout.Query()
	query.Set("lock_timeout", laneAuditLockTimeout)
	withTimeout.RawQuery = query.Encode()

	return &withTimeout
}

// laneAuditScan reads the UTXO store's records against chain. With numbering set, the same scan
// also writes each transaction that takes a backfill position to it.
type laneAuditScan func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error)

func laneAuditExecute(logger ulogger.Logger, tSettings *settings.Settings, f *laneAuditFlags, out io.Writer) func(args []string) error {
	return func(args []string) error {
		if len(args) > 0 {
			return errors.NewInvalidArgumentError("%s takes no arguments, got %q", laneAuditCommand, args)
		}

		if *f.fromHeight > uint(^uint32(0)) {
			return errors.NewInvalidArgumentError("--from-height %d is not a block height", *f.fromHeight)
		}

		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		say, stopProgress := laneAuditProgress(out)
		defer stopProgress()

		scan, release, err := pickLaneAuditScan(ctx, logger, tSettings, f, say)
		if err != nil {
			return err
		}

		defer release()

		// The progress lines are all out before the report starts.
		scanThenFlush := func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
			defer stopProgress()
			return scan(ctx, chain, numbering)
		}

		chain, err := openLaneAuditChain(logger, tSettings)
		if err != nil {
			return errors.NewStorageError("could not open the blockchain store", err)
		}

		defer func() {
			// A Ctrl-C while the store closes ends the command at once, not after the close.
			stop()

			closeCtx, cancel := context.WithTimeout(context.Background(), laneAuditCloseTimeout)
			defer cancel()

			if err := chain.Close(closeCtx); err != nil {
				logger.Warnf("[%s] could not close the blockchain store: %v", laneAuditCommand, err)
			}
		}()

		return runLaneAudit(ctx, chain, scanThenFlush, uint32(*f.fromHeight), *f.samples, out) //nolint:gosec // checked above
	}
}

// laneAuditAerospikeOptions is how the command runs the Aerospike scan, less its progress lines.
// A conversion passes its numbering index; the audit passes nil.
func laneAuditAerospikeOptions(tSettings *settings.Settings, f *laneAuditFlags, partitions []int, external aerospike.LaneAuditBlobs, numbering *backfill.SourceIndex) aerospike.LaneAuditOptions {
	return aerospike.LaneAuditOptions{
		Partitions:    partitions,
		Workers:       *f.workers,
		External:      external,
		ParentSamples: *f.parentSamples,
		ReadPolicy:    util.GetAerospikeReadPolicy(tSettings),
		Numbering:     numbering,
	}
}

// pickLaneAuditScan is laneAuditScanFor; a test replaces it to drive the command with its own scan.
var pickLaneAuditScan = laneAuditScanFor

// laneAuditScanFor picks the scan for the configured UTXO store, which must be Aerospike or utxoset.
// say takes its progress lines. Everything it can check before the blockchain store opens it
// checks here; release frees what it opened for the scan.
func laneAuditScanFor(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, f *laneAuditFlags, say func(string)) (scan laneAuditScan, release func(), err error) {
	release = func() {}

	storeURL := tSettings.UtxoStore.UtxoStore
	if storeURL == nil {
		return nil, release, errors.NewConfigurationError("%s needs a utxostore setting", laneAuditCommand)
	}

	switch storeURL.Scheme {
	case "aerospike":
		partitions, err := partitionRange(*f.fromPartition, *f.partitions)
		if err != nil {
			return nil, release, err
		}
		if *f.workers > laneAuditMaxWorkers {
			return nil, release, errors.NewInvalidArgumentError("--workers %d exceeds the maximum of %d", *f.workers, laneAuditMaxWorkers)
		}

		namespace, set, err := aerospike.LaneAuditTarget(storeURL)
		if err != nil {
			return nil, release, err
		}

		// Both open here, before the blockchain store, so a cluster that cannot be reached or an
		// external store that cannot open fails the command before that store's startup writes.
		client, err := util.GetAerospikeClient(logger, storeURL, tSettings)
		if err != nil {
			return nil, release, errors.NewStorageError("could not connect to aerospike", err)
		}

		external, err := aerospike.LaneAuditExternalStore(logger, storeURL, tSettings)
		if err != nil {
			util.CloseAerospikeClient(storeURL.Host)
			return nil, release, errors.NewStorageError("could not open the external transaction store", err)
		}

		release = func() {
			closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), laneAuditCloseTimeout)
			defer cancel()

			_ = external.Close(closeCtx)

			util.CloseAerospikeClient(storeURL.Host)
		}

		return func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
			opts := laneAuditAerospikeOptions(tSettings, f, partitions, external, numbering)
			opts.Progress = partitionProgress(say, len(partitions))

			tally, err := aerospike.AuditLaneCoverage(ctx, client, namespace, set, chain, opts)
			if tally != nil {
				tally.Scope = append(tally.Scope, fmt.Sprintf("aerospike %s.%s partitions %d to %d", namespace, set, partitions[0], partitions[len(partitions)-1]))
			}

			return tally, err
		}, release, nil

	case utxo.NettingStoreScheme:
		tables := strings.Split(*f.tables, ",")
		if err := utxoset.CheckLaneAuditTables(tables); err != nil {
			return nil, release, err
		}

		pool, err := utxoset.OpenLaneAuditPool(ctx, storeURL)
		if err != nil {
			return nil, release, err
		}

		if err = utxoset.CheckLaneAuditColumns(ctx, pool, tables); err != nil {
			pool.Close()
			return nil, release, err
		}

		return func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
			started := time.Now()

			tally, err := utxoset.AuditLaneCoverage(ctx, pool, chain, tables, *f.parentSamples, numbering, func(table string, rows int64) {
				say(fmt.Sprintf("read %d rows of %s, %.0f rows a second\n", rows, table, float64(rows)/time.Since(started).Seconds()))
			})
			if tally != nil {
				tally.Scope = append(tally.Scope, "utxoset tables "+strings.Join(tables, ", "))
			}

			return tally, err
		}, pool.Close, nil

	default:
		return nil, release, errors.NewConfigurationError("%s reads an aerospike or utxoset utxostore, not %s", laneAuditCommand, storeURL.Scheme)
	}
}

// partitionProgress says a line after every 256 partitions scanned and after the last.
func partitionProgress(say func(string), total int) func(partition int, scanned int64) {
	var done atomic.Int64

	started := time.Now()

	return func(_ int, scanned int64) {
		if n := done.Add(1); n%256 == 0 || int(n) == total {
			say(fmt.Sprintf("scanned %d of %d partitions, %d records, %.0f records a second\n",
				n, total, scanned, float64(scanned)/time.Since(started).Seconds()))
		}
	}
}

// laneAuditProgressQueue is how many progress lines wait for a slow reader before more are dropped.
const laneAuditProgressQueue = 16

// laneAuditProgress returns say, which hands a progress line to a goroutine writing to out and
// never waits for it, and stop, which waits for the queued lines. A line that finds the queue full
// is dropped, so a stalled reader of out cannot hold up the scan while it reads. It still holds up
// the command after the scan: stop waits for the queued lines, and the report goes to out directly.
// A line said after stop starts a new writer, which the next stop waits for, so a command that scans
// twice prints the progress of both.
func laneAuditProgress(out io.Writer) (say func(string), stop func()) {
	var (
		mu      sync.Mutex
		lines   chan string
		written chan struct{}
	)

	return func(line string) {
			mu.Lock()
			defer mu.Unlock()

			if lines == nil {
				lines, written = make(chan string, laneAuditProgressQueue), make(chan struct{})

				go func(lines <-chan string, written chan<- struct{}) {
					defer close(written)

					for line := range lines {
						_, _ = io.WriteString(out, line)
					}
				}(lines, written)
			}

			select {
			case lines <- line:
			default:
			}
		}, func() {
			mu.Lock()
			queued, done := lines, written
			lines = nil
			mu.Unlock()

			if queued == nil {
				return
			}

			close(queued)
			<-done
		}
}

// runLaneAudit walks the main chain, scans the store, checks the queued positions against the map
// rows and prints the report. It fails when the best block moved during the run or a fault was
// found.
func runLaneAudit(ctx context.Context, chainSrc laneAuditChain, scan laneAuditScan, fromHeight uint32, samples int, out io.Writer) error {
	started := time.Now()

	chain, tip, err := audit.WalkMainChain(ctx, chainSrc, fromHeight)
	if err != nil {
		return err
	}

	_, _ = fmt.Fprintf(out, "best block %s at height %d; %d main-chain blocks from height %d\n", tip.Hash, tip.Height, len(chain.Blocks), fromHeight)

	// A store with a recorded conversion segment is judged as the conversion judges it: lane 255
	// positions against the segments, and what the conversion writes as written.
	segments, err := chainSrc.LaneConversionSegments(ctx)
	if err != nil {
		return errors.NewStorageError("could not read the recorded lane conversion segments", err)
	}

	if len(segments) > 0 {
		chain.Namespace = &audit.Namespace{Segments: segments}
		_, _ = fmt.Fprintf(out, "%d lane conversion segments recorded, so the store is judged as converted\n", len(segments))
	}

	tally, err := scan(ctx, chain, nil)
	if err != nil {
		return err
	}

	found, err := audit.Compare(ctx, chainSrc, tally, samples)
	if err != nil {
		return err
	}

	after, err := audit.BestTip(ctx, chainSrc)
	if err != nil {
		return err
	}

	if after != tip {
		return errors.NewProcessingError("the best block moved from %s at %d to %s at %d during the audit, so teranode is running; stop it and run again", tip.Hash, tip.Height, after.Hash, after.Height)
	}

	if err = tally.Report(out, found); err != nil {
		return err
	}

	_, _ = fmt.Fprintf(out, "took %s\n", time.Since(started).Round(time.Second))

	switch faults, incomplete := tally.Faults(), tally.Incomplete(); {
	case faults > 0 && incomplete > 0:
		return errors.NewProcessingError("%s found %d faults, and %d reads failed so the audit is incomplete", laneAuditCommand, faults, incomplete)
	case faults > 0:
		return errors.NewProcessingError("%s found %d faults", laneAuditCommand, faults)
	case incomplete > 0:
		return errors.NewProcessingError("%s is incomplete: %d reads failed, one of them: %s", laneAuditCommand, incomplete, tally.ReadFailure)
	}

	return nil
}
