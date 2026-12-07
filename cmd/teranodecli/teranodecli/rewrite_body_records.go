package teranodecli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
)

const rewriteBodyRecordsLongHelp = `Rewrites the Aerospike UTXO store's records written with their transaction body into the
body-less shape utxostore_skipTxBodyBelowCheckpoint writes at create, for transactions mined
only on blocks at or below the highest hardcoded checkpoint that the node's stored best chain
holds with its pinned hash, and on at least one block of that chain. It is the backfill for that setting, which only affects new creates:
the inputs bin goes, the outputs bin keeps only the outputs that have a utxo hash, and the record
gets the body-skipped marker. Spent outputs keep their bytes, as at create: a spend can be undone,
and the output must then be readable again.

It skips external, conflicting, locked, mid-create, reassigned, unmined and paged records,
records already marked for deletion, and records none of whose block IDs is on the best chain. Before each write it checks every kept output against the
utxo hash the record holds for it, and a record that fails is left alone and counted as an error.
Each record is one write that fails if the record changed since it was read, so the run can be
stopped at any point and run again: rewritten records are not read a second time. Each write
sets the record's last-update time to the run's time, so after the next restart block assembly's
lane-migration shadow read, which picks records by last-update time, reads every rewritten record
until the run falls out of its window; that read only measures, so it costs time, not correctness.

The run writes new copies before Aerospike's defrag frees the old ones, so it watches the
namespace's data_avail_pct. It refuses to start below --start-avail-pct. Below --min-avail-pct it
pauses its writes, and after --pause-timeout without recovery it stops with an error. It also stops
when it cannot read the statistic. It reads the statistic again every second and after every
64 MiB of new copies, counting each record at twice its bin values plus 256 bytes, an upper
estimate of its size in Aerospike. So at most that much plus one record per worker is written
unseen, and it
refuses a --min-avail-pct whose share of the namespace is less than twice that. Set
these with the namespace's stop-writes-avail-pct in mind; with it at 0, this guard is the only one.
A stopped run prints the --from-partition and --partitions that finish its range.

It needs the blockchain store's settings as well as the UTXO store's, and stops with an error
when the stored chain has reached none of the hardcoded checkpoints.

Stop teranode first. Do not run it on a node that ever synced with the catch-up checkpoint
override (blockvalidation_catchup_checkpoint_hash and _height); while the override is set the
command rewrites nothing.

--dry-run writes nothing and prints what a run would save. Opening the store still does its
normal startup in Aerospike: it registers the Lua module, creates the indexes if they are missing,
and writes and deletes one probe record.`

type rewriteBodyRecordsFlags struct {
	dryRun        *bool
	fromPartition *int
	partitions    *int
	workers       *int
	minAvailPct   *int
	startAvailPct *int
	pauseTimeout  *time.Duration
}

func registerRewriteBodyRecordsFlags(fs *flag.FlagSet) *rewriteBodyRecordsFlags {
	return &rewriteBodyRecordsFlags{
		dryRun:        fs.Bool("dry-run", false, "Read every record and print what a run would save, writing nothing"),
		fromPartition: fs.Int("from-partition", 0, "First of the 4,096 partitions to scan; a stopped run prints where to resume"),
		partitions:    fs.Int("partitions", 0, "How many partitions to scan from --from-partition (0 = to the last)"),
		workers:       fs.Int("workers", 16, "Partitions scanned at once, at most 1024"),
		minAvailPct:   fs.Int("min-avail-pct", 8, "Pause writes while the namespace's data_avail_pct is below this"),
		startAvailPct: fs.Int("start-avail-pct", 14, "Refuse to start a run below this data_avail_pct"),
		pauseTimeout:  fs.Duration("pause-timeout", 10*time.Minute, "Stop after writes have paused this long"),
	}
}

// bodyRewriter is the store call the command makes; a test stands in for it.
type bodyRewriter interface {
	RewriteBodyRecords(ctx context.Context, opts aerospike.BodyRewriteOptions) (aerospike.BodyRewriteTotals, error)
	DataAvailPct() (int, error)
}

// bestChain is what the command reads of the blockchain store.
type bestChain interface {
	GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	GetHashOfAncestorBlock(ctx context.Context, blockHash *chainhash.Hash, depth int) (*chainhash.Hash, error)
	GetBlockHeaderIDs(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]uint32, error)
}

var openRewriteChain = func(logger ulogger.Logger, tSettings *settings.Settings) (bestChain, error) {
	return blockchainstore.NewStore(logger, tSettings.BlockChain.StoreURL, tSettings)
}

var openBodyRewriter = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, storeURL *url.URL) (bodyRewriter, error) {
	return aerospike.New(ctx, logger, tSettings, storeURL)
}

// rewriteLimits returns the height the run acts below, the highest hardcoded checkpoint the stored
// best chain holds with its pinned hash, and the best block's height. It checks from the highest
// checkpoint down and stops at the first one on the chain.
func rewriteLimits(ctx context.Context, chain bestChain, checkpoints []chaincfg.Checkpoint) (aerospike.BodyRewriteLimits, uint32, error) {
	best, bestMeta, err := chain.GetBestBlockHeader(ctx)
	if err != nil {
		return aerospike.BodyRewriteLimits{}, 0, errors.NewStorageError("could not read the best block from the blockchain store", err)
	}

	byHeight := append([]chaincfg.Checkpoint(nil), checkpoints...)
	sort.Slice(byHeight, func(i, j int) bool { return byHeight[i].Height > byHeight[j].Height })

	for _, checkpoint := range byHeight {
		if checkpoint.Hash == nil || checkpoint.Height <= 0 || uint32(checkpoint.Height) > bestMeta.Height {
			continue
		}

		ancestor, err := chain.GetHashOfAncestorBlock(ctx, best.Hash(), int(bestMeta.Height-uint32(checkpoint.Height)))
		if err != nil {
			return aerospike.BodyRewriteLimits{}, 0, errors.NewStorageError("could not read the best chain's block at checkpoint height %d", checkpoint.Height, err)
		}

		if ancestor == nil || !ancestor.IsEqual(checkpoint.Hash) {
			continue
		}

		// Every best-chain block from the checkpoint back to genesis: a record is rewritten only
		// when one of its block IDs is among them.
		proven := uint32(checkpoint.Height)

		ids, err := chain.GetBlockHeaderIDs(ctx, checkpoint.Hash, uint64(proven)+1)
		if err != nil {
			return aerospike.BodyRewriteLimits{}, 0, errors.NewStorageError("could not read the best chain's block IDs up to checkpoint %d", proven, err)
		}

		if len(ids) != int(proven)+1 {
			return aerospike.BodyRewriteLimits{}, 0, errors.NewProcessingError("the best chain up to checkpoint %d has %d block IDs, not %d; nothing rewritten", proven, len(ids), proven+1)
		}

		onChain := make(map[uint32]struct{}, len(ids))
		for _, id := range ids {
			onChain[id] = struct{}{}
		}

		return aerospike.BodyRewriteLimits{ProvenHeight: proven, OnChain: onChain}, bestMeta.Height, nil
	}

	return aerospike.BodyRewriteLimits{}, bestMeta.Height, errors.NewProcessingError("the stored best chain, at height %d, holds none of the hardcoded checkpoints yet, so no record can be rewritten", bestMeta.Height)
}

func rewriteBodyRecordsExecute(logger ulogger.Logger, tSettings *settings.Settings, f *rewriteBodyRecordsFlags, out io.Writer) func(args []string) error {
	return func(_ []string) error {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		storeURL := tSettings.UtxoStore.UtxoStore
		if storeURL == nil || storeURL.Scheme != "aerospike" {
			return errors.NewConfigurationError("rewrite-body-records needs an aerospike utxostore")
		}

		if tSettings.BlockValidation.CatchupCheckpointHash != "" && tSettings.BlockValidation.CatchupCheckpointHeight != 0 {
			return errors.NewConfigurationError("the catch-up checkpoint override is set, so records below the checkpoint may not be on the checkpointed chain; nothing rewritten")
		}

		partitions, err := partitionRange(*f.fromPartition, *f.partitions)
		if err != nil {
			return err
		}

		chain, err := openRewriteChain(logger, tSettings)
		if err != nil {
			return errors.NewStorageError("could not open the blockchain store", err)
		}

		limits, best, err := rewriteLimits(ctx, chain, tSettings.ChainCfgParams.Checkpoints)
		if err != nil {
			return err
		}

		store, err := openBodyRewriter(ctx, logger, tSettings, storeURL)
		if err != nil {
			return errors.NewStorageError("could not open the aerospike utxo store", err)
		}

		return rewriteBodyRecords(ctx, store, limits, best, partitions, f, out)
	}
}

// partitionRange is the partitions from first, count of them, within Aerospike's 4,096. A count of
// 0 runs to the last partition.
func partitionRange(first, count int) ([]int, error) {
	if count == 0 {
		count = 4096 - first
	}

	// count is compared with the room left, not added to first, so a huge --partitions cannot wrap.
	if first < 0 || first > 4095 || count < 1 || count > 4096-first {
		return nil, errors.NewInvalidArgumentError("%d partitions from %d are not within 0 to 4095", count, first)
	}

	partitions := make([]int, count)
	for i := range partitions {
		partitions[i] = first + i
	}

	return partitions, nil
}

// rewriteBodyRecords runs the rewrite and prints its progress and totals. Progress lines name the
// partition below which every partition is done, which is where a stopped run resumes.
func rewriteBodyRecords(ctx context.Context, store bodyRewriter, limits aerospike.BodyRewriteLimits, best uint32, partitions []int, f *rewriteBodyRecordsFlags, out io.Writer) error {
	avail, err := store.DataAvailPct()
	if err != nil {
		return err
	}

	_, _ = fmt.Fprintf(out, "best block %d; rewriting records mined at or below checkpoint %d; data_avail_pct %d%%\n",
		best, limits.ProvenHeight, avail)

	progress := newRewriteProgress(partitions, out)

	totals, err := store.RewriteBodyRecords(ctx, aerospike.BodyRewriteOptions{
		Limits:        limits,
		Partitions:    partitions,
		Workers:       *f.workers,
		DryRun:        *f.dryRun,
		MinAvailPct:   *f.minAvailPct,
		StartAvailPct: *f.startAvailPct,
		PauseTimeout:  *f.pauseTimeout,
		Progress:      progress.done,
	})

	printRewriteTotals(out, totals, *f.dryRun)

	if err != nil {
		resume, remaining := progress.resumeArgs()
		if remaining == 0 {
			return errors.NewProcessingError("stopped after every partition of the range was done; nothing to resume", err)
		}

		return errors.NewProcessingError("stopped; every partition below %d is done, resume with --from-partition %d --partitions %d", resume, resume, remaining, err)
	}

	if totals.Errors > 0 {
		return errors.NewProcessingError("%d records failed a check and were left as they were", totals.Errors)
	}

	return nil
}

// rewriteProgress tracks which partitions are done, since workers finish them out of order.
type rewriteProgress struct {
	mu      sync.Mutex
	out     io.Writer
	order   []int
	doneSet map[int]bool
	next    int // index into order of the first partition not done
	printed time.Time
}

func newRewriteProgress(partitions []int, out io.Writer) *rewriteProgress {
	return &rewriteProgress{out: out, order: partitions, doneSet: make(map[int]bool, len(partitions))}
}

func (p *rewriteProgress) done(partition int, totals aerospike.BodyRewriteTotals) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.doneSet[partition] = true

	for p.next < len(p.order) && p.doneSet[p.order[p.next]] {
		p.next++
	}

	if time.Since(p.printed) < 30*time.Second && p.next < len(p.order) {
		return
	}

	p.printed = time.Now()
	_, _ = fmt.Fprintf(p.out, "partitions below %d done (%d of %d); scanned %d; rewritten %d; saved %d bytes; errors %d\n",
		p.resumeAtLocked(), p.next, len(p.order), totals.Scanned,
		totals.Outcomes[aerospike.BodyRewriteRewritten]+totals.Outcomes[aerospike.BodyRewriteWouldRewrite], totals.Saving.Saved(), totals.Errors)
}

// resumeArgs are the --from-partition and --partitions that run the rest of this run's range.
func (p *rewriteProgress) resumeArgs() (int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	resume := p.resumeAtLocked()
	if len(p.order) == 0 {
		return resume, 0
	}

	return resume, p.order[len(p.order)-1] + 1 - resume
}

func (p *rewriteProgress) resumeAt() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.resumeAtLocked()
}

func (p *rewriteProgress) resumeAtLocked() int {
	if p.next < len(p.order) {
		return p.order[p.next]
	}

	if len(p.order) == 0 {
		return 0
	}

	return p.order[len(p.order)-1] + 1
}

// printRewriteTotals prints the count of each outcome and the bytes the rewritten records give up.
func printRewriteTotals(out io.Writer, totals aerospike.BodyRewriteTotals, dryRun bool) {
	outcomes := make([]string, 0, len(totals.Outcomes))
	for outcome := range totals.Outcomes {
		outcomes = append(outcomes, string(outcome))
	}

	sort.Strings(outcomes)

	_, _ = fmt.Fprintf(out, "scanned %d records with a body\n", totals.Scanned)

	for _, outcome := range outcomes {
		_, _ = fmt.Fprintf(out, "%s: %d\n", outcome, totals.Outcomes[aerospike.BodyRewriteOutcome(outcome)])
	}

	verb := "saved"
	if dryRun {
		verb = "would save"
	}

	s := totals.Saving
	_, _ = fmt.Fprintf(out, "%s %d bytes: inputs %d, unspendable outputs %d\n", verb, s.Saved(), s.Inputs, s.Unspendable)
	_, _ = fmt.Fprintf(out, "new copies written: %d bytes of bin values\n", s.Kept)
	_, _ = fmt.Fprintf(out, "errors: %d\n", totals.Errors)
}
