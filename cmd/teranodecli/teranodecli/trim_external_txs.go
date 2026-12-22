package teranodecli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
)

const trimExternalTxsLongHelp = `Converts the full transaction files (.tx) in the Aerospike UTXO store's external blob store
into outputs-only files (.outputs), for transactions mined at or below the highest hardcoded
checkpoint that the node's stored best chain holds with its pinned hash. A block above that
checkpoint can still be reorged out, so its transactions keep .tx. It is the backfill for
utxostore_trimExternalBelowCheckpoint, which only affects new creates. On mainnet most of a .tx
file is OP_FALSE OP_RETURN data that no spend reads.

The command opens the node's blockchain store (blockchain_store) to find that checkpoint, so it
needs the blockchain store's settings as well as the UTXO store's. It stops with an error when the
stored chain has not reached any of the hardcoded checkpoints yet.

For each file the command reads the transaction's record and skips it unless the record is
external, mined only on blocks at or below the checkpoint, not conflicting and not mid-create. It
re-hashes the .tx file against its txid and checks every kept output against the utxo hash the
record holds for it. Only then does it write the .outputs file, syncing it and its directory to
disk whatever the store's fsyncMode, read it back, add the parent of each input to the record (for
a transaction with more than 1,024 inputs, a marker that its inputs are not kept instead) and
delete the .tx file. A file that fails a check is left as it is and counted as an error. A file
whose .outputs file would not be smaller than the transaction is left as it is and counted as
no-saving.

Afterwards a request for the full transaction gets the kept outputs with no inputs, as for a
record seeded from a UTXO snapshot. Files are taken largest first, so a full disk gains space quickly.

Stop teranode first. The pruner could otherwise delete a record while its .outputs file is being
written, which leaves the .outputs file behind.

Do not run it on a node that ever synced with the catch-up checkpoint override
(blockvalidation_catchup_checkpoint_hash with _height): its records below the checkpoint may not be on
the checkpointed chain. While the override is set the command trims nothing.

--dry-run converts no file and changes no transaction record. Opening the blockchain and Aerospike
stores still makes their normal startup writes: in Aerospike the Lua module, any missing indexes,
probe records and the layout marker.`

type trimExternalTxsFlags struct {
	dryRun  *bool
	limit   *int
	workers *int
}

func registerTrimExternalTxsFlags(fs *flag.FlagSet) *trimExternalTxsFlags {
	return &trimExternalTxsFlags{
		dryRun:  fs.Bool("dry-run", false, "Check every file and report what would be converted, converting nothing"),
		limit:   fs.Int("limit", 0, "Stop after this many files (0 = all)"),
		workers: fs.Int("workers", 8, "Files converted at once"),
	}
}

// externalTxFile is one .tx file found in the external store directory.
type externalTxFile struct {
	hash chainhash.Hash
	size int64
}

// externalTxTrimmer is the store call the command makes for each file.
type externalTxTrimmer interface {
	TrimExternalTx(ctx context.Context, txHash *chainhash.Hash, provenCheckpoints []chaincfg.Checkpoint, dryRun bool) (aerospike.TrimExternalOutcome, error)
}

// checkpointChain is what the command reads of the blockchain store to find the checkpoints on
// the stored best chain.
type checkpointChain interface {
	GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	GetHashOfAncestorBlock(ctx context.Context, blockHash *chainhash.Hash, depth int) (*chainhash.Hash, error)
}

// openCheckpointChain opens the node's blockchain store; a test stands in for it.
var openCheckpointChain = func(logger ulogger.Logger, tSettings *settings.Settings) (checkpointChain, error) {
	return blockchainstore.NewStore(logger, tSettings.BlockChain.StoreURL, tSettings)
}

// provenCheckpoints returns the hardcoded checkpoints up to the highest one whose height the stored
// best chain has reached with the pinned hash. A block above the last of them can still be reorged
// out, so the command leaves its transactions as .tx. It checks from the highest checkpoint down
// and stops at the first match, so the ancestor walk is short on a node near its tip.
func provenCheckpoints(ctx context.Context, chain checkpointChain, checkpoints []chaincfg.Checkpoint) ([]chaincfg.Checkpoint, error) {
	best, bestMeta, err := chain.GetBestBlockHeader(ctx)
	if err != nil {
		return nil, errors.NewStorageError("could not read the best block from the blockchain store", err)
	}

	byHeight := append([]chaincfg.Checkpoint(nil), checkpoints...)
	sort.Slice(byHeight, func(i, j int) bool { return byHeight[i].Height > byHeight[j].Height })

	for i, checkpoint := range byHeight {
		if checkpoint.Hash == nil || checkpoint.Height <= 0 || uint32(checkpoint.Height) > bestMeta.Height {
			continue
		}

		ancestor, err := chain.GetHashOfAncestorBlock(ctx, best.Hash(), int(bestMeta.Height-uint32(checkpoint.Height)))
		if err != nil {
			return nil, errors.NewStorageError("could not read the best chain's block at checkpoint height %d", checkpoint.Height, err)
		}

		if ancestor != nil && ancestor.IsEqual(checkpoint.Hash) {
			return byHeight[i:], nil
		}
	}

	return nil, nil
}

// openExternalTxTrimmer opens the store the command converts through; a test stands in for it.
var openExternalTxTrimmer = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, storeURL *url.URL) (externalTxTrimmer, error) {
	return aerospike.New(ctx, logger, tSettings, storeURL)
}

func trimExternalTxsExecute(logger ulogger.Logger, tSettings *settings.Settings, f *trimExternalTxsFlags, out io.Writer) func(args []string) error {
	return func(_ []string) error {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		storeURL := tSettings.UtxoStore.UtxoStore
		if storeURL == nil || storeURL.Scheme != "aerospike" {
			return errors.NewConfigurationError("trim-external-txs needs an aerospike utxostore, got scheme %q", storeScheme(storeURL))
		}

		// The directory listed is the one the store writes to.
		dir, err := externalStoreDir(storeURL)
		if err != nil {
			return err
		}

		files, err := listExternalTxFiles(dir)
		if err != nil {
			return err
		}

		_, _ = fmt.Fprintf(out, "found %d .tx files in %s\n", len(files), dir)

		chain, err := openCheckpointChain(logger, tSettings)
		if err != nil {
			return errors.NewStorageError("could not open the blockchain store", err)
		}

		proven, err := provenCheckpoints(ctx, chain, tSettings.ChainCfgParams.Checkpoints)
		if err != nil {
			return err
		}

		if len(proven) == 0 {
			return errors.NewProcessingError("the stored best chain holds none of the hardcoded checkpoints yet, so no record can be trimmed")
		}

		_, _ = fmt.Fprintf(out, "converting records mined at or below height %d, the highest checkpoint on the stored best chain\n", model.HighestCheckpointHeight(proven))

		store, err := openExternalTxTrimmer(ctx, logger, tSettings, storeURL)
		if err != nil {
			return errors.NewStorageError("could not open the aerospike utxo store", err)
		}

		return trimExternalTxs(ctx, store, files, proven, *f.dryRun, *f.limit, *f.workers, out)
	}
}

// storeScheme is the scheme of the utxostore URL, or empty when there is none.
func storeScheme(storeURL *url.URL) string {
	if storeURL == nil {
		return ""
	}

	return storeURL.Scheme
}

// externalStoreDir returns the directory of the file blob store the utxostore URL names in its
// externalStore parameter.
func externalStoreDir(storeURL *url.URL) (string, error) {
	raw := storeURL.Query().Get("externalStore")
	if raw == "" {
		return "", errors.NewConfigurationError("the utxostore URL has no externalStore")
	}

	// url.Parse's error repeats the URL, user info included, so only the redacted form is reported.
	ext, err := url.Parse(raw)
	if err != nil {
		return "", errors.NewConfigurationError("could not parse externalStore %q", urlutil.RedactString(raw))
	}

	if ext.Scheme != "file" {
		return "", errors.NewConfigurationError("externalStore is %q, not a file store", ext.Scheme)
	}

	if ext.Host == "." {
		return strings.TrimPrefix(ext.Path, "/"), nil
	}

	return ext.Path, nil
}

// listExternalTxFiles returns every <txid>.tx file under dir, largest first.
func listExternalTxFiles(dir string) ([]externalTxFile, error) {
	var files []externalTxFile

	// WalkDir does not follow a symlinked root, and a store moved to a bigger disk is often one.
	root, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, errors.NewStorageError("could not resolve %s", dir, err)
	}

	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		if d.IsDir() || !strings.HasSuffix(d.Name(), ".tx") {
			return nil
		}

		hash, err := chainhash.NewHashFromStr(strings.TrimSuffix(d.Name(), ".tx"))
		if err != nil {
			return nil // not a blob of this store
		}

		info, err := d.Info()
		if err != nil {
			return err
		}

		files = append(files, externalTxFile{hash: *hash, size: info.Size()})

		return nil
	})
	if err != nil {
		return nil, errors.NewStorageError("could not list %s", dir, err)
	}

	sort.Slice(files, func(i, j int) bool { return files[i].size > files[j].size })

	return files, nil
}

// trimExternalTxs runs TrimExternalTx over files with the given number of workers, prints a line
// per error and a summary, and fails if any file failed.
func trimExternalTxs(ctx context.Context, trimmer externalTxTrimmer, files []externalTxFile, proven []chaincfg.Checkpoint, dryRun bool, limit, workers int, out io.Writer) error {
	if limit > 0 && limit < len(files) {
		files = files[:limit]
	}

	run := &trimExternalRun{total: len(files), out: out, counts: map[aerospike.TrimExternalOutcome]int{}}
	jobs := make(chan externalTxFile)

	var wg sync.WaitGroup

	for i := 0; i < max(workers, 1); i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for file := range jobs {
				outcome, err := trimmer.TrimExternalTx(ctx, &file.hash, proven, dryRun)
				run.record(file, outcome, err)
			}
		}()
	}

feed:
	for _, file := range files {
		select {
		case jobs <- file:
		case <-ctx.Done():
			break feed
		}
	}

	close(jobs)
	wg.Wait()

	run.summary()

	if err := ctx.Err(); err != nil {
		return errors.NewProcessingError("stopped after %d of %d files", run.done, len(files), err)
	}

	if run.failures > 0 {
		return errors.NewProcessingError("%d of %d files failed and were left as .tx", run.failures, len(files))
	}

	return nil
}

// trimExternalRun holds the counts of one trim-external-txs run.
type trimExternalRun struct {
	total    int
	out      io.Writer
	mu       sync.Mutex
	counts   map[aerospike.TrimExternalOutcome]int
	bytes    int64
	failures int
	done     int
}

// record counts one file's outcome.
func (r *trimExternalRun) record(file externalTxFile, outcome aerospike.TrimExternalOutcome, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.done++

	if r.done%10000 == 0 {
		_, _ = fmt.Fprintf(r.out, "%d of %d files, %d errors\n", r.done, r.total, r.failures)
	}

	if err != nil {
		r.failures++
		_, _ = fmt.Fprintf(r.out, "error %s: %v\n", file.hash.String(), err)

		return
	}

	r.counts[outcome]++

	if outcome == aerospike.TrimExternalTrimmed || outcome == aerospike.TrimExternalWouldTrim {
		r.bytes += file.size
	}
}

// summary prints the count of each outcome, the bytes converted and the errors.
func (r *trimExternalRun) summary() {
	outcomes := make([]string, 0, len(r.counts))
	for outcome := range r.counts {
		outcomes = append(outcomes, string(outcome))
	}

	sort.Strings(outcomes)

	for _, outcome := range outcomes {
		_, _ = fmt.Fprintf(r.out, "%s: %d\n", outcome, r.counts[aerospike.TrimExternalOutcome(outcome)])
	}

	_, _ = fmt.Fprintf(r.out, ".tx bytes converted: %d, errors: %d\n", r.bytes, r.failures)
}
