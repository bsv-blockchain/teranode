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
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/cmd/seeder"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
)

const trimExternalTxsLongHelp = `Converts the full transaction files (.tx) in the Aerospike UTXO store's external blob store
into outputs-only files (.outputs), for transactions mined at or below the highest hardcoded
checkpoint. It is the backfill for utxostore_trimExternalBelowCheckpoint, which only affects new
creates. On mainnet most of a .tx file is OP_FALSE OP_RETURN data that no spend reads.

For each file the command reads the transaction's record and skips it unless the record is
external, mined only on blocks at or below the checkpoint, not conflicting and not mid-create. It
re-hashes the .tx file against its txid and checks every kept output against the utxo hash the
record holds for it. Only then does it write the .outputs file and read it back. After each batch of
files it syncs to disk the filesystem of every directory it wrote in, then checks each file again and deletes its .tx file. A file
that fails a check is left as it is and counted as an error. A file whose .outputs file would not
be smaller than the transaction is left as it is and counted as no-saving.

Afterwards a request for the full transaction answers that it is not retained, as for a record
seeded from a UTXO snapshot. Files are taken largest first, so a full disk gains space quickly.

Stop teranode first. The pruner could otherwise delete a record while its .outputs file is being
written, which leaves the .outputs file behind.

Do not run it on a node that ever synced with the catch-up checkpoint override
(blockvalidation_catchup_checkpoint_hash or _height): its records below the checkpoint may not be on
the checkpointed chain. While the override is set the command trims nothing.

--dry-run writes no file and changes no transaction record. Opening the store still does its normal
startup in Aerospike: it registers the Lua module and creates the indexes if they are missing, and
writes and deletes one probe record.`

type trimExternalTxsFlags struct {
	dryRun  *bool
	limit   *int
	workers *int
}

func registerTrimExternalTxsFlags(fs *flag.FlagSet) *trimExternalTxsFlags {
	return &trimExternalTxsFlags{
		dryRun:  fs.Bool("dry-run", false, "Check every file and report what would be converted, writing nothing"),
		limit:   fs.Int("limit", 0, "Stop after this many files (0 = all)"),
		workers: fs.Int("workers", 8, "Files converted at once"),
	}
}

// externalTxFile is one .tx file found in the external store directory.
type externalTxFile struct {
	hash chainhash.Hash
	size int64
	dir  string // the directory holding the .tx file, where the store writes its .outputs file too
}

// externalTxTrimmer is the store call the command makes for each file.
type externalTxTrimmer interface {
	TrimExternalTx(ctx context.Context, txHash *chainhash.Hash, mode aerospike.TrimExternalMode) (aerospike.TrimExternalOutcome, error)
}

// openExternalTxTrimmer opens the store the command converts through, and syncExternalStoreDir
// flushes the filesystem holding a directory. Both are variables so a test can stand in.
var (
	openExternalTxTrimmer = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, storeURL *url.URL) (externalTxTrimmer, error) {
		return aerospike.New(ctx, logger, tSettings, storeURL)
	}
	syncExternalStoreDir = seeder.SyncFilesystem
)

// trimExternalBatchFiles is how many files are written before each filesystem sync.
const trimExternalBatchFiles = 1000

func trimExternalTxsExecute(logger ulogger.Logger, tSettings *settings.Settings, f *trimExternalTxsFlags, out io.Writer) func(args []string) error {
	return func(_ []string) error {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		storeURL := tSettings.UtxoStore.UtxoStore
		if storeURL == nil || storeURL.Scheme != "aerospike" {
			return errors.NewConfigurationError("trim-external-txs needs an aerospike utxostore, got scheme %q", storeScheme(storeURL))
		}

		// The directory listed and synced is the one the store writes to.
		dir, err := externalStoreDir(storeURL)
		if err != nil {
			return err
		}

		files, err := listExternalTxFiles(dir)
		if err != nil {
			return err
		}

		_, _ = fmt.Fprintf(out, "found %d .tx files in %s\n", len(files), dir)

		store, err := openExternalTxTrimmer(ctx, logger, tSettings, storeURL)
		if err != nil {
			return errors.NewStorageError("could not open the aerospike utxo store", err)
		}

		return trimExternalTxs(ctx, store, files, *f.dryRun, *f.limit, *f.workers, syncExternalStoreDir, out)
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

	ext, err := url.Parse(raw)
	if err != nil {
		return "", errors.NewConfigurationError("could not parse externalStore %q", urlutil.RedactString(raw), err)
	}

	if ext.Scheme != "file" {
		return "", errors.NewConfigurationError("externalStore is %q, not a file store", ext.Scheme)
	}

	return ext.Host + ext.Path, nil
}

// listExternalTxFiles returns every <txid>.tx file under dir, largest first.
func listExternalTxFiles(dir string) ([]externalTxFile, error) {
	var files []externalTxFile

	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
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

		files = append(files, externalTxFile{hash: *hash, size: info.Size(), dir: filepath.Dir(path)})

		return nil
	})
	if err != nil {
		return nil, errors.NewStorageError("could not list %s", dir, err)
	}

	sort.Slice(files, func(i, j int) bool { return files[i].size > files[j].size })

	return files, nil
}

// trimExternalTxs runs TrimExternalTx over files with the given number of workers, prints a line
// per error and a summary, and fails if any file failed. Files go in batches: each batch is
// written with .tx kept, the filesystem of every directory a file was written in is synced, and
// only then are the .tx files deleted. Syncing each directory covers a filesystem mounted below
// the store's root.
func trimExternalTxs(ctx context.Context, trimmer externalTxTrimmer, files []externalTxFile, dryRun bool, limit, workers int, syncDir func(string) error, out io.Writer) error {
	if limit > 0 && limit < len(files) {
		files = files[:limit]
	}

	run := &trimExternalRun{trimmer: trimmer, workers: max(workers, 1), total: len(files), out: out, counts: map[aerospike.TrimExternalOutcome]int{}}

	firstPass := aerospike.TrimExternalWrite
	if dryRun {
		firstPass = aerospike.TrimExternalCheck
	}

	for start := 0; start < len(files) && ctx.Err() == nil; start += trimExternalBatchFiles {
		batch := files[start:min(start+trimExternalBatchFiles, len(files))]

		written := run.pass(ctx, batch, firstPass, true)
		if len(written) == 0 {
			continue
		}

		if err := syncDirs(written, syncDir); err != nil {
			run.summary()
			return errors.NewStorageError("could not sync the external store to disk; %d written .outputs files keep their .tx", len(written), err)
		}

		run.pass(ctx, written, aerospike.TrimExternalFinish, false)
	}

	run.summary()

	if err := ctx.Err(); err != nil {
		return errors.NewProcessingError("stopped after %d of %d files", run.done, len(files), err)
	}

	if run.failures > 0 {
		return errors.NewProcessingError("%d of %d files failed and were left as .tx", run.failures, len(files))
	}

	return nil
}

// syncDirs syncs the filesystem of each distinct directory the files are in.
func syncDirs(files []externalTxFile, syncDir func(string) error) error {
	dirs := make([]string, 0, len(files))
	for _, file := range files {
		dirs = append(dirs, file.dir)
	}

	slices.Sort(dirs)

	for _, dir := range slices.Compact(dirs) {
		if err := syncDir(dir); err != nil {
			return err
		}
	}

	return nil
}

// trimExternalRun holds the counts of one trim-external-txs run.
type trimExternalRun struct {
	trimmer  externalTxTrimmer
	workers  int
	total    int
	out      io.Writer
	mu       sync.Mutex
	counts   map[aerospike.TrimExternalOutcome]int
	bytes    int64
	failures int
	done     int
}

// pass runs one mode over files and returns the files it wrote, whose .tx still has to go. The
// first pass over a file counts it as done.
func (r *trimExternalRun) pass(ctx context.Context, files []externalTxFile, mode aerospike.TrimExternalMode, first bool) []externalTxFile {
	var written []externalTxFile

	jobs := make(chan externalTxFile)

	var wg sync.WaitGroup

	for i := 0; i < r.workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for file := range jobs {
				outcome, err := r.trimmer.TrimExternalTx(ctx, &file.hash, mode)
				r.record(file, outcome, err, first, &written)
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

	return written
}

// record counts one file's outcome.
func (r *trimExternalRun) record(file externalTxFile, outcome aerospike.TrimExternalOutcome, err error, first bool, written *[]externalTxFile) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if first {
		r.done++

		if r.done%10000 == 0 {
			_, _ = fmt.Fprintf(r.out, "%d of %d files, %d errors\n", r.done, r.total, r.failures)
		}
	}

	switch {
	case err != nil:
		r.failures++
		_, _ = fmt.Fprintf(r.out, "error %s: %v\n", file.hash.String(), err)
	case outcome == aerospike.TrimExternalWritten:
		*written = append(*written, file)
	default:
		r.counts[outcome]++

		if outcome == aerospike.TrimExternalTrimmed || outcome == aerospike.TrimExternalWouldTrim {
			r.bytes += file.size
		}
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
