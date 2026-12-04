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
record holds for it. Only then does it write the .outputs file, read it back and delete the .tx
file. A file that fails a check is left as it is and counted as an error. A file whose spendable
outputs are not smaller than the transaction is left as it is and counted as no-saving.

Afterwards a request for the full transaction answers that it is not retained, as for a record
seeded from a UTXO snapshot. Files are taken largest first, so a full disk gains space quickly.

Stop teranode first. The pruner could otherwise delete a record while its .outputs file is being
written, which leaves the .outputs file behind.

--dry-run writes no file and changes no transaction record. Opening the store still does its normal
startup in Aerospike: it registers the Lua module and creates the indexes if they are missing, and
writes and deletes one probe record.`

type trimExternalTxsFlags struct {
	dir     *string
	dryRun  *bool
	limit   *int
	workers *int
}

func registerTrimExternalTxsFlags(fs *flag.FlagSet) *trimExternalTxsFlags {
	return &trimExternalTxsFlags{
		dir:     fs.String("dir", "", "Directory of the external blob store (default: the file path in the utxostore URL's externalStore)"),
		dryRun:  fs.Bool("dry-run", false, "Check every file and report what would be converted, writing nothing"),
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
	TrimExternalTx(ctx context.Context, txHash *chainhash.Hash, dryRun bool) (aerospike.TrimExternalOutcome, error)
}

func trimExternalTxsExecute(logger ulogger.Logger, tSettings *settings.Settings, f *trimExternalTxsFlags, out io.Writer) func(args []string) error {
	return func(_ []string) error {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		storeURL := tSettings.UtxoStore.UtxoStore
		if storeURL == nil || storeURL.Scheme != "aerospike" {
			return errors.NewConfigurationError("trim-external-txs needs an aerospike utxostore, got scheme %q", storeScheme(storeURL))
		}

		dir := *f.dir
		if dir == "" {
			var err error
			if dir, err = externalStoreDir(storeURL); err != nil {
				return err
			}
		}

		files, err := listExternalTxFiles(dir)
		if err != nil {
			return err
		}

		_, _ = fmt.Fprintf(out, "found %d .tx files in %s\n", len(files), dir)

		store, err := aerospike.New(ctx, logger, tSettings, storeURL)
		if err != nil {
			return errors.NewStorageError("could not open the aerospike utxo store", err)
		}

		return trimExternalTxs(ctx, store, files, *f.dryRun, *f.limit, *f.workers, out)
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
		return "", errors.NewConfigurationError("the utxostore URL has no externalStore; pass --dir")
	}

	ext, err := url.Parse(raw)
	if err != nil {
		return "", errors.NewConfigurationError("could not parse externalStore %q; pass --dir", urlutil.RedactString(raw), err)
	}

	if ext.Scheme != "file" {
		return "", errors.NewConfigurationError("externalStore is %q, not a file store; pass --dir", ext.Scheme)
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
func trimExternalTxs(ctx context.Context, trimmer externalTxTrimmer, files []externalTxFile, dryRun bool, limit, workers int, out io.Writer) error {
	if limit > 0 && limit < len(files) {
		files = files[:limit]
	}

	if workers < 1 {
		workers = 1
	}

	var (
		mu       sync.Mutex
		counts   = map[aerospike.TrimExternalOutcome]int{}
		bytes    int64
		failures int
		done     int
	)

	jobs := make(chan externalTxFile)

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for file := range jobs {
				outcome, err := trimmer.TrimExternalTx(ctx, &file.hash, dryRun)

				mu.Lock()

				done++

				if err != nil {
					failures++
					_, _ = fmt.Fprintf(out, "error %s: %v\n", file.hash.String(), err)
				} else {
					counts[outcome]++

					if outcome == aerospike.TrimExternalTrimmed || outcome == aerospike.TrimExternalWouldTrim {
						bytes += file.size
					}
				}

				if done%10000 == 0 {
					_, _ = fmt.Fprintf(out, "%d of %d files, %d errors\n", done, len(files), failures)
				}

				mu.Unlock()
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

	outcomes := make([]string, 0, len(counts))
	for outcome := range counts {
		outcomes = append(outcomes, string(outcome))
	}

	sort.Strings(outcomes)

	for _, outcome := range outcomes {
		_, _ = fmt.Fprintf(out, "%s: %d\n", outcome, counts[aerospike.TrimExternalOutcome(outcome)])
	}

	_, _ = fmt.Fprintf(out, ".tx bytes converted: %d, errors: %d\n", bytes, failures)

	if err := ctx.Err(); err != nil {
		return errors.NewProcessingError("stopped after %d of %d files", done, len(files), err)
	}

	if failures > 0 {
		return errors.NewProcessingError("%d of %d files failed and were left as .tx", failures, len(files))
	}

	return nil
}
