// Package seeder provides functionality for processing blockchain headers and UTXO sets.
// It is designed to initialize the seeder service, handle headers and UTXOs, and manage
// related operations such as profiling and signal handling.
//
// Usage:
//
// This package is typically used as a command-line tool to process blockchain data
// from specified input files and store the results in appropriate stores.
//
// Functions:
//   - Seeder: Initializes the seeder service and orchestrates header and UTXO processing.
//
// Side effects:
//
// Functions in this package may interact with external stores, print to stdout, and
// handle system signals for graceful termination.
package seeder

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	_ "net/http/pprof" //nolint:gosec // This is used for internal profiling
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	blockchainsvc "github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/ordishs/gocore"
	"golang.org/x/sync/errgroup"
)

const (
	errMsgFailedToReadUTXO = "failed to read UTXO set header"

	// checksumSidecarExtension matches the sidecar extension the blob file
	// store writes alongside every blob it stores (stores/blob/file), so a
	// snapshot produced by the UTXO persister and copied into inputDir
	// carries its checksum sidecar with it.
	checksumSidecarExtension = ".sha256"
)

// utxoSetTip identifies the block at which an imported UTXO set is complete.
// The BlockAssembler checkpoint is keyed to this tip, since block assembly may
// only safely resume on top of the block up to which the UTXO set (including
// coinbase UTXOs) has been fully materialised.
type utxoSetTip struct {
	hash   chainhash.Hash
	height uint32
	// lanes is set at utxostore_laneMigration shadow: the positions the seed gave its records,
	// whose rows the seeder writes once the header pass has stored the blocks.
	lanes *seededLanes
	// rowsOnly is set when a plain re-run finishes an imported seed's rows without importing: it
	// keeps a checkpoint above the tip, which a node that ran since wrote.
	rowsOnly bool
}

// usage prints the usage message and exits the program with an error code.
func usage(msg string) {
	if msg != "" {
		fmt.Printf("Error: %s\n\n", msg)
	}

	fmt.Printf("Usage: seeder -inputDir <folder> -hash <hash> [-skipHeaders] [-skipUTXOs]\n")
	fmt.Printf("The UTXO set is <hash>.utxo-set, or <hash>.utxo-set.zst as one zstd file or a directory of zstd pieces.\n\n")

	os.Exit(1)
}

// Seeder initializes the seeder service, processes headers and UTXOs, and starts the profiler server.
//
// Parameters:
//   - logger: Logger instance for logging messages.
//   - appSettings: Application settings containing configuration values.
//   - inputDir: Directory containing input files.
//   - hash: Hash value used to locate specific files.
//   - skipHeaders: Boolean flag to skip processing headers.
//   - skipUTXOs: Boolean flag to skip processing UTXOs.
//
// Side effects:
//   - Starts a profiler server.
//   - Processes headers and UTXOs concurrently, except that the headers go first at utxostore_laneMigration
//     shadow and lanes, and on SQLite at off when the store already holds an earlier seed's records.
//   - Handles system signals for graceful termination.
//   - Prints messages to stdout.
//
//nolint:gocognit // Requires refactoring to reduce cognitive complexity
func Seeder(logger ulogger.Logger, appSettings *settings.Settings, inputDir string, hash string,
	skipHeaders bool, skipUTXOs bool, force bool, recoverCheckpoint bool, skipChecksum bool) error {
	if err := settings.CheckLaneMigration(appSettings.UtxoStore.LaneMigration); err != nil {
		return err
	}

	if force && recoverCheckpoint {
		return errors.NewProcessingError("-force and -recover-checkpoint are mutually exclusive: -force re-imports the UTXO set, -recover-checkpoint never imports")
	}

	// Both flags do their work inside the UTXO pass, which -skipUTXOs never
	// starts: utxoTip stays nil, the tip record is never written and the run
	// still exits 0. An operator following the "re-run with -recover-checkpoint"
	// hint who also passes -skipUTXOs would see success with the checkpoint
	// still missing, so refuse the combination rather than silently no-op.
	if (force || recoverCheckpoint) && skipUTXOs {
		return errors.NewProcessingError("-force and -recover-checkpoint both require the UTXO pass: do not combine either with -skipUTXOs")
	}

	profilerAddr := appSettings.ProfilerAddr
	if profilerAddr != "" {
		go func() {
			logger.Infof("Profiler listening on http://%s/debug/pprof", profilerAddr)

			util.RegisterGocoreStatsHandlers(nil)

			prefix := appSettings.StatsPrefix
			logger.Infof("StatsServer listening on http://%s/%s/stats", profilerAddr, prefix)

			server := &http.Server{
				Addr:         profilerAddr,
				Handler:      nil,
				ReadTimeout:  60 * time.Second,
				WriteTimeout: 60 * time.Second,
				IdleTimeout:  120 * time.Second,
			}

			// http.DefaultServeMux.Handle("/debug/fgprof", fgprof.Handler())
			if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Errorf("Profiler server failed: %v", err)
			}
		}()
	}

	// The headers-file path is always derived (not only when processing headers):
	// the UTXO pass reads it to recover the authoritative coinbase transactions
	// so seeded coinbases keep their input. Existence is only enforced when the
	// header pass will actually consume it.
	headerFile := filepath.Join(inputDir, hash+".utxo-headers")

	// The UTXO set is <hash>.utxo-set, or <hash>.utxo-set.zst as one zstd file
	// or a directory of zstd pieces, decompressed as it is read. Only the UTXO
	// pass reads it, so a headers-only run does not look for it.
	utxoFile := filepath.Join(inputDir, hash+".utxo-set")

	var err error

	if !skipUTXOs {
		if utxoFile, err = findUTXOSet(inputDir, hash); err != nil {
			return err
		}
	}

	// expectedUTXOSetSHA256 is set for a compressed UTXO set only: its checksum
	// is checked in the import pass itself, since checking it first would
	// decompress the whole set once more before the import begins. A run that
	// does not import reads the set through the hash instead (processUTXOs).
	var expectedUTXOSetSHA256 string

	if !skipHeaders {
		// Check the header file exists
		if _, err := os.Stat(headerFile); os.IsNotExist(err) {
			usage(fmt.Sprintf("Headers file %s does not exist", headerFile))
		}

		if !skipChecksum {
			if err := verifyChecksum(logger, headerFile); err != nil {
				return errors.NewProcessingError("checksum verification failed for headers file %s", headerFile, err)
			}
		}
	} else if !skipUTXOs && !skipChecksum {
		// The header pass itself is skipped, but processUTXOs still reads
		// headerFile back (via loadCoinbaseTxs) to recover coinbase inputs, so a
		// corrupted headers file must not be silently consumed just because
		// -skipHeaders was passed. Unlike the pass above, absence is fine here —
		// loadCoinbaseTxs already tolerates a missing headers file.
		if _, err := os.Stat(headerFile); err == nil {
			if err := verifyChecksum(logger, headerFile); err != nil {
				return errors.NewProcessingError("checksum verification failed for headers file %s", headerFile, err)
			}
		}
	}

	if !skipUTXOs {
		// Check the UTXO file exists
		info, err := os.Stat(utxoFile)
		if os.IsNotExist(err) {
			usage(fmt.Sprintf("UTXO file %s does not exist (nor %s%s)", utxoFile, utxoFile, compressedUTXOSetExtension))
		}

		// A pipe can be read once, and at shadow the seed reads the snapshot more than once,
		// starting with the checksum below.
		if err == nil && info.Mode()&os.ModeNamedPipe != 0 && appSettings.UtxoStore.LaneMigration.Stamps() {
			return errors.NewConfigurationError("%s is a named pipe, but a seed at utxostore_laneMigration shadow reads the snapshot more than once: unpack it to disk", utxoFile)
		}

		switch {
		case skipChecksum:
		case isCompressedUTXOSet(utxoFile):
			// The sidecar is read and parsed now, so a malformed one fails in
			// seconds rather than after the import.
			if expectedUTXOSetSHA256, err = readChecksumSidecar(logger, uncompressedUTXOSetPath(utxoFile)); err != nil {
				return errors.NewProcessingError("checksum verification failed for UTXO file %s", utxoFile, err)
			}

			if expectedUTXOSetSHA256 != "" {
				logger.Infof("UTXO set %s is compressed; its checksum is verified as it is read", utxoFile)
			}
		default:
			if err := verifyChecksum(logger, utxoFile); err != nil {
				return errors.NewProcessingError("checksum verification failed for UTXO file %s", utxoFile, err)
			}
		}
	}

	if skipChecksum {
		logger.Warnf("-skipChecksum set: not verifying %s / %s against their checksum sidecars; the caller must have verified them", headerFile, utxoFile)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle CTRL-C (SIGINT)
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		fmt.Println("\nCTRL-C pressed. Cancelling all operations...")
		cancel()
	}()

	// Start http server for the profiler
	go func() {
		logger.Errorf("%v", http.ListenAndServe(":6060", nil)) //nolint:gosec // needs enhanced options for timeouts
	}()

	wg := sync.WaitGroup{}

	// A single blockchain store handle is shared across header import, the
	// BlockAssembler-state pre-flight check and the final state write. Opening
	// it once (rather than per pass) is required for correctness: an in-memory
	// store is per-handle, and concurrent handles would race on schema creation.
	var (
		blockchainStore blockchain.Store
		headerErr       error
		utxoErr         error
		utxoTip         *utxoSetTip
	)

	if !skipHeaders || !skipUTXOs {
		var err error

		blockchainStore, err = openBlockchainStore(logger, appSettings)
		if err != nil {
			logger.Fatalf("Failed to create blockchain store: %v", err)
		}

		defer func() {
			_ = blockchainStore.Close(context.Background())
		}()

		// At off the import writes records without lane positions, which a completed conversion
		// would vouch for at the next start at shadow.
		if !skipUTXOs && appSettings.UtxoStore.LaneMigration == settings.LaneMigrationOff {
			if err = blockchainsvc.RefuseOffAfterLaneConversion(ctx, blockchainStore, "the seeder"); err != nil {
				return err
			}
		}
	}

	// A plain run over a store that shows an earlier import is refused here, before the header pass
	// has run for minutes. processUTXOs makes the same checks again, where it decides whether to skip the import.
	importSkipped := false

	if !skipUTXOs && !force && !recoverCheckpoint {
		var err error

		if importSkipped, err = refuseBeforeHeaders(ctx, logger, appSettings, blockchainStore); err != nil {
			return err
		}
	}

	// A run that will import at a step that stamps lane positions has the UTXO pass's setting
	// refusals made here too, before the header pass has run for minutes. processUTXOs makes them
	// again: the stores can change during the header pass. At off the two passes start together
	// as before.
	if !skipUTXOs && !recoverCheckpoint && !importSkipped && appSettings.UtxoStore.LaneMigration.Stamps() {
		if err := refuseSeedBeforeHeaders(ctx, logger, appSettings); err != nil {
			return err
		}
	}

	// At shadow the UTXO pass needs the block IDs the header pass stores, on any engine, so the
	// header pass finishes first and a failure in it stops the run before any UTXO work. At off the
	// import clears the done records a shadow seed of the same snapshot left. On SQLite, whose shared
	// cache fails a second writer with a table lock instead of making it wait, the header pass then
	// finishes first too.
	headersFirst := false

	if !skipUTXOs {
		headersFirst = appSettings.UtxoStore.LaneMigration.Stamps()

		if !headersFirst && strings.HasPrefix(appSettings.BlockChain.StoreURL.Scheme, "sqlite") {
			var err error

			if headersFirst, err = holdsSeedRecords(ctx, blockchainStore, utxoFile); err != nil {
				return err
			}
		}
	}

	if !skipHeaders {
		wg.Add(1)

		go func() {
			defer wg.Done()

			logger.Infof("Processing headers...")
			logger.Infof("Blockchain store: %s", urlutil.Redact(appSettings.BlockChain.StoreURL))

			// Process the headers
			if err := processHeaders(ctx, logger, blockchainStore, headerFile); err != nil {
				headerErr = err
				logger.Errorf("Failed to process headers: %v", err)

				return
			}

			logger.Infof("Finished processing headers")
		}()
	}

	if headersFirst {
		wg.Wait()

		if headerErr != nil {
			return errors.NewProcessingError("seeder failed to process headers", headerErr)
		}
	}

	if !skipUTXOs {
		wg.Add(1)

		go func() {
			defer wg.Done()

			logger.Infof("Processing UTXOs...")
			logger.Infof("UTXO store: %s", urlutil.Redact(appSettings.UtxoStore.UtxoStore))

			// Process the UTXOs
			tip, err := processUTXOs(ctx, logger, appSettings, blockchainStore, utxoFile, headerFile, force, recoverCheckpoint, expectedUTXOSetSHA256)
			if err != nil {
				utxoErr = err
				logger.Errorf("Failed to process UTXOs: %v", err)

				return
			}

			utxoTip = tip

			logger.Infof("Finished processing UTXOs")
		}()
	}

	wg.Wait()

	if headerErr != nil {
		return errors.NewProcessingError("seeder failed to process headers", headerErr)
	}

	if utxoErr != nil {
		return errors.NewProcessingError("seeder failed to process UTXOs", utxoErr)
	}

	// Persist the BlockAssembler checkpoint only after the UTXO set has been
	// imported successfully. The checkpoint reflects the UTXO store's
	// completeness (block assembly is the sole creator of coinbase UTXOs), so it
	// must never be advanced when UTXOs were skipped or failed. When UTXOs were
	// skipped because lastProcessed.dat already existed, utxoTip is nil and any
	// existing checkpoint is left untouched, except at utxostore_laneMigration
	// shadow when the seed's rows are not all written: then the tip comes back
	// with its lanes, the rows are written and the checkpoint is rewritten at the
	// snapshot's tip, unless one is already above it. A failure here must be fatal: the
	// UTXO set is imported but the node would otherwise start with no checkpoint
	// and a plain re-run skips the (now-complete) UTXO pass, never retrying it.
	if !skipUTXOs && utxoTip != nil {
		// The rows go before the checkpoint, so a run that fails between them writes no new
		// checkpoint. With no checkpoint, -recover-checkpoint or -force writes the rows again.
		// Over an earlier checkpoint, a plain re-run writes the rows and then this tip's
		// checkpoint while the rows-done record is unset; a run that stopped after setting it and
		// before the checkpoint leaves the earlier checkpoint. A retry with the same rows writes
		// nothing. A re-run that only writes the rows reads the stored checkpoint first, so one it
		// cannot read stops the run before the rows are recorded as written.
		keep := false

		if utxoTip.rowsOnly {
			above, height, err := checkpointAbove(ctx, blockchainStore, utxoTip.height)
			if err != nil {
				return errors.NewProcessingError("seeder failed to read the BlockAssembler state", err)
			}

			if above {
				logger.Warnf("the BlockAssembler checkpoint is at height %d, above the snapshot's tip at %d, so it is kept", height, utxoTip.height)
			}

			keep = above
		}

		if utxoTip.lanes != nil {
			if err := writeSeededRows(ctx, logger, blockchainStore, utxoTip.lanes, utxoTip, appSettings.LaneDepth()); err != nil {
				return errors.NewProcessingError("seeder failed to write the seeded lane rows", err)
			}
		}

		if keep {
			return nil
		}

		if err := writeBlockAssemblerState(ctx, logger, blockchainStore, utxoTip); err != nil {
			return errors.NewProcessingError("seeder failed to set BlockAssembler state", err)
		}
	}

	return nil
}

// seedHeadersBatch is how many headers processHeaders hands a seedHeaderStorer at a time. A variable
// only so a test can lower it. On the 980,601 mainnet headers 10,000 was no faster than 1,000, and a
// smaller batch stays further inside its time limit.
var seedHeadersBatch = 1000

// seedHeaderStorer is a blockchain store that stores a run of headers in one transaction. The SQL
// store has it; a wrapper that embeds blockchain.Store does not show it, and its headers go through
// StoreBlock.
type seedHeaderStorer interface {
	StoreSeedHeaders(ctx context.Context, blocks []*model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) (bool, error)
}

// seedHeaderOptions are the options the header pass stores every block with.
func seedHeaderOptions() []blockchainoptions.StoreBlockOption {
	return []blockchainoptions.StoreBlockOption{
		blockchainoptions.WithMinedSet(true),
		blockchainoptions.WithSubtreesSet(true),
		blockchainoptions.WithPersistedAt(), // Mark as persisted now, since we're seeding and the block persister won't be able to do it later
	}
}

// storeHeaders stores the blocks, which are a run of the snapshot's chain in order. A store with
// StoreSeedHeaders is tried first, with one seederDBTimeout for the whole call; when it has none, or
// answers false because the run cannot be stored that way, each block goes through StoreBlock, each
// with a seederDBTimeout of its own. A call that runs out of time is an error that says so, and is
// never read as ErrBlockExists, which a block already stored may be answered with.
func storeHeaders(ctx context.Context, blockchainStore blockchain.Store, blocks []*model.Block) error {
	if storer, ok := blockchainStore.(seedHeaderStorer); ok {
		var stored bool

		timedOut, err := runBounded(ctx, func(ctx context.Context) error {
			var storeErr error

			stored, storeErr = storer.StoreSeedHeaders(ctx, blocks, "headers", seedHeaderOptions()...)

			return storeErr
		})

		switch {
		case timedOut:
			return errors.NewProcessingError("storing the headers at heights %d to %d ran out of time after %s; a re-run skips the ones that are stored", blocks[0].Height, blocks[len(blocks)-1].Height, seederDBTimeout, err)
		case err != nil && !errors.Is(err, errors.ErrBlockExists):
			// An error that says a block exists leaves nothing written: the blocks go through
			// StoreBlock, which skips what is stored.
			return errors.NewProcessingError("failed to add blocks", err)
		case err == nil && stored:
			return nil
		}
	}

	for _, block := range blocks {
		timedOut, err := runBounded(ctx, func(ctx context.Context) error {
			_, _, storeErr := blockchainStore.StoreBlock(ctx, block, "headers", seedHeaderOptions()...)

			return storeErr
		})

		switch {
		case timedOut:
			return errors.NewProcessingError("storing the header at height %d ran out of time after %s", block.Height, seederDBTimeout, err)
		case err != nil && !errors.Is(err, errors.ErrBlockExists):
			return errors.NewProcessingError("failed to add block", err)
		}
		// ErrBlockExists is not fatal: a prior run already stored this block
		// (e.g. a -force re-run after the header pass rejected a bad file), so
		// storing it again is an idempotent replay.
	}

	return nil
}

// runBounded is withDBTimeout that also reports whether the bound ended the call: its context
// finished with its deadline, whatever error the call gave back.
func runBounded(ctx context.Context, fn func(ctx context.Context) error) (timedOut bool, err error) {
	err = withDBTimeout(ctx, func(ctx context.Context) error {
		callErr := fn(ctx)
		timedOut = callErr != nil && errors.Is(ctx.Err(), context.DeadlineExceeded)

		return callErr
	})

	return timedOut, err
}

// processHeaders reads the UTXO headers from a file and stores them in the blockchain store.
//
//nolint:gocognit // Requires refactoring to reduce cognitive complexity
func processHeaders(ctx context.Context, logger ulogger.Logger, blockchainStore blockchain.Store, headersFile string) error {
	var (
		f   *os.File
		err error
	)

	f, err = os.Open(headersFile)
	if err != nil {
		return errors.NewStorageError("failed to open file", err)
	}

	defer func() {
		_ = f.Close()
	}()

	reader := bufio.NewReader(f)

	var header fileformat.Header

	header, err = fileformat.ReadHeader(reader)
	if err != nil {
		return errors.NewProcessingError(errMsgFailedToReadUTXO, err)
	}

	if header.FileType() != fileformat.FileTypeUtxoHeaders {
		return errors.NewProcessingError("Invalid file type: %s", header.FileType())
	}

	var (
		hash   chainhash.Hash
		height uint32
	)

	if err = binary.Read(reader, binary.LittleEndian, &hash); err != nil {
		return errors.NewProcessingError(errMsgFailedToReadUTXO, err)
	}

	if err = binary.Read(reader, binary.LittleEndian, &height); err != nil {
		return errors.NewProcessingError(errMsgFailedToReadUTXO, err)
	}

	// Note: Block persistence state is now tracked in the database via persisted_at column
	// No need to write to a state file anymore

	var (
		headersProcessed uint64
		recordsRead      uint64
		txCount          uint64
	)

	// Determine if this is V1 (without coinbase) or V2 (with coinbase)
	isV1 := header.IsUtxoHeadersV1()
	if isV1 {
		logger.Infof("Reading V1 utxo-headers (without coinbase transactions)")
	} else {
		logger.Infof("Reading V2 utxo-headers (with coinbase transactions)")
	}

	var blockIndex *utxopersister.BlockIndex

	// The blocks are stored seedHeadersBatch at a time, by a store that can (seedHeaderStorer), and
	// one by one by StoreBlock otherwise. A batch is stored before the record count is checked below,
	// so the count of persisted blocks that message gives stays true.
	batch := make([]*model.Block, 0, seedHeadersBatch)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}

		if flushErr := storeHeaders(ctx, blockchainStore, batch); flushErr != nil {
			return flushErr
		}

		for _, block := range batch {
			headersProcessed++
			txCount += block.TransactionCount

			if block.Height%10000 == 0 {
				fmt.Printf("Processed to block height %d\n", block.Height)
			}
		}

		batch = batch[:0]

		return nil
	}

	for {
		blockIndex, err = utxopersister.NewUTXOHeaderFromReader(reader, isV1)
		if err != nil {
			// The blocks read before the end or the error are stored either way.
			if flushErr := flush(); flushErr != nil {
				return flushErr
			}

			if errors.Is(err, io.EOF) {
				break
			}

			return errors.NewProcessingError("failed to read UTXO", err)
		}

		recordsRead++

		if blockIndex.Height == 0 {
			// The genesis block is already in the store
			continue
		}

		batch = append(batch, &model.Block{
			Header:           blockIndex.BlockHeader,
			CoinbaseTx:       blockIndex.CoinbaseTx,
			TransactionCount: blockIndex.TxCount,
			Height:           blockIndex.Height,
		})

		if len(batch) == seedHeadersBatch {
			if err = flush(); err != nil {
				return err
			}
		}
	}

	// A clean io.EOF cannot tell a complete file from one cut on a record
	// boundary, and utxo-headers files have no footer. WriteHeadersToStore
	// writes exactly one record per height from 0 to the tip height read above,
	// so the record count must equal tipHeight+1.
	// This check runs only after every block has already gone through
	// StoreBlock, so the operator has to be told the blockchain store has
	// changed and a re-run will replay those blocks.
	if expected := uint64(height) + 1; recordsRead != expected {
		return errors.NewProcessingError(
			"utxo-headers file %s record count mismatch%s: expected %d records (heights 0..%d), read %d; the %d blocks stored so far have already been persisted",
			headersFile, truncationHint(recordsRead, expected), expected, height, recordsRead, headersProcessed)
	}

	logger.Infof("FINISHED  %16s headers with %16s transactions", formatNumber(headersProcessed), formatNumber(txCount))

	return nil
}

// openSeedBlockStore opens the block store the seed's records live in.
func openSeedBlockStore(logger ulogger.Logger, appSettings *settings.Settings) (blob.Store, error) {
	blockStoreURL := appSettings.Block.BlockStore
	if blockStoreURL == nil {
		return nil, errors.NewConfigurationError("blockstore URL not found in config")
	}

	hashPrefix := -2

	if blockStoreURL.Query().Get("hashPrefix") != "" {
		var err error

		hashPrefix, err = strconv.Atoi(blockStoreURL.Query().Get("hashPrefix"))
		if err != nil {
			return nil, errors.NewConfigurationError("the blockstore URL's hashPrefix is not a number")
		}
	}

	logger.Infof("Using blockStore at %s with hashPrefix %d", urlutil.Redact(blockStoreURL), hashPrefix)

	blockStore, err := blob.NewStore(logger, blockStoreURL, options.WithHashPrefix(hashPrefix))
	if err != nil {
		return nil, errors.NewStorageError("failed to create blockStore", err)
	}

	return blockStore, nil
}

// refuseBeforeHeaders refuses a plain run over a store that shows an earlier import, as the UTXO
// pass would, so the refusal comes before the header pass starts. It returns whether the import
// would be skipped; a completed seed goes on, headers included.
func refuseBeforeHeaders(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings, blockchainStore blockchain.Store) (bool, error) {
	blockStore, err := openSeedBlockStore(logger, appSettings)
	if err != nil {
		return false, err
	}

	if err = refuseAfterIncompleteImport(ctx, blockStore); err != nil {
		return false, err
	}

	return checkSkipUTXOImport(ctx, blockStore, blockchainStore)
}

// refuseSeedBeforeHeaders makes the refusals the UTXO pass would make for a run that will import
// at a step that stamps lane positions, before the header pass: a UTXO store that cannot be opened
// for the seed, one without its lane columns, skipStore, and worker counts out of range. The caller
// leaves it out for a run that will not import.
//
// It opens the store from a copy of appSettings, because seedingExternalStoreURL leaves a URL it
// has already tuned alone and returns no sync path for it, so tuning appSettings here would make
// processUTXOs drop the final sync. It writes nothing beyond what opening the store does, and
// closes the store before the header pass starts. processUTXOs makes every check again.
func refuseSeedBeforeHeaders(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) error {
	if err := refuseSkipStoreAtShadow(); err != nil {
		return err
	}

	if err := checkWorkerCounts(seedWorkerCounts(seedExternalStoreConcurrency())); err != nil {
		return err
	}

	probe := *appSettings

	utxoStore, _, err := openSeedUTXOStore(ctx, logger, &probe)
	if err != nil {
		return err
	}

	defer func() {
		if closeErr := utxoStore.Close(ctx); closeErr != nil {
			logger.Warnf("closing the UTXO store opened to check the seed's settings failed: %v", closeErr)
		}
	}()

	return checkLaneSchema(ctx, utxoStore)
}

// refuseSkipStoreAtShadow refuses skipStore at a step that stamps lane positions: it writes
// nothing, and the import would then be recorded as done and its rows written for records that
// were never stored.
func refuseSkipStoreAtShadow() error {
	if gocore.Config().GetBool("skipStore", false) {
		return errors.NewConfigurationError("skipStore cannot be used at utxostore_laneMigration shadow")
	}

	return nil
}

// seedExternalStoreConcurrency is the concurrency limit of the UTXO store's external blob store
// during a seed.
func seedExternalStoreConcurrency() int {
	concurrency, _ := gocore.Config().GetInt("seeder_externalStoreConcurrency", 256)

	return concurrency
}

// seedWorkerCounts reads the worker counts of the import's two passes.
func seedWorkerCounts(externalStoreConcurrency int) (workerCount, multiRecordWorkerCount int) {
	// Multi-record txs go through a much slower create path, so they get their
	// own pass (see importUTXOSet). Their workers only wait on the external
	// store semaphore beyond its size, so the default matches it.
	defaultMultiRecordWorkers := externalStoreConcurrency
	if defaultMultiRecordWorkers <= 0 {
		defaultMultiRecordWorkers = 1024
	}

	// Each worker blocks until its create has been written, so workerCount is
	// the number of txs in flight. It must comfortably exceed the store batch
	// size (utxostore_storeBatcherSize) for batches to fill instead of flushing
	// on the batch timer; 16384 was the measured knee against Aerospike.
	workerCount, _ = gocore.Config().GetInt("workerCount", 16384)
	multiRecordWorkerCount, _ = gocore.Config().GetInt("multiRecordWorkerCount", defaultMultiRecordWorkers)

	return workerCount, multiRecordWorkerCount
}

// checkWorkerCounts refuses worker counts importUTXOSet cannot run with.
func checkWorkerCounts(workerCount, multiRecordWorkerCount int) error {
	if workerCount < 1 || multiRecordWorkerCount < 1 || workerCount > maxWorkerCount || multiRecordWorkerCount > maxWorkerCount {
		return errors.NewConfigurationError("workerCount (%d) and multiRecordWorkerCount (%d) must both be between 1 and %d", workerCount, multiRecordWorkerCount, maxWorkerCount)
	}

	return nil
}

// openSeedUTXOStore tunes appSettings for a seed (the UTXO store URL and its external store
// concurrency), opens the UTXO store and probes the final filesystem sync. It returns the store and
// the directory to sync after the import, "" when none is needed. appSettings is changed and
// must not be tuned a second time, so a check that only opens the store passes a copy.
func openSeedUTXOStore(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings) (utxo.Store, string, error) {
	// Seeding-only store tuning. The default "data" still fsyncs each external
	// blob's content but skips the per-blob directory fsync: after a host crash
	// a blob is either complete or its name is gone, and a re-run rewrites the
	// missing ones. One syncfs of the external store before lastProcessed.dat is
	// written makes the directory entries of the completed seed durable. See
	// seedingExternalStoreURL for what is (not) changed.
	fsyncMode, _ := gocore.Config().Get("seeder_externalStoreFsyncMode", "data")

	storeURL, syncPath, err := seedingExternalStoreURL(appSettings.UtxoStore.UtxoStore, fsyncMode)
	if err != nil {
		return nil, "", err
	}

	appSettings.UtxoStore.UtxoStore = storeURL

	if resumeUnsafeAfterHostCrash(storeURL) {
		logger.Warnf("External store fsyncMode is none: if the host crashes during this seed, wipe the UTXO store and re-run with -force; a plain re-run can keep partially written blobs")
	}

	externalStoreConcurrency := seedExternalStoreConcurrency()
	appSettings.UtxoStore.ExternalStoreConcurrency = externalStoreConcurrency

	logger.Infof("Using utxostore at %s with external store concurrency %d", urlutil.Redact(appSettings.UtxoStore.UtxoStore), externalStoreConcurrency)

	utxoStore, err := utxofactory.NewStore(ctx, logger, appSettings, "seeder", false)
	if err != nil {
		return nil, "", errors.NewStorageError("failed to create utxostore", err)
	}

	// Probe the final sync now (the store has created its directory), so an
	// unsupported platform or an unusable path fails before hours of import
	// rather than just before lastProcessed.dat.
	if syncPath != "" {
		if err = syncExternalStore(syncPath); err != nil {
			_ = utxoStore.Close(ctx)

			return nil, "", errors.NewStorageError("cannot sync the external store filesystem at %s", syncPath, err)
		}
	}

	return utxoStore, syncPath, nil
}

// processUTXOs reads the UTXO set from a file and stores it in the UTXO store.
// When expectedSHA256 is set, the import also hashes the uncompressed set and
// fails on a mismatch before marking the seed complete.
//
//nolint:gocognit // Requires refactoring to reduce cognitive complexity
func processUTXOs(ctx context.Context, logger ulogger.Logger, appSettings *settings.Settings, blockchainStore blockchain.Store, utxoFile, headersFile string, force, recoverCheckpoint bool, expectedSHA256 string) (*utxoSetTip, error) {
	blockStore, err := openSeedBlockStore(logger, appSettings)
	if err != nil {
		return nil, err
	}

	switch {
	case recoverCheckpoint:
		// The opt-in cheap path: write the checkpoint from the utxo-set preamble
		// without importing. Only when the store proves a completed import of this
		// exact snapshot; anything else is refused rather than quietly turned into
		// an hours-long re-import the operator did not ask for.
		var checked *utxoSetTip

		checked, err = recoverableTip(ctx, logger, blockStore, blockchainStore, utxoFile)
		if err != nil {
			return nil, err
		}

		if checked == nil {
			return nil, errors.NewProcessingError("-recover-checkpoint refused: the block store does not record a completed import of %s with no BlockAssembler checkpoint; nothing was written. To import the UTXO set instead, re-run with -force", utxoFile)
		}

		logger.Infof("lastProcessed.dat matches %s and no BlockAssembler checkpoint was found; recovering the checkpoint without re-importing", utxoFile)

		tip := checked

		if expectedSHA256 != "" {
			// A compressed set is verified in a later opening, so the verified
			// bytes must name the tip that was checked against the block store.
			var verified *utxoSetTip

			if verified, err = verifyUTXOSetFile(ctx, utxoFile, expectedSHA256); err != nil {
				return nil, err
			}

			if *verified != *checked {
				return nil, errors.NewProcessingError("-recover-checkpoint refused: %s changed while it was read: the verified set has tip %s at height %d, the block store records %s at height %d; nothing was written", utxoFile, verified.hash.String(), verified.height, checked.hash.String(), checked.height)
			}

			tip = verified
		}

		if !appSettings.UtxoStore.LaneMigration.Stamps() {
			return tip, nil
		}

		// An import made at off with no grant recorded for its tip has no positions: its
		// checkpoint is recovered without rows, as before shadow stamped seeds. One that a
		// refused forced seed at shadow left a grant for is refused below; recover it at off.
		recorded, granted, grantErr := readSeederGrant(ctx, blockchainStore, tip.hash)
		if grantErr != nil || !granted {
			if grantErr == nil {
				logger.Warnf("no lane grant is recorded for the seed of %s: recovering its checkpoint without lane rows; an import made at off gave its records no lane position", tip.hash.String())
			}

			return tip, grantErr
		}

		// The earlier run imported with these positions but stopped before its rows, which go
		// with the checkpoint, so they are written now.
		if tip.lanes, err = recordedSeedLanes(ctx, logger, blockchainStore, utxoFile, tip.hash, recorded); err != nil {
			return nil, err
		}

		if err = checkRecordedPositions(ctx, logger, appSettings, utxoFile, tip.lanes, missingRefused); err != nil {
			return nil, err
		}

		return tip, nil
	case !force:
		// Checked before the skip decision: a stopped compressed import also
		// cleared lastProcessed.dat, which would otherwise read as a fresh seed.
		if err = refuseAfterIncompleteImport(ctx, blockStore); err != nil {
			return nil, err
		}

		var skip bool

		skip, err = checkSkipUTXOImport(ctx, blockStore, blockchainStore)
		if err != nil {
			return nil, err
		}

		if skip {
			// The store has already been fully seeded, so the import is skipped. A
			// compressed set is still verified, as a plain one was before this point.
			// At off, or at shadow once every seeded row is written, a nil tip
			// leaves any existing BlockAssembler checkpoint untouched. At shadow
			// with the seed's rows not all written, the tip comes back with its
			// lanes: the caller reads the stored checkpoint, stopping if it cannot, then
			// writes the rows and this tip's checkpoint, replacing an existing one at or
			// below the tip. A seed made at off left records no row
			// can name, so at shadow it is refused.
			logger.Errorf("lastProcessed.dat exists, skipping UTXOs")

			if _, err = verifyUTXOSetFile(ctx, utxoFile, expectedSHA256); err != nil {
				return nil, err
			}

			var rowsOnly *utxoSetTip

			if appSettings.UtxoStore.LaneMigration.Stamps() {
				if rowsOnly, err = checkSeededAtShadow(ctx, logger, appSettings, blockchainStore, blockStore, utxoFile); err != nil {
					return nil, err
				}
			}

			return rowsOnly, nil
		}
	}

	utxoStore, syncPath, err := openSeedUTXOStore(ctx, logger, appSettings)
	if err != nil {
		return nil, err
	}

	externalStoreConcurrency := appSettings.UtxoStore.ExternalStoreConcurrency

	// Recover the authoritative coinbase transactions from the V2 utxo-headers
	// file. The UTXO set only records outputs, so a coinbase rebuilt from it
	// alone has no input; these let processUTXO store the real coinbase instead.
	// Best-effort: an absent/legacy/unreadable file just means coinbases keep
	// the output-only representation rather than failing the whole import.
	coinbaseTxs, err := loadCoinbaseTxs(logger, headersFile)
	if err != nil {
		// loadCoinbaseTxs hands back the coinbases it read before failing; keep
		// them rather than degrading to none.
		if coinbaseTxs == nil {
			coinbaseTxs = map[chainhash.Hash]*bt.Tx{}
		}

		logger.Warnf("[processUTXOs] could not fully load coinbase transactions from %s; %s coinbases recovered, the rest will be stored without their input: %v",
			headersFile, formatNumber(uint64(len(coinbaseTxs))), err)
	}

	logger.Infof("[processUTXOs] loaded %s coinbase transactions for input restoration", formatNumber(uint64(len(coinbaseTxs))))

	// Read the tip this UTXO set is complete at. importUTXOSet re-opens the
	// file for each of its passes.
	tip, err := readUTXOSetTip(utxoFile)
	if err != nil {
		return nil, err
	}

	hash, height := tip.hash, tip.height

	// At shadow every record takes a lane position from one grant, handed out by
	// height (see lanes.go). This runs before anything is cleared, so a refusal
	// leaves the earlier import's records as they were.
	var lanes *seededLanes

	if appSettings.UtxoStore.LaneMigration.Stamps() {
		// skipStore writes nothing, and at shadow the import would then be recorded as done and
		// its rows written for records that were never stored.
		if err = refuseSkipStoreAtShadow(); err != nil {
			return nil, err
		}

		if lanes, err = prepareSeedLanes(ctx, logger, appSettings, blockchainStore, utxoStore, utxoFile, hash); err != nil {
			return nil, err
		}
	}

	channelSize, _ := gocore.Config().GetInt("channelSize", 1000)
	workerCount, multiRecordWorkerCount := seedWorkerCounts(externalStoreConcurrency)

	opts := importOptions{
		workerCount:            workerCount,
		multiRecordWorkerCount: multiRecordWorkerCount,
		channelSize:            channelSize,
		utxoBatchSize:          appSettings.UtxoStore.UtxoBatchSize,
		skipStore:              gocore.Config().GetBool("skipStore", false),
		coinbaseTxs:            coinbaseTxs,
		lanes:                  lanes,
		expectedSHA256:         expectedSHA256,
		tip:                    tip,
	}

	// A re-import invalidates everything the previous import left vouching for
	// the UTXO store, which is two records, not one.
	//
	// The tip record is the obvious one. lastProcessed.dat is the other, and it
	// lives in the BLOCK store, so it survives the UTXO-store wipe that this
	// command's own fsync warning recommends after a host crash. Leaving it in
	// place meant a -force that crashed partway through importUTXOSet left the
	// marker behind; a plain re-run then saw marker plus checkpoint, skipped the
	// import via checkSkipUTXOImport and exited 0 over a half-written UTXO
	// store. Clearing it makes that re-run fail loudly with "BlockAssembler
	// state already exists ... use -force" instead.
	if err = blockStore.Del(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename(importedTipFilename), bloboptions.WithNoHashPrefix()); err != nil && !errors.Is(err, errors.ErrNotFound) {
		return nil, errors.NewStorageError("failed to clear the previous import's tip record", err)
	}

	if err = blockStore.Del(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename("lastProcessed"), bloboptions.WithNoHashPrefix()); err != nil && !errors.Is(err, errors.ErrNotFound) {
		return nil, errors.NewStorageError("failed to clear lastProcessed.dat before re-import", err)
	}

	// Only now can the import change the records the old rows describe, so a run that stops in
	// preparation or marker deletion leaves the seed's lane completion records unchanged.
	if lanes != nil {
		if err = setSeededRowsWritten(ctx, blockchainStore, hash, false); err != nil {
			return nil, err
		}

		if err = setSeedImported(ctx, blockchainStore, hash, false); err != nil {
			return nil, err
		}
	} else if err = forgetSeededRows(ctx, blockchainStore, hash); err != nil {
		// An import at off makes records without positions, so a shadow seed of this snapshot
		// recorded as done is done no longer.
		return nil, err
	}

	// A compressed set is checked only as it is imported, so until the import
	// finishes, the UTXO store may hold records from a damaged piece. This record
	// makes a plain re-run refuse until the operator wipes the store and uses -force.
	compressed := isCompressedUTXOSet(utxoFile)
	recordExisted := false

	if compressed {
		// A -force re-run keeps a record an earlier failed import left: that
		// import's records are still in the store unless the operator wiped it.
		if recordExisted, err = blockStore.Exists(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename(incompleteImportFilename), bloboptions.WithNoHashPrefix()); err != nil {
			return nil, errors.NewStorageError("failed to read the record of an import in progress", err)
		}

		if err = blockStore.Set(ctx, nil, fileformat.FileTypeDat, []byte(utxoFile+"\n"), bloboptions.WithFilename(incompleteImportFilename), bloboptions.WithNoHashPrefix(), bloboptions.WithAllowOverwrite(true)); err != nil {
			return nil, errors.NewStorageError("failed to record that an import of %s has started", utxoFile, err)
		}
	}

	var recordsSent atomic.Bool

	opts.recordsSent = &recordsSent

	if err = runUTXOImport(ctx, logger, utxoStore, utxoFile, opts); err != nil {
		// A failure before any record reached the store (the set changed, a
		// frame's window is too large, the options are out of range) left the
		// store as it was, so this run's record would demand a needless wipe.
		if compressed && !recordExisted && !recordsSent.Load() {
			// A Ctrl-C in the first seconds is the likeliest such failure, so the
			// delete must not depend on ctx.
			if delErr := blockStore.Del(context.WithoutCancel(ctx), nil, fileformat.FileTypeDat, bloboptions.WithFilename(incompleteImportFilename), bloboptions.WithNoHashPrefix()); delErr != nil && !errors.Is(delErr, errors.ErrNotFound) {
				logger.Warnf("the import stored nothing, but clearing %s.dat failed, so a plain re-run will ask for a wipe: %v", incompleteImportFilename, delErr)
			}
		}

		return nil, err
	}

	// Every pass has now read the whole set and, when there is a sidecar, checked
	// its checksum, so the record goes before anything else can fail.
	// lastProcessed.dat comes later, so a failure in between leaves neither. On a
	// fresh seed a plain re-run then imports the same set again; over an existing
	// BlockAssembler checkpoint it is refused and needs -force, as before.
	if err = blockStore.Del(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename(incompleteImportFilename), bloboptions.WithNoHashPrefix()); err != nil && !errors.Is(err, errors.ErrNotFound) {
		return nil, errors.NewStorageError("failed to clear the record of an import in progress", err)
	}

	// The rows written later, and any run that writes them without importing, rest on this
	// import having given every record its position.
	if lanes != nil {
		if err = setSeedImported(ctx, blockchainStore, hash, true); err != nil {
			return nil, err
		}
	}

	if syncPath != "" {
		logger.Infof("Syncing the external store filesystem at %s so it is durable before marking the seed complete", syncPath)

		if err = syncExternalStore(syncPath); err != nil {
			return nil, errors.NewStorageError("failed to sync external store filesystem", err)
		}
	}

	heightStr := fmt.Sprintf("%d\n", height)

	// lastProcessed.dat may already exist (a -force re-import over an earlier
	// seed), so the write must be allowed to replace it: failing here would
	// discard hours of import.
	if err = blockStore.Set(ctx, nil, fileformat.FileTypeDat, []byte(heightStr), bloboptions.WithFilename("lastProcessed"), bloboptions.WithNoHashPrefix(), bloboptions.WithAllowOverwrite(true)); err != nil {
		return nil, errors.NewStorageError("failed to write height of %d to lastProcessed.dat", height, err)
	}

	// The marker only records a height. This record carries the tip hash too,
	// which is what -recover-checkpoint needs to tell two snapshots with the same
	// tip height apart. Without it that recovery is unavailable (the operator
	// re-runs with -force), so a failed write is not fatal to a finished import.
	tipRecord := fmt.Sprintf("%d %s\n", height, hash.String())
	if err = blockStore.Set(ctx, nil, fileformat.FileTypeDat, []byte(tipRecord), bloboptions.WithFilename(importedTipFilename), bloboptions.WithNoHashPrefix(), bloboptions.WithAllowOverwrite(true)); err != nil {
		logger.Warnf("could not record the imported tip hash, so -recover-checkpoint, and at shadow the plain re-run that finishes this seed's rows, will refuse; if no node runs on these stores before then, re-run with -force over them, which reuses this seed's lane grant and reads the file again, and otherwise wipe them and seed again: %v", err)
	}

	return &utxoSetTip{hash: hash, height: height, lanes: lanes}, nil
}

// readUTXOSetTip reads only the preamble of a .utxo-set file, not the records
// after it, and returns the tip it is complete at.
func readUTXOSetTip(utxoFile string) (*utxoSetTip, error) {
	s, hash, height, err := openUTXOSetFile(utxoFile, false)
	if err != nil {
		return nil, err
	}

	if err = s.Close(); err != nil {
		return nil, errors.NewStorageError("failed to close %s", utxoFile, err)
	}

	return &utxoSetTip{hash: hash, height: height}, nil
}

// importedTipFilename names the block-store record of the exact tip (height
// and hash) the last completed UTXO import was for. lastProcessed.dat cannot
// carry it: that file is shared with the UTXO persister, which parses it as a
// bare height.
const importedTipFilename = "seederImportedTip"

// incompleteImportFilename names the block-store record that a compressed
// import has started and not yet finished verifying.
const incompleteImportFilename = "seederImportIncomplete"

// refuseAfterIncompleteImport fails when a compressed import stopped part-way:
// the records it stored may come from a damaged piece, and an import keeps a
// record that already exists. -force skips this check, since its own help says
// to use it after wiping the UTXO store.
func refuseAfterIncompleteImport(ctx context.Context, blockStore blob.Store) error {
	b, err := blockStore.Get(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename(incompleteImportFilename), bloboptions.WithNoHashPrefix())
	if err != nil {
		if errors.Is(err, errors.ErrNotFound) {
			return nil
		}

		return errors.NewStorageError("failed to read the record of an import in progress", err)
	}

	return errors.NewProcessingError("a previous import of the compressed UTXO set %s stopped before the whole set was read and checked (%s.dat in the block store). Records it stored may come from a damaged piece, and a re-run keeps a record that already exists: wipe the UTXO store, then re-run with -force", strings.TrimSpace(string(b)), incompleteImportFilename)
}

// recoverableTip reports whether the block store records a completed import of
// utxoFile's own snapshot with the BlockAssembler checkpoint missing, which is
// the state a failure to write the checkpoint leaves behind, and returns the
// tip it checked (nil when not recoverable), so the caller records exactly that
// tip. Both lastProcessed.dat and the tip record must name utxoFile's preamble
// height, and the tip record must name its tip hash: the marker lives at a fixed
// path, so its existence proves only that some import finished, and a height
// alone does not tell two snapshots with the same tip height (reorg siblings)
// apart.
//
// None of this is evidence about the UTXO store itself, which is a different
// store from the block store: recreating the UTXO store leaves every record
// here intact. That is why this is only reached via -recover-checkpoint, never
// -force. A mismatch or an unparsable record is not recoverable.
func recoverableTip(ctx context.Context, logger ulogger.Logger, blockStore blob.Store, blockchainStore blockchain.Store, utxoFile string) (*utxoSetTip, error) {
	b, err := blockStore.Get(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename("lastProcessed"), bloboptions.WithNoHashPrefix())
	if err != nil {
		if errors.Is(err, errors.ErrNotFound) {
			return nil, nil
		}

		return nil, errors.NewStorageError("failed to read lastProcessed.dat", err)
	}

	markerHeight, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 32)
	if err != nil {
		logger.Warnf("lastProcessed.dat does not hold a height (%q), so it proves nothing about %s: %v", strings.TrimSpace(string(b)), utxoFile, err)

		return nil, nil
	}

	tip, err := readUTXOSetTip(utxoFile)
	if err != nil {
		return nil, err
	}

	if uint64(tip.height) != markerHeight {
		logger.Warnf("lastProcessed.dat records height %d but %s is for height %d; it is not the import of this snapshot", markerHeight, utxoFile, tip.height)

		return nil, nil
	}

	matches, err := importedTipMatches(ctx, logger, blockStore, tip, utxoFile)
	if err != nil || !matches {
		return nil, err
	}

	stateExists, err := blockAssemblerStateExists(ctx, blockchainStore)
	if err != nil {
		return nil, errors.NewStorageError("failed to check BlockAssembler state", err)
	}

	if stateExists {
		return nil, nil
	}

	return tip, nil
}

// importedTipMatches reports whether the tip record names exactly tip's height
// and hash. A missing or unparsable record means the hash cannot be verified.
func importedTipMatches(ctx context.Context, logger ulogger.Logger, blockStore blob.Store, tip *utxoSetTip, utxoFile string) (bool, error) {
	b, err := blockStore.Get(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename(importedTipFilename), bloboptions.WithNoHashPrefix())
	if err != nil {
		if errors.Is(err, errors.ErrNotFound) {
			logger.Warnf("no imported-tip record in the block store, so the tip hash of %s cannot be verified; use -force to re-import", utxoFile)

			return false, nil
		}

		return false, errors.NewStorageError("failed to read the imported-tip record", err)
	}

	fields := strings.Fields(string(b))
	if len(fields) != 2 {
		logger.Warnf("imported-tip record is unparsable (%q), so the tip hash of %s cannot be verified; use -force to re-import", strings.TrimSpace(string(b)), utxoFile)

		return false, nil
	}

	height, err := strconv.ParseUint(fields[0], 10, 32)
	if err != nil {
		logger.Warnf("imported-tip record has an unparsable height (%q); use -force to re-import: %v", fields[0], err)

		return false, nil
	}

	if uint64(tip.height) != height || fields[1] != tip.hash.String() {
		logger.Warnf("the last completed import was for tip %s at height %d, not %s at height %d; it is not the import of this snapshot", fields[1], height, tip.hash.String(), tip.height)

		return false, nil
	}

	return true, nil
}

// checkSkipUTXOImport decides, for a non-forced run, whether the UTXO import
// should be skipped because an earlier run already completed it.
//
//   - No lastProcessed.dat: a fresh seed. If a BlockAssembler checkpoint already
//     exists the UTXO store is owned by a running assembler and overwriting it
//     would corrupt live state, so refuse.
//   - lastProcessed.dat and a checkpoint: the prior run completed. Skip.
//   - lastProcessed.dat but no checkpoint: an earlier run imported the full UTXO
//     set but failed before the checkpoint was written (e.g. the header pass
//     rejected a truncated headers file). Skipping would report success on a
//     half-seeded store, so refuse. The message steers to -force (always
//     correct) and names -recover-checkpoint as the opt-in cheap path.
func checkSkipUTXOImport(ctx context.Context, blockStore blob.Store, blockchainStore blockchain.Store) (bool, error) {
	exists, err := blockStore.Exists(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename("lastProcessed"), bloboptions.WithNoHashPrefix())
	if err != nil {
		return false, errors.NewStorageError("failed to check if lastProcessed.dat exists", err)
	}

	stateExists, err := blockAssemblerStateExists(ctx, blockchainStore)
	if err != nil {
		return false, errors.NewStorageError("failed to check BlockAssembler state", err)
	}

	if !exists {
		if stateExists {
			return false, errors.NewProcessingError("BlockAssembler state already exists in the blockchain store — refusing to seed UTXOs over a store already owned by a block assembler; use -force to override")
		}

		return false, nil
	}

	if !stateExists {
		return false, errors.NewProcessingError("lastProcessed.dat exists but no BlockAssembler checkpoint was found in the blockchain store — either a previous run imported the UTXO set but failed before the checkpoint was written, or the UTXO store was wiped or recreated since. Re-run with -force to re-import the UTXO set; that is the right choice if you wiped the UTXO store or are unsure. Only if you are certain the UTXO store still holds the completed import of this same snapshot, re-run with -recover-checkpoint to write the checkpoint without importing; it writes a checkpoint over whatever the UTXO store holds and checks nothing in it. If the failed run was on a truncated headers file, replace the headers file with a complete one first, since both flags re-read it")
	}

	return true, nil
}

// maxWorkerCount caps each pass's worker goroutines. Far above any useful
// value (16384 was the measured knee), it only catches a mistyped setting that
// would spawn millions of goroutines whose stacks the GC scans every cycle.
const maxWorkerCount = 1 << 20

// importOptions configures importUTXOSet.
type importOptions struct {
	workerCount            int // workers for the single-record pass
	multiRecordWorkerCount int // workers for the multi-record pass
	channelSize            int
	utxoBatchSize          int // store outputs-per-record limit; <= 0 imports in one pass
	skipStore              bool
	coinbaseTxs            map[chainhash.Hash]*bt.Tx
	expectedSHA256         string      // hex SHA-256 of the uncompressed set; "" skips the check
	tip                    *utxoSetTip // the tip the seed records; each pass must read the same one
	// recordsSent, when set, becomes true once any pass hands a record to its
	// workers, which may store it, so the caller can tell a failure that left
	// the store untouched.
	recordsSent *atomic.Bool
	// lanes, set at utxostore_laneMigration shadow, gives each record its lane position.
	lanes *seededLanes
}

// seedFrame is one record's raw frame and the lane position it takes, lane.None at off.
type seedFrame struct {
	frame    []byte
	position uint64
}

// importUTXOSet imports every record of the .utxo-set file at utxoFile into
// store, returning once all are stored or the first error occurred.
//
// Txs that span multiple store records take a much slower create path (lock
// record, external blob, several round trips each). Sharing one worker pool
// with them lets the pool fill up with slow multi-record creates and starves
// the fast path, so the file is read in two concurrent, independent passes:
// one creating only single-record txs, one only multi-record txs. Each pass has
// its own reader, channel and workers, so neither can block the other, and the
// import takes as long as the slower pass. Both run in one errgroup: the first
// error in either cancels both, and the seed is then re-run from the start.
//
// With opts.expectedSHA256 set, every pass hashes every byte it reads and
// fails after its last record when the hash does not match. Each pass opens
// the files itself, so each must prove it read the bytes the sidecar names.
func importUTXOSet(ctx context.Context, logger ulogger.Logger, store utxo.Store, utxoFile string, opts importOptions) error {
	if err := checkWorkerCounts(opts.workerCount, opts.multiRecordWorkerCount); err != nil {
		return err
	}

	// A named pipe delivers each byte to one reader only, so two passes would
	// split the stream between them and each would parse the other's gaps as
	// records. Refuse it before reading anything.
	if opts.utxoBatchSize > 0 {
		if info, err := os.Stat(utxoFile); err == nil && info.Mode()&os.ModeNamedPipe != 0 {
			return errors.NewConfigurationError("%s is a named pipe, but utxostore_utxoBatchSize %d makes the import read it in two concurrent passes; a pipe needs a single pass (utxostore_utxoBatchSize 0, on a store that accepts it) or the file unpacked to disk", utxoFile, opts.utxoBatchSize)
		}
	}

	recordsSent := opts.recordsSent
	if recordsSent == nil {
		recordsSent = new(atomic.Bool)
	}

	g, gCtx := errgroup.WithContext(ctx)

	verify := opts.expectedSHA256 != ""
	compressed := isCompressedUTXOSet(utxoFile)

	startPass := func(name string, workerCount int, accept func(maxIndex uint32) bool) {
		g.Go(func() error {
			s, hash, height, err := openUTXOSetFile(utxoFile, verify)
			if err != nil {
				return err
			}

			defer func() {
				_ = s.Close()
			}()

			// The markers and the checkpoint record opts.tip, read in an earlier
			// opening, so the bytes this pass imports and verifies must be for it.
			if opts.tip != nil && (hash != opts.tip.hash || height != opts.tip.height) {
				return errors.NewProcessingError("the UTXO set %s changed while the seed was reading it: the %s pass read tip %s at height %d, the seed started with %s at height %d", utxoFile, name, hash.String(), height, opts.tip.hash.String(), opts.tip.height)
			}

			logger.Infof("[%s pass] starting %d workers, channel size %d", name, workerCount, opts.channelSize)

			frameCh := make(chan seedFrame, opts.channelSize)

			pg, pCtx := errgroup.WithContext(gCtx)

			for i := 0; i < workerCount; i++ {
				workerID := i

				pg.Go(func() error {
					return worker(pCtx, logger, store, workerID, frameCh, opts.coinbaseTxs, opts.skipStore)
				})
			}

			// Each pass reads every record, so each hands out positions on its own.
			var positions *seedPositioner
			if opts.lanes != nil {
				positions = opts.lanes.positioner()
			}

			// A worker may store the first record this pass sends, so mark it as
			// sent before the send. One reader runs per pass, so marked needs no lock.
			marked := false
			send := func(maxIndex uint32) bool {
				if accept != nil && !accept(maxIndex) {
					return false
				}

				if !marked {
					recordsSent.Store(true)
					marked = true
				}

				return true
			}

			pg.Go(func() error {
				err := readUTXOFrames(pCtx, logger, s.footerSource(), s.reader, frameCh, name, send, positions)

				// s.decoder.err is written by a read-ahead goroutine. A nil err means the
				// reader saw the end of the stream, which reached it after that write,
				// so reading it here is safe; it is not read when err is not nil.
				if err == nil && s.decoder != nil && s.decoder.err != io.EOF {
					err = errors.NewProcessingError("compressed UTXO set did not reach a clean decoder EOF", s.decoder.err)
				}

				if err == nil && verify {
					if err = s.verify(opts.expectedSHA256, utxoFile); err == nil {
						logger.Infof("[%s pass] checksum verified for %s", name, utxoFile)
					}
				}

				// A plain set's read that failed on its own, not because another
				// part of the import stopped it, may have handed bad records to the
				// workers. A compressed set gets this advice below, once any pass
				// has sent a record.
				if err != nil && pCtx.Err() == nil && !compressed {
					return errors.NewProcessingError("reading the UTXO set %s failed part-way. Records read before the failure may already be in the UTXO store, and a re-run keeps a record that already exists, so wipe the UTXO store before seeding again", utxoFile, err)
				}

				return err
			})

			return pg.Wait()
		})
	}

	if opts.utxoBatchSize > 0 {
		startPass("single-record", opts.workerCount, func(maxIndex uint32) bool {
			return !spansMultipleRecords(maxIndex, opts.utxoBatchSize)
		})
		startPass("multi-record", opts.multiRecordWorkerCount, func(maxIndex uint32) bool {
			return spansMultipleRecords(maxIndex, opts.utxoBatchSize)
		})
	} else {
		startPass("all", opts.workerCount, nil)
	}

	err := g.Wait()
	if err != nil {
		err = errors.NewProcessingError("error in worker", err)
	} else if ctxErr := ctx.Err(); ctxErr != nil {
		// Workers stop on cancellation without an error, possibly after the
		// readers finished cleanly, so buffered records may have been dropped.
		err = errors.NewProcessingError("UTXO import cancelled", ctxErr)
	}

	// zstd checks a frame's checksum only at the frame's end, so until every
	// pass has read and hashed the whole set, any record already stored may
	// have come from a damaged piece, whatever stopped the import. A failure
	// before any record reached the store left it as it was.
	if err != nil && compressed && recordsSent.Load() {
		return errors.NewProcessingError("the import of the compressed UTXO set %s stopped before the whole set was read and checked. Records stored so far may come from a damaged piece, and a re-run keeps a record that already exists, so wipe the UTXO store, then re-run with -force", utxoFile, err)
	}

	if err != nil {
		return err
	}

	logger.Infof("All workers finished successfully")

	return nil
}

// openUTXOSetFile opens a UTXO set (plain or compressed, see findUTXOSet),
// validates its header and returns a stream positioned at the first record,
// plus the block hash and height the set is complete at. With hashIt the
// stream hashes everything it reads, the header included. Only the start of a
// compressed set is decompressed.
func openUTXOSetFile(utxoFile string, hashIt bool) (*utxoSetStream, chainhash.Hash, uint32, error) {
	var (
		hash   chainhash.Hash
		height uint32
	)

	s, err := openUTXOSetStream(utxoFile, hashIt)
	if err != nil {
		return nil, hash, 0, err
	}

	fail := func(err error) (*utxoSetStream, chainhash.Hash, uint32, error) {
		_ = s.Close()
		return nil, hash, 0, err
	}

	hash, height, err = readUTXOSetHeader(s.reader)
	if err != nil {
		return fail(err)
	}

	return s, hash, height, nil
}

// readUTXOSetHeader reads the file header, tip hash, tip height and previous block hash from the
// start of a UTXO set, and returns the tip's hash and height, leaving reader at the first record.
func readUTXOSetHeader(reader io.Reader) (chainhash.Hash, uint32, error) {
	var hash chainhash.Hash

	header, err := fileformat.ReadHeader(reader)
	if err != nil {
		return hash, 0, errors.NewProcessingError(errMsgFailedToReadUTXO, err)
	}

	if header.FileType() != fileformat.FileTypeUtxoSet {
		return hash, 0, errors.NewProcessingError("invalid file type: %s", header.FileType())
	}

	// block hash (32) + height (4) + previous block hash (32)
	var preamble [68]byte
	if _, err = io.ReadFull(reader, preamble[:]); err != nil {
		return hash, 0, errors.NewProcessingError(errMsgFailedToReadUTXO, err)
	}

	copy(hash[:], preamble[:32])

	return hash, binary.LittleEndian.Uint32(preamble[32:36]), nil
}

// syncExternalStore is syncFilesystem, held in a variable so a test can make the
// final sync fail after a good import.
var syncExternalStore = syncFilesystem

// runUTXOImport is importUTXOSet, held in a variable so a test can make the
// import fail with or without storing records.
var runUTXOImport = importUTXOSet

// resumeUnsafeAfterHostCrash reports whether utxoStoreURL has a file:// external
// store with fsyncMode=none. Such a store can keep a zero-length or partial
// blob across a host crash, and a re-run treats it as already written.
func resumeUnsafeAfterHostCrash(utxoStoreURL *url.URL) bool {
	externalURL, err := url.Parse(utxoStoreURL.Query().Get("externalStore"))
	if err != nil || externalURL.Scheme != "file" {
		return false
	}

	return strings.ToLower(externalURL.Query().Get("fsyncMode")) == "none"
}

// seedingExternalStoreURL returns utxoStoreURL with its external blob store
// switched to fsyncMode when that store is a file store whose fsyncMode the
// operator has not set; any other URL is returned unchanged. syncPath is the
// external store's directory when its effective fsync mode is weaker than
// "full" (the caller must sync that filesystem before declaring the seed
// done), and "" otherwise. The input URL is never mutated.
func seedingExternalStoreURL(utxoStoreURL *url.URL, fsyncMode string) (*url.URL, string, error) {
	// Case-insensitive, like the file blob store's own parseFsyncMode.
	fsyncMode = strings.ToLower(fsyncMode)

	switch fsyncMode {
	case "", "full", "data", "none":
	default:
		return nil, "", errors.NewConfigurationError("invalid seeder_externalStoreFsyncMode %q (must be full|data|none)", fsyncMode)
	}

	out := *utxoStoreURL

	q := out.Query()

	raw := q.Get("externalStore")
	if raw == "" {
		return &out, "", nil
	}

	externalURL, err := url.Parse(raw)
	if err != nil {
		// raw is a whole blob store URL and can carry a working credential, and
		// url.Parse's error quotes it, so neither goes into the message.
		return nil, "", errors.NewConfigurationError("invalid externalStore URL", urlutil.ParseErrorReason(err))
	}

	if externalURL.Scheme != "file" {
		return &out, "", nil
	}

	eq := externalURL.Query()

	if eq.Get("fsyncMode") == "" && fsyncMode != "" && fsyncMode != "full" {
		eq.Set("fsyncMode", fsyncMode)
		externalURL.RawQuery = eq.Encode()
		q.Set("externalStore", externalURL.String())
		out.RawQuery = q.Encode()
	}

	if effective := strings.ToLower(externalURL.Query().Get("fsyncMode")); effective == "" || effective == "full" {
		return &out, "", nil
	}

	// Resolve the directory the same way the file blob store does.
	if externalURL.Host == "." {
		return &out, strings.TrimPrefix(externalURL.Path, "/"), nil
	}

	return &out, externalURL.Path, nil
}

// readUTXOFrames cuts the UTXOWrapper records from reader (backed by f) into
// raw frames (utxopersister.ReadUTXOWrapperFrame) and sends them to frameCh
// until the record stream is exhausted, then closes the channel. Decoding is
// left to the workers: with a single reader decoding every record, the reader
// was the import's ceiling.
//
// The EOF detection (errors.Is(err, io.EOF)) cannot tell a clean
// end-of-records boundary apart from a file truncated mid-record: both surface
// as an error whose message contains "EOF" (a real truncation trips
// io.ErrUnexpectedEOF, whose message "unexpected EOF" contains "EOF" as a
// substring), so errors.Is treats them identically via this package's
// substring-matching Is fallback. To make truncation detection exact, every
// snapshot file carries a trailing 16-byte footer recording the
// txCount/utxoCount it was written with; once the read loop ends for any
// reason, that footer is compared against what was actually read, and a
// mismatch is reported as an error instead of silently treated as success.
// The footer is taken from the stream when the records end exactly at it
// (utxopersister.ErrRecordBoundary), so this reader can validate a pipe or a
// decompressed stream; otherwise it is read by seeking f (utxopersister.GetFooter).
// f is nil for a compressed set, whose file offsets are not the stream's. A
// stream that cannot seek and did not end at a footer is reported as truncated. Whether
// the seeder as a whole can take a pipe is decided in importUTXOSet, which
// refuses one when the import would need two passes.
//
// Only frames for which accept returns true (all, when accept is nil) are
// sent; accept gets the record's highest output index. Every record is still
// read and counted, so each pass validates the whole file against the footer.
// pass names the pass in log lines.
func readUTXOFrames(ctx context.Context, logger ulogger.Logger, f io.Reader, reader *bufio.Reader, frameCh chan<- seedFrame,
	pass string, accept func(maxIndex uint32) bool, positions *seedPositioner) error {
	defer close(frameCh)

	var (
		txProcessed    uint64
		utxosProcessed uint64
		txsSent        uint64
		scratch        []byte
		footerBytes    []byte
		endErr         error
	)

	for {
		if err := ctx.Err(); err != nil {
			logger.Infof("Context cancelled, stopping reading UTXOWrapper")
			return err
		}

		// Read into a reused buffer; only records this pass sends get their own
		// exactly-sized copy, so skipped records cost no allocation.
		frame, maxIndex, err := utxopersister.ReadUTXOWrapperFrame(reader, scratch)
		if err != nil {
			// The records end where exactly the 16-byte footer remains, and the
			// reader hands those bytes back. Keeping them means a stream that
			// cannot seek, such as a pipe, is validated just like a file.
			var boundary *utxopersister.ErrRecordBoundary
			if errors.As(err, &boundary) {
				footerBytes = boundary.FooterBytes[:]
				break
			}

			if errors.Is(err, io.EOF) {
				endErr = err
				break
			}

			logger.Errorf("Failed to read UTXO: %v", err)

			return errors.NewProcessingError("failed to read UTXO", err)
		}

		scratch = frame

		if err = checkOutputIndex(maxIndex); err != nil {
			return errors.NewProcessingError("invalid UTXO record %d", txProcessed+1, err)
		}

		txProcessed++
		utxosProcessed += uint64(utxopersister.FrameUTXOCount(frame))

		// Every record takes its position here, sent or not, so both passes give each
		// record the same one.
		position := lane.None
		if positions != nil {
			if position, err = positions.next(frame); err != nil {
				return errors.NewProcessingError("lane position of UTXO record %d", txProcessed, err)
			}
		}

		if txProcessed%1_000_000 == 0 {
			logger.Infof("[%s pass] read %16s transactions with %16s utxos, %s sent to workers", pass, formatNumber(txProcessed), formatNumber(utxosProcessed), formatNumber(txsSent))
		}

		if accept != nil && !accept(maxIndex) {
			continue
		}

		select {
		case <-ctx.Done():
			logger.Infof("Context cancelled while sending UTXO to channel, stopping UTXO processing")
			return ctx.Err()

		case frameCh <- seedFrame{frame: bytes.Clone(frame), position: position}:
			txsSent++
		}
	}

	// The read loop above only knows the record stream ended - it cannot
	// distinguish a clean footer boundary from a truncated file (see the
	// doc comment above). Validate against the file's own footer counts so
	// a genuinely truncated snapshot is reported as an error rather than
	// silently accepted.
	var (
		expectedTxCount, expectedUTXOCount uint64
		footerErr                          error
	)

	switch {
	case footerBytes != nil:
		expectedTxCount, expectedUTXOCount, footerErr = utxopersister.DecodeFooter(footerBytes)
		if footerErr != nil {
			return errors.NewProcessingError("failed to read snapshot footer", footerErr)
		}
	case f == nil:
		// A compressed set has no file to seek; its footer is in the stream or nowhere.
		return errors.NewProcessingError(
			"snapshot file truncated: the records ended without a footer after %d transactions/%d UTXOs (%v)",
			txProcessed, utxosProcessed, endErr)
	default:
		expectedTxCount, expectedUTXOCount, footerErr = utxopersister.GetFooter(f)
		if footerErr != nil {
			// The stream did not end at a footer, and there is none to seek to,
			// as on a pipe. Either way the snapshot is incomplete, so say that
			// rather than surfacing the seek error.
			return errors.NewProcessingError(
				"snapshot file truncated: the records ended without a footer after %d transactions/%d UTXOs (%v), and the footer could not be read by seeking",
				txProcessed, utxosProcessed, endErr, footerErr)
		}
	}

	if expectedTxCount != txProcessed || expectedUTXOCount != utxosProcessed {
		return errors.NewProcessingError(
			"snapshot file truncated: expected %d transactions/%d UTXOs, processed %d/%d",
			expectedTxCount, expectedUTXOCount, txProcessed, utxosProcessed)
	}

	logger.Infof("[%s pass] FINISHED %16s transactions with %16s utxos, %s sent to workers", pass, formatNumber(txProcessed), formatNumber(utxosProcessed), formatNumber(txsSent))

	return nil
}

// checkOutputIndex rejects an output index from the (untrusted) snapshot file
// that no valid transaction can have. processUTXO sizes a tx's outputs by it,
// so an unchecked 0xFFFFFFFF would wrap to an empty slice and panic, and one
// just below would attempt a ~32 GiB allocation.
func checkOutputIndex(maxIndex uint32) error {
	if maxIndex > utxopersister.MaxOutputIndex {
		return errors.NewProcessingError("output index %d exceeds the maximum %d a valid transaction can have", maxIndex, utxopersister.MaxOutputIndex)
	}

	return nil
}

// spansMultipleRecords reports whether the UTXO store will split a tx whose
// highest unspent output index is maxIndex over more than one record. The
// split is by padded output count (highest unspent index + 1), matching
// PadUTXOsWithNil, not by the number of unspent outputs.
func spansMultipleRecords(maxIndex uint32, utxoBatchSize int) bool {
	return utxoBatchSize > 0 && int64(maxIndex) >= int64(utxoBatchSize)
}

// worker decodes the frames from the channel and stores them in the UTXO store.
func worker(ctx context.Context, logger ulogger.Logger, store utxo.Store,
	id int, frameCh <-chan seedFrame, coinbaseTxs map[chainhash.Hash]*bt.Tx, skipStore bool) error {
	// A plain receive rather than a select on ctx.Done(): with thousands of
	// workers, locking the shared Done channel on every item dominated CPU. The
	// reader closes frameCh when it finishes or ctx is cancelled, which wakes
	// idle workers. A worker that stops on cancellation drops the remaining
	// buffered records; importUTXOSet reports that as an error.
	for item := range frameCh {
		if ctx.Err() != nil {
			logger.Infof("Worker %d received stop signal: %v", id, ctx.Err())
			return nil
		}

		utxoWrapper, err := utxopersister.DecodeUTXOWrapperFrame(item.frame)
		if err != nil {
			logger.Errorf("Worker %d failed to decode UTXO: %v", id, err)
			return errors.NewProcessingError("failed to decode UTXO", err)
		}

		if err = processUTXO(ctx, store, utxoWrapper, coinbaseTxs, skipStore, item.position); err != nil {
			logger.Errorf("Worker %d failed to process UTXO: %v", id, err)
			return err
		}
	}

	return nil
}

// The two WithSetCoinbase options, built once instead of a closure per tx.
var (
	setCoinbaseTrue  = utxo.WithSetCoinbase(true)
	setCoinbaseFalse = utxo.WithSetCoinbase(false)
)

func setCoinbaseOption(coinbase bool) utxo.CreateOption {
	if coinbase {
		return setCoinbaseTrue
	}

	return setCoinbaseFalse
}

// processUTXO processes a single UTXOWrapper and stores it in the UTXO store.
// coinbaseTxs maps coinbase txid to the authoritative coinbase transaction
// recovered from the V2 utxo-headers file; it may be empty. skipStore builds the
// transaction but does not write it (a debugging knob, read once by the caller
// because gocore config lookups are too expensive to run per transaction).
// position is the record's lane position, lane.None at utxostore_laneMigration off.
func processUTXO(ctx context.Context, store utxo.Store, utxoWrapper *utxopersister.UTXOWrapper, coinbaseTxs map[chainhash.Hash]*bt.Tx, skipStore bool, position uint64) error {
	if utxoWrapper == nil {
		return nil
	}

	// Same layout as utxopersister.PadUTXOsWithNil (each unspent output at its
	// index, spent positions nil), but the outputs and their scripts come from
	// one array each instead of two allocations per output: at mainnet scale
	// these allocations drove GC to half the process.
	var maxIndex uint32
	for _, u := range utxoWrapper.UTXOs {
		maxIndex = max(maxIndex, u.Index)
	}

	// The reader already rejects such records; checked here too because this
	// function sizes the outputs from maxIndex and must be safe on its own.
	if err := checkOutputIndex(maxIndex); err != nil {
		return err
	}

	outputs := make([]bt.Output, len(utxoWrapper.UTXOs))
	scripts := make([]bscript.Script, len(utxoWrapper.UTXOs))
	tx := &bt.Tx{Outputs: make([]*bt.Output, int(maxIndex)+1)}

	for i, u := range utxoWrapper.UTXOs {
		scripts[i] = bscript.Script(u.Script)
		outputs[i] = bt.Output{Satoshis: u.Value, LockingScript: &scripts[i]}
		tx.Outputs[u.Index] = &outputs[i]
	}

	// A coinbase rebuilt from the UTXO set alone has no input (the coinbase
	// scriptSig is input data, not a UTXO) and hashes to the wrong txid. When the
	// real coinbase is available, restore its input so the stored transaction is
	// faithful and hashes back to the txid the block commits to.
	if utxoWrapper.Coinbase {
		restoreCoinbaseInput(tx, coinbaseTxs[utxoWrapper.TxID], &utxoWrapper.TxID)
	}

	if skipStore {
		return nil
	}

	opts := make([]utxo.CreateOption, 0, 5)
	opts = append(opts,
		utxo.WithCreateOnly(),
		utxo.WithTXID(&utxoWrapper.TxID),
		setCoinbaseOption(utxoWrapper.Coinbase),
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 0, BlockHeight: utxoWrapper.Height, SubtreeIdx: 0}),
	)

	// A record that exists already keeps the position it has: a re-run of the
	// same seed gives it the same one (lanes.go).
	if position != lane.None {
		opts = append(opts, utxo.WithLanePosition(position))
	}

	if _, _, err := store.SpendAndCreate(ctx, tx, utxoWrapper.Height, opts...); err != nil {
		if errors.Is(err, errors.ErrTxExists) {
			return checkExistingPosition(ctx, store, &utxoWrapper.TxID, position)
		}

		return err
	}

	return nil
}

// restoreCoinbaseInput copies the version, lock time and coinbase input from the
// authoritative coinbase transaction (recovered from a V2 utxo-headers file)
// onto the output-only transaction rebuilt from the UTXO set.
//
// It only does so when the result is byte-faithful to the real coinbase — every
// output still unspent and present — for two reasons:
//   - Once a transaction has inputs, the UTXO store derives each output's UTXO
//     hash from the transaction's own hash rather than the override txid; a
//     non-faithful reconstruction would persist UTXO hashes that no future spend
//     could ever match.
//   - Serialising a transaction that has input(s) and nil output holes panics.
//
// When the reconstruction is not faithful (a coinbase output was already spent),
// tx is left untouched, preserving the safe output-only representation.
func restoreCoinbaseInput(tx *bt.Tx, coinbaseTx *bt.Tx, txid *chainhash.Hash) {
	if coinbaseTx == nil || len(coinbaseTx.Inputs) == 0 {
		return
	}

	// A faithful reconstruction has exactly the coinbase's outputs, all present.
	// A differing count means a trailing output was spent; a nil hole means an
	// earlier output was spent.
	if len(tx.Outputs) != len(coinbaseTx.Outputs) {
		return
	}

	for _, o := range tx.Outputs {
		if o == nil {
			return
		}
	}

	origVersion, origLockTime, origInputs := tx.Version, tx.LockTime, tx.Inputs

	tx.Version = coinbaseTx.Version
	tx.LockTime = coinbaseTx.LockTime
	tx.Inputs = coinbaseTx.Inputs

	// Confirm the outputs also match (values and scripts), so the stored tx truly
	// hashes to the coinbase txid. Otherwise revert to the output-only form.
	if !tx.TxIDChainHash().IsEqual(txid) {
		tx.Version, tx.LockTime, tx.Inputs = origVersion, origLockTime, origInputs
	}
}

// truncationHint returns the parenthetical to splice into a record-count
// mismatch message. Reading fewer records than the tip height promises means
// the file was almost certainly cut short; reading more cannot be truncation,
// and saying so would send the operator after the wrong fault.
func truncationHint(recordsRead, expected uint64) string {
	if recordsRead < expected {
		return " (likely truncated)"
	}

	return ""
}

// loadCoinbaseTxs reads the V2 utxo-headers file and returns a map from coinbase
// txid to the coinbase transaction. Legacy V1 files carry no coinbase
// transactions and yield an empty map, as does an absent file: coinbase input
// restoration is best-effort and never blocks the UTXO import.
//
// On a read or record-count error after the header was validated, the returned
// map still holds every coinbase read before the failure; callers should keep
// it. It is nil only when the file could not be opened or its header failed
// validation.
func loadCoinbaseTxs(logger ulogger.Logger, headersFile string) (map[chainhash.Hash]*bt.Tx, error) {
	coinbaseTxs := make(map[chainhash.Hash]*bt.Tx)

	if headersFile == "" {
		return coinbaseTxs, nil
	}

	f, err := os.Open(headersFile)
	if err != nil {
		if os.IsNotExist(err) {
			logger.Infof("[loadCoinbaseTxs] headers file %s not present; coinbase inputs will not be restored", headersFile)
			return coinbaseTxs, nil
		}

		return nil, errors.NewStorageError("failed to open headers file", err)
	}

	defer func() {
		_ = f.Close()
	}()

	reader := bufio.NewReader(f)

	header, err := fileformat.ReadHeader(reader)
	if err != nil {
		return nil, errors.NewProcessingError(errMsgFailedToReadUTXO, err)
	}

	if header.FileType() != fileformat.FileTypeUtxoHeaders {
		return nil, errors.NewProcessingError("invalid file type: %s", header.FileType())
	}

	if header.IsUtxoHeadersV1() {
		logger.Infof("[loadCoinbaseTxs] V1 utxo-headers carry no coinbase transactions; coinbase inputs will not be restored")
		return coinbaseTxs, nil
	}

	// The preamble is the tip hash (32 bytes) and tip height (4 bytes) that
	// precede the per-block BlockIndex entries. The tip height is also the only
	// ground truth to validate the record count against: see processHeaders.
	var preamble [36]byte
	if _, err = io.ReadFull(reader, preamble[:]); err != nil {
		return nil, errors.NewProcessingError(errMsgFailedToReadUTXO, err)
	}

	tipHeight := binary.LittleEndian.Uint32(preamble[32:])

	var recordsRead uint64

	for {
		var blockIndex *utxopersister.BlockIndex

		blockIndex, err = utxopersister.NewUTXOHeaderFromReader(reader, false)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}

			return coinbaseTxs, errors.NewProcessingError("failed to read UTXO header", err)
		}

		recordsRead++

		if blockIndex.CoinbaseTx != nil {
			coinbaseTxs[*blockIndex.CoinbaseTx.TxIDChainHash()] = blockIndex.CoinbaseTx
		}
	}

	// This loop stores nothing, so unlike processHeaders there is no "already
	// persisted" warning to give - but the path still belongs in the message.
	if expected := uint64(tipHeight) + 1; recordsRead != expected {
		return coinbaseTxs, errors.NewProcessingError(
			"utxo-headers file %s record count mismatch%s: expected %d records (heights 0..%d), read %d",
			headersFile, truncationHint(recordsRead, expected), expected, tipHeight, recordsRead)
	}

	return coinbaseTxs, nil
}

// openBlockchainStore is newBlockchainStore; a var so a test can wrap the store Seeder uses.
var openBlockchainStore = newBlockchainStore

// newBlockchainStore opens the blockchain store in bulk-import (seeder) mode.
// A single shared handle is used for header import, the BlockAssembler-state
// pre-flight check and the final state write.
func newBlockchainStore(logger ulogger.Logger, appSettings *settings.Settings) (blockchain.Store, error) {
	blockchainStoreURL := appSettings.BlockChain.StoreURL
	if blockchainStoreURL == nil {
		return nil, errors.NewConfigurationError("blockchain store URL not found in config")
	}

	q := blockchainStoreURL.Query()
	q.Set("seeder", "true")
	blockchainStoreURL.RawQuery = q.Encode()

	return blockchain.NewStore(logger, blockchainStoreURL, appSettings)
}

// blockAssemblerStateExists reports whether a BlockAssembler checkpoint is
// already persisted in the blockchain store. A missing checkpoint is the normal
// state of an unseeded node and is not treated as an error. A read that runs out of time is an
// error, never "no state": the seed stops rather than import over a checkpoint it could not read.
func blockAssemblerStateExists(ctx context.Context, store blockchain.Store) (bool, error) {
	var data []byte

	err := withDBTimeout(ctx, func(ctx context.Context) error {
		var getErr error

		data, getErr = store.GetState(ctx, blockassembly.StateKey)

		return getErr
	})
	if err != nil {
		if isNoState(err) {
			return false, nil
		}

		return false, err
	}

	return len(data) > 0, nil
}

// checkpointAbove reports whether a BlockAssembler checkpoint is persisted above height, and its
// height.
func checkpointAbove(ctx context.Context, store blockchain.Store, height uint32) (bool, uint32, error) {
	var data []byte

	err := withDBTimeout(ctx, func(ctx context.Context) error {
		var getErr error

		data, getErr = store.GetState(ctx, blockassembly.StateKey)

		return getErr
	})
	if err != nil {
		if isNoState(err) {
			return false, 0, nil
		}

		return false, 0, err
	}

	if len(data) == 0 {
		return false, 0, nil
	}

	_, at, err := blockassembly.DecodeState(data)
	if err != nil {
		return false, 0, err
	}

	return at > height, at, nil
}

// isNoState reports whether a GetState error means the key holds nothing.
func isNoState(err error) bool {
	return errors.Is(err, errors.ErrNotFound) || strings.Contains(err.Error(), sql.ErrNoRows.Error())
}

// writeBlockAssemblerState persists the BlockAssembler checkpoint at the given
// utxo-set tip, so block assembly can resume on top of the seeded chain. The
// tip's block header is looked up from the blockchain store; if it is absent the
// seed is inconsistent and we refuse to write, rather than let block assembly
// adopt a header the node has no record of.
func writeBlockAssemblerState(ctx context.Context, logger ulogger.Logger, store blockchain.Store, tip *utxoSetTip) error {
	var header *model.BlockHeader

	err := withDBTimeout(ctx, func(ctx context.Context) error {
		var getErr error

		header, _, getErr = store.GetBlockHeader(ctx, &tip.hash)

		return getErr
	})
	if err != nil {
		return errors.NewProcessingError("cannot set BlockAssembler state: header for utxo-set tip %s (height %d) not found in blockchain store", tip.hash.String(), tip.height, err)
	}

	err = withDBTimeout(ctx, func(ctx context.Context) error {
		return store.SetState(ctx, blockassembly.StateKey, blockassembly.EncodeState(header, tip.height))
	})
	if err != nil {
		return errors.NewStorageError("failed to set BlockAssembler state", err)
	}

	logger.Infof("Set BlockAssembler state to utxo-set tip %s at height %d", tip.hash.String(), tip.height)

	return nil
}

// verifyChecksum checks a snapshot file against its "<file>.sha256" checksum
// sidecar, matching the sidecar format the blob file store (stores/blob/file)
// writes alongside every blob: hex-encoded SHA-256, optionally followed by
// whitespace and the filename (the standard sha256sum layout).
//
// If no sidecar is present — e.g. an older snapshot predating checksum
// sidecars, or one fetched from a source that doesn't produce one — the
// import proceeds with only a warning logged: mandating a sidecar for every
// possible snapshot source is not realistic. If a sidecar IS present but
// doesn't match the file's actual content, the import is refused: a
// corrupted-but-count-consistent file must never be silently imported.
func verifyChecksum(logger ulogger.Logger, filePath string) error {
	expected, err := readChecksumSidecar(logger, filePath)
	if err != nil || expected == "" {
		return err
	}

	sidecarPath := filePath + checksumSidecarExtension

	if st, statErr := os.Stat(filePath); statErr == nil {
		logger.Infof("[verifyChecksum] verifying %s (%s bytes) against %s; this reads the whole file", filePath, formatNumber(uint64(st.Size())), sidecarPath)
	}

	sf, err := os.Open(filePath)
	if err != nil {
		return errors.NewStorageError("failed to open %s for checksum verification", filePath, err)
	}

	defer func() {
		_ = sf.Close()
	}()

	h := sha256.New()

	if _, err = io.Copy(h, sf); err != nil {
		return errors.NewStorageError("failed to read %s for checksum verification", filePath, err)
	}

	actual := hex.EncodeToString(h.Sum(nil))

	if actual != expected {
		return errors.NewProcessingError("checksum mismatch for %s: sidecar %s says %s, actual content hashes to %s (file may be corrupted)",
			filePath, sidecarPath, expected, actual)
	}

	logger.Infof("[verifyChecksum] checksum verified for %s against %s", filePath, sidecarPath)

	return nil
}

// readChecksumSidecar returns the lower-case hex SHA-256 recorded in the
// "<filePath>.sha256" sidecar, or "" (with a warning) when there is none. A
// sidecar that is empty, malformed or names another file is an error.
func readChecksumSidecar(logger ulogger.Logger, filePath string) (string, error) {
	sidecarPath := filePath + checksumSidecarExtension

	// maxSidecarSize bounds the sidecar read: a genuine sidecar is a hex digest
	// plus an optional filename, well under 1KB. Anything larger is not a
	// sidecar (e.g. the snapshot file itself, copied to the wrong name), and
	// reading it in full would pull an arbitrarily large file into memory.
	const maxSidecarSize = 4096

	f, err := os.Open(sidecarPath)
	if err != nil {
		if os.IsNotExist(err) {
			logger.Warnf("[verifyChecksum] no checksum sidecar %s found for %s; proceeding without checksum verification", sidecarPath, filePath)
			return "", nil
		}

		return "", errors.NewStorageError("failed to read checksum sidecar %s", sidecarPath, err)
	}

	sidecar, err := io.ReadAll(io.LimitReader(f, maxSidecarSize))
	_ = f.Close()

	if err != nil {
		return "", errors.NewStorageError("failed to read checksum sidecar %s", sidecarPath, err)
	}

	fields := strings.Fields(string(sidecar))
	if len(fields) == 0 {
		return "", errors.NewProcessingError("checksum sidecar %s is empty", sidecarPath)
	}

	expected := strings.ToLower(fields[0])

	if len(expected) != sha256.Size*2 {
		return "", errors.NewProcessingError("checksum sidecar %s is malformed: %q is not a hex-encoded SHA-256 digest", sidecarPath, fields[0])
	}

	if _, err := hex.DecodeString(expected); err != nil {
		return "", errors.NewProcessingError("checksum sidecar %s is malformed: %q is not a hex-encoded SHA-256 digest", sidecarPath, fields[0])
	}

	// The standard sha256sum layout names the file the checksum belongs to as
	// the second field. When present, it must match filePath's own basename —
	// otherwise the sidecar was paired with the wrong snapshot, and reporting
	// that as a checksum mismatch would misdirect the operator.
	if len(fields) > 1 && fields[1] != filepath.Base(filePath) {
		return "", errors.NewProcessingError("checksum sidecar %s belongs to %q, not to %s", sidecarPath, fields[1], filepath.Base(filePath))
	}

	return expected, nil
}

// formatNumber formats a number with commas as thousands separators.
func formatNumber(n uint64) string {
	in := fmt.Sprintf("%d", n)
	out := make([]string, 0, len(in)+(len(in)-1)/3)

	for i, c := range in {
		if i > 0 && (len(in)-i)%3 == 0 {
			out = append(out, ",")
		}

		out = append(out, string(c))
	}

	return strings.Join(out, "")
}
