package teranodecli

import (
	"bufio"
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	as "github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

const repairUnminedCommand = "repair-unmined"

const repairUnminedLongHelp = `Marks mined the transactions a UTXO store still holds as unmined although a main-chain block
mined them. Such a record keeps its unmined mark and has no block id, so block assembly loads it as
a live transaction at every start and reprocesses it on every block, and the pruner protects its
parents on every cycle. An Aerospike cold restart that brings back an older copy of a record
leaves records in this state.

The command has two steps.

--list <file> writes every record the store's unmined index returns, one CSV line each: txid,
unmined_since, block_ids (space separated), locked, external, conflicting, total_utxos,
spent_utxos and delete_at_height. On Aerospike it runs one query on the unmined index that reads
only those bins, so it never opens an external transaction's file and lists a record whose file is
gone. SQL scans every record with a non-NULL unmined stamp, including conflicting and coinbase
records. Other stores use the store's unmined iterator. These paths have no external, conflicting,
count or delete-height fields, so those columns are left empty. Apart from opening the store, which can
create or migrate an SQL store's schema, --list and --check-only write nothing.

--apply <file> reads CSV lines of txid and block hash, which the operator has established from a
source outside this node, such as a block explorer. For each block it checks that the block is on
this node's main chain with at least --min-depth blocks on top of it, then reads each record again
and marks mined only a record that still has the unmined mark and no block id, through the store's
own mined write (SetMinedMulti, on the longest chain), coinbases included. A record flagged
conflicting lost a double spend on this node, so it is reported, left alone and fails the run.
Every other record is reported and left alone. The tip is read again for each block. The checks, the write and any removal are separate
calls, and the command does not hold the chain still between them. The depth rule makes a reorg in
those gaps that moves the block off the main chain unlikely, but does not prevent one.
If a block is not confirmed on the main chain after its write, the command tries to take its
block id back off the records and names each record whose undo the store refused. A store can
refuse a write for a block it judges too old; that line fails. The subtree index is written as 0, as the seeder does, because the block's subtree files are usually gone by the time
this is needed.

--remove-from-block-assembly, with --apply, then asks the running block assembly to drop each
transaction of the file that is now mined in a main-chain block at least --min-depth below the
tip and that block assembly holds (RemoveTx), at most --remove-rate a second. It then reads block
assembly's list again every 5 seconds, for up to 30 seconds, until it holds none of them. Each read
copies every transaction hash block assembly holds while its main loop waits, so on a node holding
millions, run the removal in a quiet period. The list leaves out transactions still queued for
block assembly, so a queued one is neither removed nor seen as held. A marked record is no longer
read by block assembly's reload, but stays in the memory of the one already running.

The command runs beside a running node. --apply exits 1 when a line's record was missing or could
not be read or written, when a block was refused or not confirmed on the main chain after its
write, or when a removal failed.

At utxostore_laneMigration=lanes both --list and --apply are refused.`

// repairUnminedBatch is the most transactions one SetMinedMulti call marks.
const repairUnminedBatch = 500

// maxRemoveRate is the highest --remove-rate; a higher one would make the ticker interval zero or near it.
const maxRemoveRate = 10_000

// repairUnminedTimeout bounds one store or chain call.
const repairUnminedTimeout = 60 * time.Second

type repairUnminedFlags struct {
	list       *string
	apply      *string
	checkOnly  *bool
	removeBA   *bool
	removeRate *int
	minDepth   *uint
}

func registerRepairUnminedFlags(fs *flag.FlagSet) *repairUnminedFlags {
	return &repairUnminedFlags{
		list:       fs.String("list", "", "write every record of the store's unmined index to this CSV file (read-only)"),
		apply:      fs.String("apply", "", "mark mined the transactions in this CSV file of txid,block hash"),
		checkOnly:  fs.Bool("check-only", false, "with --apply, report what would be marked and write nothing"),
		removeBA:   fs.Bool("remove-from-block-assembly", false, "with --apply, ask block assembly to drop each transaction marked"),
		removeRate: fs.Int("remove-rate", 200, "with --remove-from-block-assembly, the most removals a second (at most 10000)"),
		minDepth:   fs.Uint("min-depth", 100, "with --apply, refuse a block with fewer blocks than this on top of it"),
	}
}

func (f *repairUnminedFlags) validate() error {
	if (*f.list == "") == (*f.apply == "") {
		return errors.NewInvalidArgumentError("give exactly one of --list and --apply")
	}

	if *f.list != "" && (*f.checkOnly || *f.removeBA) {
		return errors.NewInvalidArgumentError("--check-only and --remove-from-block-assembly go with --apply")
	}

	if *f.checkOnly && *f.removeBA {
		return errors.NewInvalidArgumentError("--check-only writes nothing, so it cannot remove from block assembly")
	}

	if *f.removeRate < 1 || *f.removeRate > maxRemoveRate {
		return errors.NewInvalidArgumentError("--remove-rate must be from 1 to %d, got %d", maxRemoveRate, *f.removeRate)
	}

	if *f.minDepth < 1 || *f.minDepth > math.MaxUint32 {
		return errors.NewInvalidArgumentError("--min-depth must be from 1 to %d, got %d", uint32(math.MaxUint32), *f.minDepth)
	}

	return nil
}

// repairUnminedChain is the part of the blockchain client the command reads.
type repairUnminedChain interface {
	GetBlockHeader(ctx context.Context, blockHash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	CheckBlockIsInCurrentChain(ctx context.Context, blockIDs []uint32) (bool, error)
	GetBestHeightAndTime(ctx context.Context) (uint32, uint32, error)
}

// txRemover is the part of the block assembly client the command calls.
type txRemover interface {
	GetTransactionHashes(ctx context.Context) ([]string, error)
	RemoveTx(ctx context.Context, hash *chainhash.Hash) error
}

// repairUnminedLine is one --apply line.
type repairUnminedLine struct {
	txID      chainhash.Hash
	blockHash chainhash.Hash
}

// repairUnminedResult counts what --apply did with its lines.
type repairUnminedResult struct {
	Marked       int // marked mined, or would be with --check-only
	AlreadyMined int // the record has a block id or no unmined mark: left alone
	NotFound     int // the store has no record
	Conflicting  int // the record is flagged conflicting: left for an operator
	BlockRefused int // the block is unknown or not on the main chain
	Failed       int // a read or write failed
	Reorged      int // marked in a block not confirmed on the main chain after the write, then taken back
	UndoFailed   int // of those, records whose block id could not be taken back
	Held         int // marked or already mined, and held by block assembly
	Removed      int // dropped from block assembly
	RemoveFailed int
}

func repairUnminedExecute(logger ulogger.Logger, tSettings *settings.Settings, f *repairUnminedFlags, out io.Writer) func(args []string) error {
	return func(args []string) error {
		if err := f.validate(); err != nil {
			return err
		}

		// Marking is the mined write, which stops at lanes, where block validation's parent and
		// duplicate checks answer from the block's lane rows instead. The unmined mark --list and
		// --apply read is then only on half-written records.
		if tSettings.UtxoStore.LaneMigration.StopsMinedWrites() {
			if *f.apply != "" {
				return errors.NewConfigurationError("--apply marks records mined, which utxostore_laneMigration=lanes does not do")
			}

			return errors.NewConfigurationError("--list lists records by their unmined mark, which utxostore_laneMigration=lanes keeps only on half-written records")
		}

		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		chain, err := blockchain.NewClient(ctx, logger, tSettings, repairUnminedCommand)
		if err != nil {
			return errors.NewServiceError("failed to connect to the blockchain service", err)
		}

		store, err := utxofactory.NewStore(ctx, logger, tSettings, repairUnminedCommand, false)
		if err != nil {
			return errors.NewStorageError("failed to open the UTXO store", err)
		}

		defer func() {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer closeCancel()

			_ = store.Close(closeCtx)
		}()

		if err = setStoreChainTip(ctx, chain, store); err != nil {
			return err
		}

		if *f.list != "" {
			return writeUnminedList(ctx, store, *f.list, out)
		}

		lines, err := readRepairUnminedLines(*f.apply)
		if err != nil {
			return err
		}

		var remover txRemover

		if *f.removeBA {
			baClient, baErr := blockassembly.NewClient(ctx, logger, tSettings)
			if baErr != nil {
				return errors.NewServiceError("failed to connect to block assembly", baErr)
			}

			defer func() { _ = baClient.Close() }()

			remover = baClient
		}

		return applyUnminedRepair(ctx, chain, store, remover, lines, repairApplyOptions{
			checkOnly:  *f.checkOnly,
			removeRate: *f.removeRate,
			minDepth:   uint32(*f.minDepth), //nolint:gosec // validate bounds it
		}, out)
	}
}

// writeUnminedList writes every record the store's unmined iterator returns to path.
func writeUnminedList(ctx context.Context, store utxostore.Store, path string, out io.Writer) error {
	file, err := os.Create(path) //nolint:gosec // the operator names the output file
	if err != nil {
		return errors.NewProcessingError("failed to create %s", path, err)
	}

	defer func() { _ = file.Close() }()

	n, err := listUnmined(ctx, store, file)
	if err != nil {
		return err
	}

	if err = file.Close(); err != nil {
		return errors.NewProcessingError("failed to close %s", path, err)
	}

	_, _ = fmt.Fprintf(out, "%d unmined record(s) written to %s\n", n, path)

	return nil
}

// unminedListHeader names the --list columns.
var unminedListHeader = []string{"txid", "unmined_since", "block_ids", "locked", "external", "conflicting", "total_utxos", "spent_utxos", "delete_at_height"}

// unminedListRow is one --list line.
type unminedListRow struct {
	txID           chainhash.Hash
	unminedSince   int
	blockIDs       []uint32
	locked         bool
	external       bool
	conflicting    bool
	totalUtxos     int
	spentUtxos     int
	deleteAtHeight int
	// flagsKnown is false when the row came from a store iterator that does not read the external,
	// conflicting, count and delete-height fields; their columns are then left empty.
	flagsKnown bool
}

func (r unminedListRow) fields() []string {
	ids := make([]string, len(r.blockIDs))
	for i, id := range r.blockIDs {
		ids[i] = strconv.FormatUint(uint64(id), 10)
	}

	row := []string{r.txID.String(), strconv.Itoa(r.unminedSince), strings.Join(ids, " "), strconv.FormatBool(r.locked), "", "", "", "", ""}

	if r.flagsKnown {
		row[4], row[5] = strconv.FormatBool(r.external), strconv.FormatBool(r.conflicting)
		row[6], row[7], row[8] = strconv.Itoa(r.totalUtxos), strconv.Itoa(r.spentUtxos), strconv.Itoa(r.deleteAtHeight)
	}

	return row
}

// aerospikeRecords is the part of the Aerospike UTXO store the list reads directly.
type aerospikeRecords interface {
	GetClient() *uaerospike.Client
	GetNamespace() string
	GetSet() string
}

// unminedRecords is a store that can scan the unmined index without block assembly's filters.
type unminedRecords interface {
	ScanUnminedRecords(context.Context, func(*utxostore.UnminedTransaction) error) error
}

// innermostStore unwraps a store the factory wrapped, such as the logging store.
func innermostStore(store utxostore.Store) utxostore.Store {
	for {
		wrapped, ok := store.(interface{ Unwrap() utxostore.Store })
		if !ok {
			return store
		}

		store = wrapped.Unwrap()
	}
}

// listUnmined writes one CSV line per unmined record and returns how many it wrote.
func listUnmined(ctx context.Context, store utxostore.Store, w io.Writer) (int, error) {
	buffered := bufio.NewWriter(w)
	writer := csv.NewWriter(buffered)

	if err := writer.Write(unminedListHeader); err != nil {
		return 0, errors.NewProcessingError("failed to write the list header", err)
	}

	count := 0
	emit := func(row unminedListRow) error {
		if err := writer.Write(row.fields()); err != nil {
			return errors.NewProcessingError("failed to write a list line", err)
		}

		count++

		return nil
	}

	var err error

	if records, ok := innermostStore(store).(aerospikeRecords); ok && records.GetClient() != nil {
		err = scanAerospikeUnmined(ctx, records, emit)
	} else if records, ok := innermostStore(store).(unminedRecords); ok {
		err = records.ScanUnminedRecords(ctx, func(tx *utxostore.UnminedTransaction) error {
			return emit(unminedListRow{txID: tx.Node.Hash, unminedSince: tx.UnminedSince, blockIDs: tx.BlockIDs, locked: tx.Locked})
		})
	} else {
		err = iterateUnmined(ctx, store, emit)
	}

	if err != nil {
		return count, err
	}

	writer.Flush()

	if err = writer.Error(); err != nil {
		return count, errors.NewProcessingError("failed to write the list", err)
	}

	if err = buffered.Flush(); err != nil {
		return count, errors.NewProcessingError("failed to write the list", err)
	}

	return count, nil
}

// iterateUnmined lists through the store's unmined iterator, which has no external or count fields.
func iterateUnmined(ctx context.Context, store utxostore.Store, emit func(unminedListRow) error) error {
	iterator, err := store.GetUnminedTxIterator()
	if err != nil {
		return errors.NewStorageError("failed to open the unmined iterator", err)
	}

	defer func() { _ = iterator.Close() }()

	for {
		batch, nextErr := iterator.Next(ctx)
		if nextErr != nil {
			return errors.NewStorageError("failed to read the unmined iterator", nextErr)
		}

		if len(batch) == 0 {
			break
		}

		for _, tx := range batch {
			if tx == nil || tx.Node == nil {
				continue
			}

			if err = emit(unminedListRow{txID: tx.Node.Hash, unminedSince: tx.UnminedSince, blockIDs: tx.BlockIDs, locked: tx.Locked}); err != nil {
				return err
			}
		}
	}

	if err = iterator.Err(); err != nil {
		return errors.NewStorageError("the unmined iterator failed", err)
	}

	return nil
}

// scanAerospikeUnmined runs one query over the whole unmined index (unminedSince >= 1), reading only
// the bins the list prints. One query keeps the scan inside the server's query thread budget beside
// a running node.
func scanAerospikeUnmined(ctx context.Context, records aerospikeRecords, emit func(unminedListRow) error) error {
	stmt := as.NewStatement(records.GetNamespace(), records.GetSet())

	if err := stmt.SetFilter(as.NewRangeFilter(fields.UnminedSince.String(), 1, math.MaxInt32)); err != nil {
		return errors.NewProcessingError("failed to build the unmined index filter", err)
	}

	stmt.BinNames = []string{
		fields.TxID.String(), fields.UnminedSince.String(), fields.BlockIDs.String(), fields.Locked.String(),
		fields.External.String(), fields.Conflicting.String(), fields.TotalUtxos.String(), fields.SpentUtxos.String(),
		fields.DeleteAtHeight.String(),
	}

	policy := as.NewQueryPolicy()
	policy.IncludeBinData = true
	policy.TotalTimeout = 0
	policy.SocketTimeout = time.Minute

	recordset, err := records.GetClient().QueryPartitions(policy, stmt, as.NewPartitionFilterAll())
	if err != nil {
		return errors.NewStorageError("failed to start the unmined index query", err)
	}

	defer func() { _ = recordset.Close() }()

	for result := range recordset.Results() {
		if ctx.Err() != nil {
			return errors.NewContextCanceledError("unmined list stopped", ctx.Err())
		}

		if result.Err != nil {
			return errors.NewStorageError("the unmined index query failed", result.Err)
		}

		row, rowErr := unminedRowFromBins(result.Record.Bins)
		if rowErr != nil {
			return rowErr
		}

		if err := emit(row); err != nil {
			return err
		}
	}

	return nil
}

// unminedRowFromBins reads a list row from an Aerospike record's bins.
func unminedRowFromBins(bins as.BinMap) (unminedListRow, error) {
	row := unminedListRow{flagsKnown: true}

	txID, ok := bins[fields.TxID.String()].([]byte)
	if !ok {
		return row, errors.NewProcessingError("an unmined record has no txid bin")
	}

	if err := row.txID.SetBytes(txID); err != nil {
		return row, errors.NewProcessingError("an unmined record has a bad txid bin", err)
	}

	row.unminedSince = binInt(bins[fields.UnminedSince.String()])
	row.locked = binBool(bins[fields.Locked.String()])
	row.external = binBool(bins[fields.External.String()])
	row.conflicting = binBool(bins[fields.Conflicting.String()])
	row.totalUtxos = binInt(bins[fields.TotalUtxos.String()])
	row.spentUtxos = binInt(bins[fields.SpentUtxos.String()])
	row.deleteAtHeight = binInt(bins[fields.DeleteAtHeight.String()])

	if ids, isList := bins[fields.BlockIDs.String()].([]interface{}); isList {
		for _, id := range ids {
			row.blockIDs = append(row.blockIDs, uint32(binInt(id))) //nolint:gosec // block ids fit in uint32
		}
	}

	return row, nil
}

func binInt(value interface{}) int {
	switch v := value.(type) {
	case int:
		return v
	case int64:
		return int(v)
	case uint32:
		return int(v)
	default:
		return 0
	}
}

func binBool(value interface{}) bool {
	switch v := value.(type) {
	case bool:
		return v
	case int:
		return v != 0
	case int64:
		return v != 0
	default:
		return false
	}
}

// readRepairUnminedLines reads the --apply file: txid,block hash per line, an optional header first.
func readRepairUnminedLines(path string) ([]repairUnminedLine, error) {
	file, err := os.Open(path) //nolint:gosec // the operator names the input file
	if err != nil {
		return nil, errors.NewProcessingError("failed to open %s", path, err)
	}

	defer func() { _ = file.Close() }()

	return parseRepairUnminedLines(file)
}

func parseRepairUnminedLines(r io.Reader) ([]repairUnminedLine, error) {
	reader := csv.NewReader(r)
	reader.FieldsPerRecord = -1

	var lines []repairUnminedLine

	for lineNo := 1; ; lineNo++ {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}

		if err != nil {
			return nil, errors.NewInvalidArgumentError("line %d: %v", lineNo, err)
		}

		if len(record) < 2 {
			return nil, errors.NewInvalidArgumentError("line %d: want txid,block hash, got %d field(s)", lineNo, len(record))
		}

		if lineNo == 1 && record[0] == "txid" {
			continue
		}

		txID, err := chainhash.NewHashFromStr(strings.TrimSpace(record[0]))
		if err != nil {
			return nil, errors.NewInvalidArgumentError("line %d: bad txid %q", lineNo, record[0], err)
		}

		blockHash, err := chainhash.NewHashFromStr(strings.TrimSpace(record[1]))
		if err != nil {
			return nil, errors.NewInvalidArgumentError("line %d: bad block hash %q", lineNo, record[1], err)
		}

		lines = append(lines, repairUnminedLine{txID: *txID, blockHash: *blockHash})
	}

	return lines, nil
}

// repairApplyOptions are --apply's settings.
type repairApplyOptions struct {
	checkOnly  bool
	removeRate int    // most RemoveTx calls a second
	minDepth   uint32 // fewest blocks a block must have on top of it
}

// removeVerifyWait is how long the removal waits for block assembly to stop holding what it removed,
// and removeVerifyPoll how often it looks; a variable so tests can shorten it.
var (
	removeVerifyWait = 30 * time.Second
	removeVerifyPoll = 5 * time.Second
)

// applyUnminedRepair marks mined each line's transaction whose record still has the unmined mark and
// no block id, block by block, then optionally drops the file's mined transactions from block assembly.
func applyUnminedRepair(ctx context.Context, chain repairUnminedChain, store utxostore.Store, remover txRemover, lines []repairUnminedLine, opts repairApplyOptions, out io.Writer) error {
	byBlock := make(map[chainhash.Hash][]chainhash.Hash)
	order := make([]chainhash.Hash, 0)

	for _, line := range lines {
		if _, seen := byBlock[line.blockHash]; !seen {
			order = append(order, line.blockHash)
		}

		byBlock[line.blockHash] = append(byBlock[line.blockHash], line.txID)
	}

	var err error

	result := &repairUnminedResult{}

	// mined maps each transaction whose record is now mined in a main-chain block, marked here or found
	// with a main-chain block id, to its block ids. Block assembly should hold none of them.
	mined := make(map[chainhash.Hash][]uint32)

	for _, blockHash := range order {
		if err = ctx.Err(); err != nil {
			return errors.NewContextCanceledError("stopped after %d transaction(s) marked", result.Marked, err)
		}

		txIDs := byBlock[blockHash]

		// The tip is read again for every block, so the depth rule counts from the chain as it is now.
		tipCtx, tipCancel := context.WithTimeout(ctx, repairUnminedTimeout)
		tip, _, tipErr := chain.GetBestHeightAndTime(tipCtx)

		tipCancel()

		if tipErr != nil {
			return errors.NewServiceError("failed to read the chain tip after %d transaction(s) marked", result.Marked, tipErr)
		}

		info, reason := repairUnminedBlock(ctx, chain, blockHash, tip, opts.minDepth)
		if reason != "" {
			result.BlockRefused += len(txIDs)
			_, _ = fmt.Fprintf(out, "REFUSED   block %s: %s (%d transaction(s) left alone)\n", blockHash, reason, len(txIDs))

			continue
		}

		toMark := make([]*chainhash.Hash, 0, len(txIDs))

		for i := range txIDs {
			txID := txIDs[i]

			if hash, blockIDs, ok := classifyRepairRecord(ctx, chain, store, txID, tip, opts.minDepth, result, out); ok {
				toMark = append(toMark, hash)
			} else if hash != nil {
				mined[*hash] = blockIDs
			}
		}

		marked, attempted := markBlock(ctx, store, blockHash, info, toMark, opts.checkOnly, result, out)

		if len(attempted) > 0 && !confirmBlockStillOnMain(ctx, chain, store, blockHash, info, attempted, result, out) {
			continue
		}

		for _, hash := range marked {
			mined[hash] = []uint32{info.BlockID}
		}

		_, _ = fmt.Fprintf(out, "BLOCK     %s height %d id %d: %d of %d transaction(s) %s\n", blockHash, info.BlockHeight, info.BlockID, len(toMark), len(txIDs), markVerb(opts.checkOnly))
	}

	if remover != nil && !opts.checkOnly && len(mined) > 0 {
		if err = removeFromBlockAssembly(ctx, chain, remover, mined, opts.removeRate, result, out); err != nil {
			return err
		}
	}

	_, _ = fmt.Fprintf(out, "%d line(s): %d %s, %d already mined, %d not found, %d conflicting, %d in a refused block, %d failed, %d in a block not confirmed on the main chain (%d not taken back); %d held by block assembly, %d removed, %d removals failed\n",
		len(lines), result.Marked, markVerb(opts.checkOnly), result.AlreadyMined, result.NotFound, result.Conflicting, result.BlockRefused, result.Failed, result.Reorged, result.UndoFailed, result.Held, result.Removed, result.RemoveFailed)

	if result.Failed > 0 || result.NotFound > 0 || result.Conflicting > 0 || result.BlockRefused > 0 || result.Reorged > 0 || result.RemoveFailed > 0 {
		return errors.NewProcessingError("%d line(s) failed, %d not found, %d conflicting, %d in a refused block, %d in a block not confirmed on the main chain, %d removal(s) failed",
			result.Failed, result.NotFound, result.Conflicting, result.BlockRefused, result.Reorged, result.RemoveFailed)
	}

	return nil
}

// classifyRepairRecord reads txID's record again. It returns the hash and true when the record still
// has the unmined mark and no block id; the hash, its block ids and false when one of them is on the
// main chain, so block assembly should not hold it; nil and false otherwise.
func classifyRepairRecord(ctx context.Context, chain repairUnminedChain, store utxostore.Store, txID chainhash.Hash, tip, minDepth uint32, result *repairUnminedResult, out io.Writer) (*chainhash.Hash, []uint32, bool) {
	state, blockIDs, blockHeights, err := unminedRecordState(ctx, store, &txID)

	switch {
	case err != nil:
		result.Failed++
		_, _ = fmt.Fprintf(out, "ERROR     %s: %v\n", txID, err)

		return nil, nil, false
	case state == "":
		return &txID, nil, true
	case state == "not_found":
		result.NotFound++
	case state == "conflicting":
		result.Conflicting++
	default:
		result.AlreadyMined++
	}

	_, _ = fmt.Fprintf(out, "SKIPPED   %s: %s\n", txID, state)

	if state != "has_block_ids" {
		return nil, nil, false
	}

	blockIDs = deepBlockIDs(blockIDs, blockHeights, tip, minDepth)
	if len(blockIDs) == 0 {
		_, _ = fmt.Fprintf(out, "KEPT      %s: none of its blocks is %d blocks below the tip, so block assembly keeps it\n", txID, minDepth)

		return nil, nil, false
	}

	onMain, err := onMainChain(ctx, chain, blockIDs...)
	if err != nil {
		result.Failed++
		_, _ = fmt.Fprintf(out, "ERROR     %s: main-chain check of its blocks failed: %v\n", txID, err)

		return nil, nil, false
	}

	if onMain {
		return &txID, blockIDs, false
	}

	return nil, nil, false
}

// markBlock marks toMark mined in one block, a batch at a time. It returns what it marked, and what it
// attempted: a failed batch can still have written some of its records.
func markBlock(ctx context.Context, store utxostore.Store, blockHash chainhash.Hash, info utxostore.MinedBlockInfo, toMark []*chainhash.Hash, checkOnly bool, result *repairUnminedResult, out io.Writer) ([]chainhash.Hash, []*chainhash.Hash) {
	var marked []chainhash.Hash

	if checkOnly {
		result.Marked += len(toMark)
		return nil, nil
	}

	for start := 0; start < len(toMark); start += repairUnminedBatch {
		chunk := toMark[start:min(start+repairUnminedBatch, len(toMark))]

		callCtx, cancel := context.WithTimeout(ctx, repairUnminedTimeout)
		_, err := store.SetMinedMulti(callCtx, chunk, info)

		cancel()

		if err != nil {
			result.Failed += len(chunk)
			_, _ = fmt.Fprintf(out, "ERROR     block %s: marking %d transaction(s) failed: %v\n", blockHash, len(chunk), err)

			continue
		}

		result.Marked += len(chunk)

		for _, hash := range chunk {
			marked = append(marked, *hash)
		}
	}

	return marked, toMark
}

// confirmBlockStillOnMain checks the block again after its write. Unless the check confirms the block is
// still on the main chain, it tries to take the block id back off every record it attempted, which puts
// an unmined mark back on a record left with no block (at a height the store picks, not the original
// one), and returns false. The undo runs even after the command is cancelled. It reports each record
// whose undo the store refuses and does not retry it.
func confirmBlockStillOnMain(ctx context.Context, chain repairUnminedChain, store utxostore.Store, blockHash chainhash.Hash, info utxostore.MinedBlockInfo, attempted []*chainhash.Hash, result *repairUnminedResult, out io.Writer) bool {
	onMain, err := onMainChain(ctx, chain, info.BlockID)
	if err == nil && onMain {
		return true
	}

	if err != nil {
		_, _ = fmt.Fprintf(out, "ERROR     block %s: main-chain check after marking %d transaction(s) failed, so the command tries to take the marks back: %v\n", blockHash, len(attempted), err)
	}

	result.Reorged += len(attempted)

	undo := info
	undo.OnLongestChain = false
	undo.UnsetMined = true

	undone := 0
	undoCtx := context.WithoutCancel(ctx)

	for start := 0; start < len(attempted); start += repairUnminedBatch {
		chunk := attempted[start:min(start+repairUnminedBatch, len(attempted))]

		callCtx, cancel := context.WithTimeout(undoCtx, repairUnminedTimeout)
		_, undoErr := store.SetMinedMulti(callCtx, chunk, undo)

		cancel()

		if undoErr != nil {
			result.UndoFailed += len(chunk)

			for _, hash := range chunk {
				_, _ = fmt.Fprintf(out, "ERROR     %s: taking block %s's id back off failed, check this record: %v\n", hash, blockHash, undoErr)
			}

			continue
		}

		undone += len(chunk)
	}

	_, _ = fmt.Fprintf(out, "REORGED   block %s not confirmed on the main chain after %d transaction(s) were marked in it; the block id was taken back off %d of them\n", blockHash, len(attempted), undone)

	return false
}

// onMainChain reports whether any of ids is on the main chain.
func onMainChain(ctx context.Context, chain repairUnminedChain, ids ...uint32) (bool, error) {
	if len(ids) == 0 {
		return false, nil
	}

	callCtx, cancel := context.WithTimeout(ctx, repairUnminedTimeout)
	defer cancel()

	return chain.CheckBlockIsInCurrentChain(callCtx, ids)
}

func markVerb(checkOnly bool) string {
	if checkOnly {
		return "would be marked"
	}

	return "marked"
}

// repairUnminedBlock returns the mined write for a block on the main chain with at least minDepth
// blocks on top of the tip height tip, or why the block is refused.
func repairUnminedBlock(ctx context.Context, chain repairUnminedChain, blockHash chainhash.Hash, tip, minDepth uint32) (utxostore.MinedBlockInfo, string) {
	callCtx, cancel := context.WithTimeout(ctx, repairUnminedTimeout)
	defer cancel()

	_, meta, err := chain.GetBlockHeader(callCtx, &blockHash)
	if err != nil || meta == nil {
		return utxostore.MinedBlockInfo{}, fmt.Sprintf("not found (%v)", err)
	}

	if meta.Height > tip || tip-meta.Height < minDepth {
		return utxostore.MinedBlockInfo{}, fmt.Sprintf("height %d is fewer than %d blocks below the tip %d", meta.Height, minDepth, tip)
	}

	onMain, err := chain.CheckBlockIsInCurrentChain(callCtx, []uint32{meta.ID})
	if err != nil {
		return utxostore.MinedBlockInfo{}, fmt.Sprintf("main-chain check failed (%v)", err)
	}

	if !onMain {
		return utxostore.MinedBlockInfo{}, "not on the main chain"
	}

	return utxostore.MinedBlockInfo{BlockID: meta.ID, BlockHeight: meta.Height, SubtreeIdx: 0, OnLongestChain: true}, ""
}

// unminedRecordState reads the record again and returns "" when it still has the unmined mark and no
// block id, otherwise why it is left alone, with the record's block ids and their heights.
func unminedRecordState(ctx context.Context, store utxostore.Store, txID *chainhash.Hash) (string, []uint32, []uint32, error) {
	callCtx, cancel := context.WithTimeout(ctx, repairUnminedTimeout)
	defer cancel()

	data, err := store.Get(callCtx, txID, fields.BlockIDs, fields.BlockHeights, fields.UnminedSince, fields.Conflicting)
	if err != nil {
		if errors.Is(err, errors.ErrTxNotFound) {
			return "not_found", nil, nil, nil
		}

		return "", nil, nil, err
	}

	// A conflicting record lost a double spend on this node. Marking it mined would contradict that,
	// and clearing the flag is the reorg code's job, so the command leaves it for an operator.
	if data.Conflicting {
		return "conflicting", nil, nil, nil
	}

	if len(data.BlockIDs) > 0 {
		return "has_block_ids", data.BlockIDs, data.BlockHeights, nil
	}

	if data.UnminedSince == 0 {
		return "no_unmined_mark", nil, nil, nil
	}

	return "", nil, nil, nil
}

// deepBlockIDs returns the ids in blockIDs whose height in blockHeights has at least minDepth blocks
// on top of it below tip.
func deepBlockIDs(blockIDs, blockHeights []uint32, tip, minDepth uint32) []uint32 {
	deep := make([]uint32, 0, len(blockIDs))

	for i, id := range blockIDs {
		if i < len(blockHeights) && blockHeights[i] <= tip && tip-blockHeights[i] >= minDepth {
			deep = append(deep, id)
		}
	}

	return deep
}

// heldBy reads block assembly's transactions and returns those of hashes it holds, and how many it holds.
func heldBy(ctx context.Context, remover txRemover, hashes []chainhash.Hash) ([]chainhash.Hash, int, error) {
	callCtx, cancel := context.WithTimeout(ctx, repairUnminedTimeout)
	defer cancel()

	heldList, err := remover.GetTransactionHashes(callCtx)
	if err != nil {
		return nil, 0, errors.NewServiceError("failed to read block assembly's transactions", err)
	}

	held := make(map[string]struct{}, len(heldList))
	for _, hash := range heldList {
		held[hash] = struct{}{}
	}

	found := make([]chainhash.Hash, 0)

	for _, hash := range hashes {
		if _, ok := held[hash.String()]; ok {
			found = append(found, hash)
		}
	}

	return found, len(heldList), nil
}

// removeFromBlockAssembly asks block assembly to drop each transaction of mined that it holds, at most
// rate a second, checking just before each removal that one of its blocks is still on the main chain.
// It then waits up to removeVerifyWait for block assembly to stop holding them: a RemoveTx reply only
// queues the removal, so one still held after the wait counts as failed. Asking only for transactions
// held when the list was read cuts down, but does not rule out, entries in block assembly's remove
// list that no block clears.
func removeFromBlockAssembly(ctx context.Context, chain repairUnminedChain, remover txRemover, mined map[chainhash.Hash][]uint32, rate int, result *repairUnminedResult, out io.Writer) error {
	all := make([]chainhash.Hash, 0, len(mined))
	for hash := range mined {
		all = append(all, hash)
	}

	slices.SortFunc(all, func(a, b chainhash.Hash) int { return strings.Compare(a.String(), b.String()) })

	hashes, heldCount, err := heldBy(ctx, remover, all)
	if err != nil {
		return err
	}

	result.Held = len(hashes)
	_, _ = fmt.Fprintf(out, "BLOCKASM  holds %d transaction(s), %d of them mined per the file\n", heldCount, len(hashes))

	ticker := time.NewTicker(time.Second / time.Duration(rate))
	defer ticker.Stop()

	requested := make([]chainhash.Hash, 0, len(hashes))

	for i := range hashes {
		select {
		case <-ctx.Done():
			return errors.NewContextCanceledError("stopped after %d of %d removal(s)", i, len(hashes), ctx.Err())
		case <-ticker.C:
		}

		onMain, checkErr := onMainChain(ctx, chain, mined[hashes[i]]...)
		if checkErr != nil || !onMain {
			result.RemoveFailed++
			_, _ = fmt.Fprintf(out, "ERROR     not removing %s: its block is no longer confirmed on the main chain (%v)\n", hashes[i], checkErr)

			continue
		}

		callCtx, cancel := context.WithTimeout(ctx, repairUnminedTimeout)
		err = remover.RemoveTx(callCtx, &hashes[i])

		cancel()

		if err != nil {
			result.RemoveFailed++
			_, _ = fmt.Fprintf(out, "ERROR     remove %s from block assembly: %v\n", hashes[i], err)

			continue
		}

		requested = append(requested, hashes[i])
	}

	stillHeld, err := waitUntilReleased(ctx, remover, requested)
	if err != nil {
		return err
	}

	for _, hash := range stillHeld {
		_, _ = fmt.Fprintf(out, "ERROR     block assembly still holds %s after RemoveTx\n", hash)
	}

	result.RemoveFailed += len(stillHeld)
	result.Removed += len(requested) - len(stillHeld)

	return nil
}

// waitUntilReleased polls block assembly until it holds none of hashes or removeVerifyWait passes,
// and returns those it still holds. Each poll is bounded by the time left, so the wait ends on time;
// if no poll answers in that time, every hash counts as still held.
func waitUntilReleased(ctx context.Context, remover txRemover, hashes []chainhash.Hash) ([]chainhash.Hash, error) {
	if len(hashes) == 0 {
		return nil, nil
	}

	waitCtx, cancel := context.WithTimeout(ctx, removeVerifyWait)
	defer cancel()

	stillHeld := hashes

	for {
		held, _, err := heldBy(waitCtx, remover, stillHeld)

		switch {
		case err == nil:
			stillHeld = held
		case ctx.Err() != nil:
			return nil, errors.NewContextCanceledError("stopped while checking %d removal(s)", len(hashes), ctx.Err())
		case waitCtx.Err() == nil:
			return nil, err
		}

		if len(stillHeld) == 0 || waitCtx.Err() != nil {
			return stillHeld, nil
		}

		select {
		case <-ctx.Done():
			return nil, errors.NewContextCanceledError("stopped while checking %d removal(s)", len(hashes), ctx.Err())
		case <-waitCtx.Done():
		case <-time.After(removeVerifyPoll):
		}
	}
}
