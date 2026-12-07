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
spent_utxos and delete_at_height. It only reads. On Aerospike it runs one query on the unmined
index that reads only those bins, so it never opens an external transaction's file and lists a
record whose file is gone; on other stores it uses the store's unmined iterator.

--apply <file> reads CSV lines of txid and block hash, which the operator has established from a
source outside this node, such as another node's UTXO store. For each block it checks that the
block is on this node's main chain, then reads each record again and marks mined only a record
that still has the unmined mark and no block id, through the store's own mined write
(SetMinedMulti, on the longest chain). Every other record is reported and left alone. The subtree
index is written as 0, as the seeder does, because the block's subtree files are usually gone by
the time this is needed. With --check-only it reports and writes nothing.

--remove-from-block-assembly, with --apply, then asks the running block assembly to drop each
transaction of the file that is now mined in a main-chain block and that block assembly still holds
(RemoveTx), at most --remove-rate a second. A marked record is no longer read by block assembly's
reload, but stays in the memory of the one already running.

The command runs beside a running node. It exits 1 when a line it was given could not be applied.`

// repairUnminedBatch is the most transactions one SetMinedMulti call marks.
const repairUnminedBatch = 500

// repairUnminedTimeout bounds one store or chain call.
const repairUnminedTimeout = 60 * time.Second

type repairUnminedFlags struct {
	list       *string
	apply      *string
	checkOnly  *bool
	removeBA   *bool
	removeRate *int
}

func registerRepairUnminedFlags(fs *flag.FlagSet) *repairUnminedFlags {
	return &repairUnminedFlags{
		list:       fs.String("list", "", "write every record of the store's unmined index to this CSV file (read-only)"),
		apply:      fs.String("apply", "", "mark mined the transactions in this CSV file of txid,block hash"),
		checkOnly:  fs.Bool("check-only", false, "with --apply, report what would be marked and write nothing"),
		removeBA:   fs.Bool("remove-from-block-assembly", false, "with --apply, ask block assembly to drop each transaction marked"),
		removeRate: fs.Int("remove-rate", 200, "with --remove-from-block-assembly, the most removals a second"),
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

	if *f.removeRate < 1 {
		return errors.NewInvalidArgumentError("--remove-rate must be at least 1, got %d", *f.removeRate)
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
	BlockRefused int // the block is unknown or not on the main chain
	Failed       int // a read or write failed
	Held         int // marked or already mined, and held by block assembly
	Removed      int // dropped from block assembly
	RemoveFailed int
}

func repairUnminedExecute(logger ulogger.Logger, tSettings *settings.Settings, f *repairUnminedFlags, out io.Writer) func(args []string) error {
	return func(args []string) error {
		if err := f.validate(); err != nil {
			return err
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

		return applyUnminedRepair(ctx, chain, store, remover, lines, *f.checkOnly, *f.removeRate, out)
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
}

func (r unminedListRow) fields() []string {
	ids := make([]string, len(r.blockIDs))
	for i, id := range r.blockIDs {
		ids[i] = strconv.FormatUint(uint64(id), 10)
	}

	return []string{
		r.txID.String(), strconv.Itoa(r.unminedSince), strings.Join(ids, " "), strconv.FormatBool(r.locked),
		strconv.FormatBool(r.external), strconv.FormatBool(r.conflicting), strconv.Itoa(r.totalUtxos),
		strconv.Itoa(r.spentUtxos), strconv.Itoa(r.deleteAtHeight),
	}
}

// aerospikeRecords is the part of the Aerospike UTXO store the list reads directly.
type aerospikeRecords interface {
	GetClient() *uaerospike.Client
	GetNamespace() string
	GetSet() string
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
	var row unminedListRow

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

// applyUnminedRepair marks mined each line's transaction whose record still has the unmined mark and
// no block id, block by block, then optionally drops what it marked from block assembly.
func applyUnminedRepair(ctx context.Context, chain repairUnminedChain, store utxostore.Store, remover txRemover, lines []repairUnminedLine, checkOnly bool, removeRate int, out io.Writer) error {
	byBlock := make(map[chainhash.Hash][]chainhash.Hash)
	order := make([]chainhash.Hash, 0)

	for _, line := range lines {
		if _, seen := byBlock[line.blockHash]; !seen {
			order = append(order, line.blockHash)
		}

		byBlock[line.blockHash] = append(byBlock[line.blockHash], line.txID)
	}

	result := &repairUnminedResult{}

	// mined holds every transaction of a main-chain block whose record is now mined: those marked
	// here and those found already mined. Block assembly should hold none of them.
	var mined []chainhash.Hash

	for _, blockHash := range order {
		if err := ctx.Err(); err != nil {
			return errors.NewContextCanceledError("stopped after %d transaction(s) marked", result.Marked, err)
		}

		txIDs := byBlock[blockHash]

		info, reason := repairUnminedBlock(ctx, chain, blockHash)
		if reason != "" {
			result.BlockRefused += len(txIDs)
			_, _ = fmt.Fprintf(out, "REFUSED   block %s: %s (%d transaction(s) left alone)\n", blockHash, reason, len(txIDs))

			continue
		}

		toMark := make([]*chainhash.Hash, 0, len(txIDs))

		for i := range txIDs {
			txID := txIDs[i]

			state, err := unminedRecordState(ctx, store, &txID)

			switch {
			case err != nil:
				result.Failed++
				_, _ = fmt.Fprintf(out, "ERROR     %s: %v\n", txID, err)
			case state != "":
				if state == "not_found" {
					result.NotFound++
				} else {
					result.AlreadyMined++
					mined = append(mined, txID)
				}

				_, _ = fmt.Fprintf(out, "SKIPPED   %s: %s\n", txID, state)
			default:
				toMark = append(toMark, &txID)
			}
		}

		for start := 0; start < len(toMark); start += repairUnminedBatch {
			chunk := toMark[start:min(start+repairUnminedBatch, len(toMark))]

			if checkOnly {
				result.Marked += len(chunk)
				continue
			}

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
				mined = append(mined, *hash)
			}
		}

		_, _ = fmt.Fprintf(out, "BLOCK     %s height %d id %d: %d of %d transaction(s) %s\n", blockHash, info.BlockHeight, info.BlockID, len(toMark), len(txIDs), markVerb(checkOnly))
	}

	if remover != nil && !checkOnly && len(mined) > 0 {
		if err := removeFromBlockAssembly(ctx, remover, mined, removeRate, result, out); err != nil {
			return err
		}
	}

	_, _ = fmt.Fprintf(out, "%d line(s): %d %s, %d already mined, %d not found, %d in a refused block, %d failed; %d held by block assembly, %d removed, %d removals failed\n",
		len(lines), result.Marked, markVerb(checkOnly), result.AlreadyMined, result.NotFound, result.BlockRefused, result.Failed, result.Held, result.Removed, result.RemoveFailed)

	if result.Failed > 0 || result.BlockRefused > 0 || result.RemoveFailed > 0 {
		return errors.NewProcessingError("%d line(s) failed, %d in a refused block, %d removal(s) failed", result.Failed, result.BlockRefused, result.RemoveFailed)
	}

	return nil
}

func markVerb(checkOnly bool) string {
	if checkOnly {
		return "would be marked"
	}

	return "marked"
}

// repairUnminedBlock returns the mined write for a block on the main chain, or why the block is refused.
func repairUnminedBlock(ctx context.Context, chain repairUnminedChain, blockHash chainhash.Hash) (utxostore.MinedBlockInfo, string) {
	callCtx, cancel := context.WithTimeout(ctx, repairUnminedTimeout)
	defer cancel()

	_, meta, err := chain.GetBlockHeader(callCtx, &blockHash)
	if err != nil || meta == nil {
		return utxostore.MinedBlockInfo{}, fmt.Sprintf("not found (%v)", err)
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
// block id, otherwise why it is left alone.
func unminedRecordState(ctx context.Context, store utxostore.Store, txID *chainhash.Hash) (string, error) {
	callCtx, cancel := context.WithTimeout(ctx, repairUnminedTimeout)
	defer cancel()

	data, err := store.Get(callCtx, txID, fields.BlockIDs, fields.UnminedSince)
	if err != nil {
		if errors.Is(err, errors.ErrTxNotFound) {
			return "not_found", nil
		}

		return "", err
	}

	if len(data.BlockIDs) > 0 {
		return "has_block_ids", nil
	}

	if data.UnminedSince == 0 {
		return "no_unmined_mark", nil
	}

	return "", nil
}

// removeFromBlockAssembly asks block assembly to drop each of mined that it holds, at most rate a
// second. Asking only for held transactions keeps block assembly's remove list from collecting
// entries no block will ever clear.
func removeFromBlockAssembly(ctx context.Context, remover txRemover, mined []chainhash.Hash, rate int, result *repairUnminedResult, out io.Writer) error {
	callCtx, cancel := context.WithTimeout(ctx, repairUnminedTimeout)
	heldList, err := remover.GetTransactionHashes(callCtx)

	cancel()

	if err != nil {
		return errors.NewServiceError("failed to read block assembly's transactions", err)
	}

	held := make(map[string]struct{}, len(heldList))
	for _, hash := range heldList {
		held[hash] = struct{}{}
	}

	hashes := make([]chainhash.Hash, 0)

	for _, hash := range mined {
		if _, ok := held[hash.String()]; ok {
			hashes = append(hashes, hash)
		}
	}

	result.Held = len(hashes)
	_, _ = fmt.Fprintf(out, "BLOCKASM  holds %d transaction(s), %d of them mined per the file\n", len(heldList), len(hashes))

	ticker := time.NewTicker(time.Second / time.Duration(rate))
	defer ticker.Stop()

	for i := range hashes {
		select {
		case <-ctx.Done():
			_, _ = fmt.Fprintf(out, "STOPPED   removal after %d of %d\n", i, len(hashes))
			return nil
		case <-ticker.C:
		}

		callCtx, cancel := context.WithTimeout(ctx, repairUnminedTimeout)
		err := remover.RemoveTx(callCtx, &hashes[i])

		cancel()

		if err != nil {
			result.RemoveFailed++
			_, _ = fmt.Fprintf(out, "ERROR     remove %s from block assembly: %v\n", hashes[i], err)

			continue
		}

		result.Removed++
	}

	return nil
}
