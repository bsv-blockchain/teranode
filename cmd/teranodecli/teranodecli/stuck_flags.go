package teranodecli

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/cmd/rewindblockchain/rewindblockchain"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lanereader"
)

const clearStuckFlagsLongHelp = `Clears the locked and creating flags a transaction's records were left with when the path that
normally clears them failed: the unlock after block assembly takes a transaction, the end of a
multi-record create (a full disk, or a process killed at the wrong moment). A record left creating
refuses every spend of its outputs, block validation's included; one left locked refuses this node's
own mempool and legacy-relay spends. Until now the next block's mined write was the only repair.

Give one transaction with --tx, or every transaction of a block, its coinbase included, with
--block. For each transaction the command checks, then clears both flags on every record that has
one (pages first, the master last), or names what blocked the clear:

  not_mined           the transaction is not mined on the main chain as the command judges it
                      (below); nothing is cleared before it is, which is the node's normal rule
  creation_lock_held  a process holds the transaction's creation lock, so its create may still
                      be running; try again once the lock's TTL (at most 300 s) has passed. With
                      aerospike_useDefaultPolicies on, the lock has no TTL and does not expire
  conflict_lock_held  on SQL, conflict resolution has locked the transaction
  create_first        on Aerospike, the record is creating with an attempt token, or rolling back.
                      Its inputs may be unspent, and its creating flag is what keeps its outputs
                      from being spent beside them, so this command is not the repair for it. The
                      node ends the attempt itself, and there is no command to run. While the
                      chain advances, the mined write's pre-flight and the pruner's creating sweep
                      end it. A block that finds the record at one of its own transactions ends it
                      each time the node tries that block, which needs no chain advance. That
                      block can wait for the spend lease of a crashed attempt to go stale, which
                      takes twice utxostore_spendRollbackTimeout. One record is not ended that
                      way: a conflict mark that stopped at a spender with no record leaves it
                      creating and conflicting, and such a block is refused until other blocks
                      advance the chain or free-spent-output frees the output that spender holds
  not_found           the store has no record of the transaction
  no_position, not_ready, not_loaded
                      at utxostore_laneMigration rows or lanes: the transaction has no lane
                      position, the lane index did not load, or a lane row it needs could not be
                      read back from the blockchain service
  changed             a record kept changing between the check and the clear

"Mined on the main chain" is judged by the utxostore_laneMigration step: from the record's mined
block list at off and shadow, and from the lane rows at rows and lanes, which this build refuses
at start, for the node and for this command alike. At rows and lanes the command's lane index
starts from the lane floors the blockchain database holds, or folds every lane row from genesis
when it holds none, so a transaction mined long ago is judged by its lane's floor. On SQL and utxoset the clear of a stuck transaction holds its rows' write locks from
its locked read to its write. On Aerospike each flagged record's write expects the generation the
check read; a write that finds another fails, and the clear reads and judges the transaction again.

A creating record with no attempt token was not written by a create-first attempt, so no healer of
one reaches it, and this command does clear it. The create_first refusal above is about the tokened
record of an attempt that has not ended.

It also warns, without refusing the clear, about a page record the master counts that does not exist
and about an externally stored transaction whose raw data is missing from the blob store. It never
finishes a create: a missing page stays missing, a retried create no longer rebuilds it, and a spend
of its outputs fails as not found. On Aerospike the clear writes only the two flags. On the SQL
store it is the store's own unlock, which also recomputes the row's delete-at height.

--check-only reports what it would clear and clears nothing. The command can run beside a running
node. It exits 1 when a transaction it was asked to clear is refused, not found or fails.`

// clearStuckFlagsTimeout bounds one transaction's check and clear.
const clearStuckFlagsTimeout = 30 * time.Second

// clearStuckFlagsIndexWait bounds the wait for the lane index's first load at rows and lanes.
const clearStuckFlagsIndexWait = 2 * time.Minute

type clearStuckFlagsFlags struct {
	tx        *string
	block     *string
	checkOnly *bool
}

// validate refuses a command line without exactly one of --tx and --block, or whose hash does not
// parse, before the command connects to anything.
func (f *clearStuckFlagsFlags) validate() error {
	if (*f.tx == "") == (*f.block == "") {
		return errors.NewInvalidArgumentError("give exactly one of --tx and --block")
	}

	_, _, err := f.hashes()

	return err
}

// hashes parses --tx or --block, whichever is given; the other is nil.
func (f *clearStuckFlagsFlags) hashes() (tx, block *chainhash.Hash, err error) {
	if *f.tx != "" {
		if tx, err = chainhash.NewHashFromStr(*f.tx); err != nil {
			return nil, nil, errors.NewInvalidArgumentError("--tx is not a transaction id", err)
		}

		return tx, nil, nil
	}

	if block, err = chainhash.NewHashFromStr(*f.block); err != nil {
		return nil, nil, errors.NewInvalidArgumentError("--block is not a block hash", err)
	}

	return nil, block, nil
}

func registerClearStuckFlagsFlags(fs *flag.FlagSet) *clearStuckFlagsFlags {
	return &clearStuckFlagsFlags{
		tx:        fs.String("tx", "", "Transaction id to check and clear"),
		block:     fs.String("block", "", "Block hash: check and clear every transaction of the block"),
		checkOnly: fs.Bool("check-only", false, "Report what would be cleared and clear nothing"),
	}
}

// chainTipJudge gives the store the chain's tip before each judgement. The command opens the store
// without a blockchain listener, so it starts at height 0, and the SQL store's clear recomputes a
// delete-at height from it. A judgement comes only for a transaction with a stuck flag, just before
// its clear, so a run over a large block that outlasts several blocks still clears from the live tip.
type chainTipJudge struct {
	utxostore.StuckFlagJudge
	chain blockchain.ClientI
	store utxostore.Store
}

// MinedOnMainChain implements utxostore.StuckFlagJudge.
func (j chainTipJudge) MinedOnMainChain(ctx context.Context, state *utxostore.StuckFlagState) (bool, string, error) {
	if err := setStoreChainTip(ctx, j.chain, j.store); err != nil {
		return false, "", err
	}

	return j.StuckFlagJudge.MinedOnMainChain(ctx, state)
}

// clearStuckFlagsCommand is the command's name on the teranode-cli command line.
const clearStuckFlagsCommand = "clear-stuck-flags"

// setStoreChainTip gives the store the chain's tip.
func setStoreChainTip(ctx context.Context, chain blockchain.ClientI, store utxostore.Store) error {
	height, medianTime, err := chain.GetBestHeightAndTime(ctx)
	if err != nil {
		return errors.NewServiceError("failed to read the chain tip", err)
	}

	if err = store.SetBlockState(height, medianTime); err != nil {
		return errors.NewStorageError("failed to set the UTXO store's chain tip", err)
	}

	return nil
}

// clearStuckFlagsExecute opens the blockchain client and the UTXO store and runs the command.
func clearStuckFlagsExecute(logger ulogger.Logger, tSettings *settings.Settings, f *clearStuckFlagsFlags, out io.Writer) func(args []string) error {
	return func(args []string) error {
		if err := f.validate(); err != nil {
			return err
		}

		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		chain, err := blockchain.NewClient(ctx, logger, tSettings, clearStuckFlagsCommand)
		if err != nil {
			return errors.NewServiceError("failed to connect to the blockchain service", err)
		}

		store, err := utxofactory.NewStore(ctx, logger, tSettings, clearStuckFlagsCommand, false)
		if err != nil {
			return errors.NewStorageError("failed to open the UTXO store", err)
		}

		defer func() {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer closeCancel()

			_ = store.Close(closeCtx)
		}()

		return runClearStuckFlags(ctx, logger, tSettings, f, chain, store, func() (blob.Store, error) {
			return rewindblockchain.NewSubtreeStore(logger, tSettings)
		}, out)
	}
}

// runClearStuckFlags runs the command over an open blockchain client and UTXO store.
func runClearStuckFlags(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, f *clearStuckFlagsFlags, chain blockchain.ClientI, store utxostore.Store, openSubtrees func() (blob.Store, error), out io.Writer) error {
	judge, err := clearStuckFlagsJudge(ctx, logger, tSettings, chain)
	if err != nil {
		return err
	}

	judge = chainTipJudge{StuckFlagJudge: judge, chain: chain, store: store}

	// Before the first read too: the utxoset store's first read of a transaction picks its partitions
	// from the store's height, which is 0 until it is given one.
	if err = setStoreChainTip(ctx, chain, store); err != nil {
		return err
	}

	targets, err := clearStuckFlagsTargets(ctx, f, chain, openSubtrees)
	if err != nil {
		return err
	}

	return clearStuckFlagsFrom(ctx, store, judge, targets, *f.checkOnly, out)
}

// stuckFlagTargets hands the transactions to check to each, a batch at a time, and stops at each's
// first error.
type stuckFlagTargets func(each func(txIDs []chainhash.Hash) error) error

// clearStuckFlagsTargets returns the transactions to check: the one --tx names, or every transaction
// of the --block, one subtree at a time. The subtree store is opened only for --block.
func clearStuckFlagsTargets(ctx context.Context, f *clearStuckFlagsFlags, chain blockchain.ClientI, openSubtrees func() (blob.Store, error)) (stuckFlagTargets, error) {
	txHash, blockHash, err := f.hashes()
	if err != nil {
		return nil, err
	}

	if txHash != nil {
		return func(each func([]chainhash.Hash) error) error { return each([]chainhash.Hash{*txHash}) }, nil
	}

	subtrees, err := openSubtrees()
	if err != nil {
		return nil, err
	}

	return func(each func([]chainhash.Hash) error) error {
		return blockTxIDs(ctx, chain, subtrees, blockHash, each)
	}, nil
}

// clearStuckFlagsJudge returns the judge for the node's lane migration step. At rows and lanes it
// starts a lane index over the blockchain service and waits for its first load.
func clearStuckFlagsJudge(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, chain blockchain.ClientI) (utxostore.StuckFlagJudge, error) {
	step := tSettings.UtxoStore.LaneMigration
	if step != settings.LaneMigrationRows && step != settings.LaneMigrationLanes {
		return utxostore.NewStuckFlagJudge(step, chain, nil), nil
	}

	reader := lanereader.Start(ctx, logger, tSettings, chain)

	waitCtx, cancel := context.WithTimeout(ctx, clearStuckFlagsIndexWait)
	defer cancel()

	for reader.Snapshot() == nil {
		select {
		case <-waitCtx.Done():
			return nil, errors.NewServiceUnavailableError("the lane index did not load within %s", clearStuckFlagsIndexWait)
		case <-time.After(time.Second):
		}
	}

	return utxostore.NewStuckFlagJudge(step, chain, waitingLaneRows{ctx: ctx, reader: reader}), nil
}

// waitingLaneRows is the lane index of a one-shot run, which starts with nothing cached: a position in
// a row spilled past the index's budget waits for that row's read rather than answering not_loaded,
// which every run would otherwise answer again.
type waitingLaneRows struct {
	ctx    context.Context
	reader *lanereader.Reader
}

// MinedOnMainChain implements utxostore.LaneRowLookup.
func (w waitingLaneRows) MinedOnMainChain(pos uint64) (bool, string) {
	return w.reader.MinedOnMainChainWait(w.ctx, pos)
}

// stuckFlagBatch is the most transactions --block reads from a subtree file before checking them.
var stuckFlagBatch = 10_000

// blockTxIDs hands each the block's coinbase, then each subtree's transactions in batches of at most
// stuckFlagBatch, so neither the block nor a subtree is held whole. It fails when the subtrees hand
// out a different number of transactions from the block's count, after checking the ones it read.
func blockTxIDs(ctx context.Context, chain blockchain.ClientI, subtrees blob.Store, blockHash *chainhash.Hash, each func([]chainhash.Hash) error) error {
	block, err := chain.GetBlock(ctx, blockHash)
	if err != nil {
		return errors.NewServiceError("failed to read block %s", blockHash.String(), err)
	}

	var handed uint64

	if block.CoinbaseTx != nil {
		if err = each([]chainhash.Hash{*block.CoinbaseTx.TxIDChainHash()}); err != nil {
			return err
		}

		handed++
	}

	for _, subtreeHash := range block.Subtrees {
		n, subtreeErr := subtreeTxIDs(ctx, subtrees, subtreeHash, each)
		if subtreeErr != nil {
			return errors.NewProcessingError("block %s", blockHash.String(), subtreeErr)
		}

		handed += n
	}

	if handed != block.TransactionCount {
		return errors.NewProcessingError("block %s: its subtrees and coinbase hold %d transactions, the block %d", blockHash.String(), handed, block.TransactionCount)
	}

	return nil
}

// subtreeTxIDs hands each the subtree file's transactions, a batch at a time, without the coinbase
// placeholder, and returns how many it handed out.
func subtreeTxIDs(ctx context.Context, subtrees blob.Store, subtreeHash *chainhash.Hash, each func([]chainhash.Hash) error) (uint64, error) {
	reader, err := subtrees.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
	if err != nil {
		if errors.Is(err, errors.ErrNotFound) {
			return 0, errors.NewProcessingError("subtree %s is not in the subtree store", subtreeHash.String())
		}

		return 0, errors.NewProcessingError("failed to open subtree %s", subtreeHash.String(), err)
	}

	defer func() { _ = reader.Close() }()

	var header [subtreeHeaderBytes]byte
	if _, err = io.ReadFull(reader, header[:]); err != nil {
		return 0, errors.NewProcessingError("subtree %s is shorter than its header", subtreeHash.String(), err)
	}

	if root := chainhash.Hash(header[:chainhash.HashSize]); root != *subtreeHash {
		return 0, errors.NewProcessingError("subtree file %s holds subtree %s", subtreeHash.String(), root.String())
	}

	count := binary.LittleEndian.Uint64(header[subtreeNodeCountOffset:])

	var (
		handed uint64
		node   [subtreeNodeBytes]byte
		batch  []chainhash.Hash
	)

	for i := uint64(0); i < count; i++ {
		if _, err = io.ReadFull(reader, node[:]); err != nil {
			short := errors.NewProcessingError("subtree %s is shorter than its node count %d", subtreeHash.String(), count, err)

			// The transactions read before the end are checked first.
			if len(batch) > 0 {
				if eachErr := each(batch); eachErr != nil {
					return handed, eachErr
				}

				handed += uint64(len(batch))
			}

			return handed, short
		}

		if hash := chainhash.Hash(node[:chainhash.HashSize]); !hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			batch = append(batch, hash)
		}

		if len(batch) == stuckFlagBatch || (i == count-1 && len(batch) > 0) {
			if err = each(batch); err != nil {
				return handed, err
			}

			handed += uint64(len(batch))
			batch = nil
		}
	}

	return handed, nil
}

// clearStuckFlagsFrom checks and clears each transaction targets hands out, batch by batch, prints one
// line for each that had a flag, a warning or an error, then a summary, and returns an error when any
// was refused, not found or failed. An error reading the targets, or the run's context ending, stops
// the run after the transactions before it.
func clearStuckFlagsFrom(ctx context.Context, store utxostore.Store, judge utxostore.StuckFlagJudge, targets stuckFlagTargets, checkOnly bool, out io.Writer) error {
	var total, cleared, wouldClear, refused, failed, clean int

	err := targets(func(txIDs []chainhash.Hash) error {
		for _, txID := range txIDs {
			// A store whose reads take no context, such as Aerospike's, would otherwise run on.
			if ctx.Err() != nil {
				return errors.NewProcessingError("stopped before %s", txID.String(), ctx.Err())
			}

			total++

			txCtx, cancel := context.WithTimeout(ctx, clearStuckFlagsTimeout)
			result, err := utxostore.CheckAndClearStuckFlags(txCtx, store, judge, txID, utxostore.StuckFlagOptions{Caller: "cli", CheckOnly: checkOnly})
			cancel()

			if err != nil {
				var partly string
				if result != nil {
					partly = describePartlyCleared(result.Cleared)
				}

				_, _ = fmt.Fprintf(out, "ERROR     %s: %v%s\n", txID.String(), err, partly)

				failed++

				if ctx.Err() != nil {
					return errors.NewProcessingError("stopped at %s", txID.String(), err)
				}

				continue
			}

			for _, warning := range result.Warnings {
				_, _ = fmt.Fprintf(out, "WARNING   %s: %s\n", txID.String(), describeStuckFlagWarning(warning))
			}

			switch {
			case result.Refusal == utxostore.StuckFlagCheckOnly:
				wouldClear++

				_, _ = fmt.Fprintf(out, "WOULD     %s: would clear %s\n", txID.String(), describeStuckRecords(result.State.StuckRecords()))
			case result.Refusal != "":
				refused++

				_, _ = fmt.Fprintf(out, "REFUSED   %s: %s%s%s\n", txID.String(), result.Refusal, describePartlyCleared(result.Cleared), describeStillStuck(result.StillSet))
			case len(result.Cleared) > 0:
				cleared++

				_, _ = fmt.Fprintf(out, "CLEARED   %s: %s\n", txID.String(), describeStuckRecords(result.Cleared))
			default:
				clean++
			}
		}

		return nil
	})

	// The totals print even when the run stops early, since the transactions before the stop were
	// checked and may have been cleared.
	_, _ = fmt.Fprintf(out, "\n%d transaction(s): %d cleared, %d would clear, %d refused, %d failed, %d with no flag\n",
		total, cleared, wouldClear, refused, failed, clean)

	if err != nil {
		return err
	}

	if refused > 0 || failed > 0 {
		return errors.NewProcessingError("%d transaction(s) not cleared, %d failed", refused, failed)
	}

	return nil
}

// describeStuckRecords names each record's flags, such as "locked on the master, creating on page 2".
func describeStuckRecords(records []utxostore.StuckFlagRecord) string {
	parts := make([]string, 0, len(records))

	for _, r := range records {
		var flags []string
		if r.Locked {
			flags = append(flags, utxostore.StuckFlagLocked)
		}

		if r.Creating {
			flags = append(flags, utxostore.StuckFlagCreating)
		}

		where := "the master"
		if r.Index > 0 {
			where = fmt.Sprintf("page %d", r.Index)
		}

		parts = append(parts, strings.Join(flags, " and ")+" on "+where)
	}

	return strings.Join(parts, ", ")
}

// describePartlyCleared names the records a refused clear had already written: on Aerospike, pages
// cleared before the master changed and the fresh judgement refused.
func describePartlyCleared(cleared []utxostore.StuckFlagRecord) string {
	if len(cleared) == 0 {
		return ""
	}

	return " (already cleared: " + describeStuckRecords(cleared) + ")"
}

// describeStillStuck names the records a refusal left set.
func describeStillStuck(records []utxostore.StuckFlagRecord) string {
	if len(records) == 0 {
		return ""
	}

	return " (still set: " + describeStuckRecords(records) + ")"
}

func describeStuckFlagWarning(warning string) string {
	switch warning {
	case utxostore.StuckFlagMissingPage:
		return "a page record the master counts does not exist; it stays missing and a spend of its outputs fails as not found"
	case utxostore.StuckFlagMissingRawData:
		return "the transaction is stored externally and the blob store has neither its transaction nor its outputs file"
	default:
		return warning
	}
}
