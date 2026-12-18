package daemon

import (
	"context"
	"runtime"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/txrules"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"golang.org/x/sync/errgroup"
)

// The recheck reads a batch in groups, each read, checked and released before the next is read,
// so it holds at most about txEraRecheckReadBytes of transactions and parent outputs at once: the
// bytes a group read, with each input's parent script, set the size of the next. The first group
// is txEraRecheckFirstGroup transactions; no group is smaller than one transaction.
const (
	txEraRecheckReadBytes  = 64 << 20
	txEraRecheckFirstGroup = 8
	txEraRecheckMaxGroup   = 1024
)

// chainMedianTimes is what the recheck reads from the blockchain service: for BIP68, the median
// time past of main-chain heights and whether a block is on the main chain; and at
// utxostore_laneMigration lanes, a block's height by ID (validator.LaneCoinbaseHeights).
type chainMedianTimes interface {
	validator.BlockByID
	GetMedianTimePastForHeights(ctx context.Context, heights []uint32) ([]uint32, error)
	GetBlockHeader(ctx context.Context, blockHash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	CheckBlockIsInCurrentChain(ctx context.Context, blockIDs []uint32) (bool, error)
}

// newTxEraRechecker returns block assembly's TxRechecker, or nil on a network the script engine
// does not know, where block assembly keeps no era and so has nothing to recheck. For each group
// of a batch it reads the transactions with one store call and their parents' outputs and
// metadata with two more, as the validator does, then checks each transaction at the block given
// on a bounded pool: coinbase maturity and finality (validator.CheckStoredTxAtHeight), scripts and
// policy, and BIP68 where it applies, with coin times from chain. It runs in block assembly's
// process, so it needs no validator service.
func newTxEraRechecker(logger ulogger.Logger, tSettings *settings.Settings, utxoStore utxo.Store, chain chainMedianTimes) blockassembly.TxRechecker {
	if _, _, ok := txrules.EraBounds(tSettings.ChainCfgParams, 0); !ok {
		return nil
	}

	r := &eraRechecker{
		tSettings:      tSettings,
		utxoStore:      utxoStore,
		chain:          chain,
		coinbaseHeight: validator.LaneCoinbaseHeights(tSettings, chain),
		txValidator:    validator.NewTxValidator(logger, tSettings),
		workers:        runtime.GOMAXPROCS(0),
		readBytes:      txEraRecheckReadBytes,
	}

	return r.recheck
}

// eraRechecker is what every batch's checks share.
type eraRechecker struct {
	tSettings *settings.Settings
	utxoStore utxo.Store
	chain     chainMedianTimes
	// coinbaseHeight is validator.LaneCoinbaseHeights: nil until utxostore_laneMigration lanes.
	coinbaseHeight validator.BlockHeightOf
	txValidator    validator.TxValidatorI
	workers        int
	// readBytes is the group budget, txEraRecheckReadBytes outside tests.
	readBytes int
}

// eraCheck is one transaction of a group, ready to check: its slot in the group and what was read
// for it.
type eraCheck struct {
	slot        int
	tx          *bt.Tx
	parents     []validator.InputParent
	utxoHeights []uint32
	// coinTimes is each input's coin time for BIP68, set only while BIP68 applies.
	coinTimes []uint32
	// fault is set when its coin times could not be established.
	fault error
}

// recheck is the TxRechecker. A read or check that fails for one transaction is a processing error
// in its verdict; only a failed store or blockchain call, or ctx, fails the batch.
func (r *eraRechecker) recheck(ctx context.Context, hashes []chainhash.Hash, at blockassembly.TxRecheckAt) ([]error, error) {
	verdicts := make([]error, len(hashes))
	group := txEraRecheckFirstGroup

	for start := 0; start < len(hashes); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		end := min(start+group, len(hashes))

		read, err := r.recheckGroup(ctx, hashes[start:end], verdicts[start:end], at)
		if err != nil {
			return nil, err
		}

		group = nextRecheckGroup(read, end-start, r.readBytes)
		start = end
	}

	return verdicts, nil
}

// nextRecheckGroup returns how many transactions the next group reads, after one of n read bytes:
// as many as fit budget at the same bytes per transaction, from 1 to txEraRecheckMaxGroup.
func nextRecheckGroup(read, n, budget int) int {
	perTx := max(read/max(n, 1), 1)

	return min(max(budget/perTx, 1), txEraRecheckMaxGroup)
}

// recheckGroup checks the transactions of hashes, writing their verdicts, and returns how many
// bytes it read.
func (r *eraRechecker) recheckGroup(ctx context.Context, hashes []chainhash.Hash, verdicts []error, at blockassembly.TxRecheckAt) (int, error) {
	txs, read, err := readTxsToRecheck(ctx, r.utxoStore, hashes, verdicts)
	if err != nil {
		return 0, err
	}

	answers, answerBytes, err := readParentOutputs(ctx, r.utxoStore, txs)
	if err != nil {
		return 0, err
	}

	read += answerBytes

	parents, parentVerdicts, err := validator.BatchInputParents(ctx, r.utxoStore, nonNil(txs), r.coinbaseHeight)
	if err != nil {
		return 0, err
	}

	checks := make([]eraCheck, 0, len(parents))
	n := 0

	for i, tx := range txs {
		if tx == nil {
			continue
		}

		txParents, parentVerdict := parents[n], parentVerdicts[n]
		n++

		utxoHeights, applyErr := validator.ApplyParentOutputs(tx, answers[i])

		if verdicts[i] = firstVerdict(applyErr, parentVerdict); verdicts[i] == nil {
			checks = append(checks, eraCheck{slot: i, tx: tx, parents: txParents, utxoHeights: utxoHeights})
		}
	}

	if err = r.coinTimes(ctx, checks, at); err != nil {
		return 0, err
	}

	// finality is judged against the tip's median time from CSV on, and before it against the
	// block's own time, which is about now
	opts := validator.NewDefaultOptions()
	opts.SkipPolicyChecks = true
	opts.CandidateParentMedianTime = at.ParentMedianTime
	opts.CandidateBlockTime = uint32(time.Now().Unix()) //nolint:gosec // seconds since 1970 fit a uint32 until 2106

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(r.workers)

	for _, c := range checks {
		g.Go(func() error {
			if gCtx.Err() != nil {
				return gCtx.Err()
			}

			verdicts[c.slot] = r.check(c, at, opts)

			return nil
		})
	}

	if err = g.Wait(); err != nil {
		return 0, err
	}

	return read, nil
}

// firstVerdict returns the first processing error of errs, or else the first error: a read fault
// on any input wins over a missing parent on another, which is a verdict.
func firstVerdict(errs ...error) error {
	var first error

	for _, err := range errs {
		switch {
		case err == nil:
		case errors.Is(err, errors.ErrProcessing):
			return err
		case first == nil:
			first = err
		}
	}

	return first
}

// check checks one transaction at the block given, and returns its verdict: nil when valid there,
// a processing error when the check itself failed.
func (r *eraRechecker) check(c eraCheck, at blockassembly.TxRecheckAt, opts *validator.Options) error {
	if c.fault != nil {
		return c.fault
	}

	if err := validator.CheckStoredTxAtHeight(c.tx, c.parents, at.Height, r.tSettings, opts); err != nil {
		return err
	}

	if err := r.txValidator.ValidateTransaction(c.tx, at.Height, c.utxoHeights, validator.NewDefaultOptions()); err != nil {
		return checkFault(err)
	}

	if c.coinTimes == nil {
		return nil
	}

	// an unmined parent is in the same block, as the validator reads it for BIP68
	utxoHeights := validator.UnconfirmedParentsAtHeight(c.utxoHeights, at.Height)

	return checkFault(r.txValidator.ValidateBIP68(c.tx, at.Height, utxoHeights, c.coinTimes, at.ParentMedianTime))
}

// checkFault returns err as a verdict, except an invalid argument, which is the check's own
// failure (a height it could not convert) rather than one of the transaction: a processing error.
func checkFault(err error) error {
	if err != nil && errors.Is(err, errors.ErrInvalidArgument) && !errors.Is(err, errors.ErrProcessing) {
		return errors.NewProcessingError("[txEraRechecker] the check failed", err)
	}

	return err
}

// bip68Active reports whether BIP68 applies to a block at height, as the validator has it: from
// CSV until Genesis.
func (r *eraRechecker) bip68Active(height uint32) bool {
	params := r.tSettings.ChainCfgParams

	return height >= params.CSVHeight && height < params.GenesisActivationHeight
}

// coinTimes sets, while BIP68 applies at the block given, each input's coin time on checks: the
// median time past of the main-chain height its parent was mined at, read with one call, or the
// tip's for a parent at or above the block's height (unmined), as the validator has them. The
// heights are read by height from the main chain, so the tip must be on it, as the validator's MTP
// store must hold the candidate's base: otherwise the batch fails and the reload is retried. A
// height from CSV on with no median time is a fault for the transactions spending from it.
func (r *eraRechecker) coinTimes(ctx context.Context, checks []eraCheck, at blockassembly.TxRecheckAt) error {
	if !r.bip68Active(at.Height) || len(checks) == 0 {
		return nil
	}

	heights, index := coinHeights(checks, at.Height)

	var mtps []uint32

	if len(heights) > 0 {
		var err error
		if mtps, err = r.mainChainMedianTimes(ctx, heights, at); err != nil {
			return err
		}
	}

	csvHeight := r.tSettings.ChainCfgParams.CSVHeight

	for k := range checks {
		c := &checks[k]
		c.coinTimes = make([]uint32, len(c.utxoHeights))

		for i, h := range c.utxoHeights {
			switch {
			case h >= at.Height:
				c.coinTimes[i] = at.ParentMedianTime
			case mtps[index[h]] == 0 && h >= csvHeight:
				c.fault = errors.NewProcessingError("[txEraRechecker][%s] no median time past for height %d, where input %d's parent was mined", c.tx.TxIDChainHash(), h, i)
			default:
				c.coinTimes[i] = mtps[index[h]]
			}
		}
	}

	return nil
}

// mainChainMedianTimes reads the median time past of heights from the main chain, and checks that
// the tip at is built on is on it, so they are the tip's chain's.
func (r *eraRechecker) mainChainMedianTimes(ctx context.Context, heights []uint32, at blockassembly.TxRecheckAt) ([]uint32, error) {
	if r.chain == nil {
		return nil, errors.NewProcessingError("[txEraRechecker] BIP68 applies at height %d and no median times can be read", at.Height)
	}

	mtps, err := r.chain.GetMedianTimePastForHeights(ctx, heights)
	if err != nil {
		return nil, errors.NewProcessingError("[txEraRechecker] failed to read the median time past of %d heights", len(heights), err)
	}

	if len(mtps) != len(heights) {
		return nil, errors.NewProcessingError("[txEraRechecker] %d median times for %d heights", len(mtps), len(heights))
	}

	_, meta, err := r.chain.GetBlockHeader(ctx, &at.TipHash)
	if err != nil {
		return nil, errors.NewProcessingError("[txEraRechecker] failed to read the tip %s", at.TipHash.String(), err)
	}

	onChain, err := r.chain.CheckBlockIsInCurrentChain(ctx, []uint32{meta.ID})
	if err != nil {
		return nil, errors.NewProcessingError("[txEraRechecker] failed to check the tip %s is on the main chain", at.TipHash.String(), err)
	}

	if !onChain {
		return nil, errors.NewProcessingError("[txEraRechecker] the tip %s is not on the main chain, whose median times were read", at.TipHash.String())
	}

	return mtps, nil
}

// coinHeights returns the distinct heights below height that the parents of checks were mined
// at, and the index of each in them.
func coinHeights(checks []eraCheck, height uint32) ([]uint32, map[uint32]int) {
	index := make(map[uint32]int)

	var heights []uint32

	for _, c := range checks {
		for _, h := range c.utxoHeights {
			if _, ok := index[h]; !ok && h < height {
				index[h] = len(heights)
				heights = append(heights, h)
			}
		}
	}

	return heights, index
}

// readTxsToRecheck reads the stored bodies of hashes, in order, with one store call, and returns
// them without their inputs' parent outputs, which ApplyParentOutputs sets, and the bytes read. A
// transaction the store does not hold gets TX_NOT_FOUND in verdicts and a nil slot. One whose read
// failed, or whose body is missing or is not the transaction asked for, gets a processing error.
func readTxsToRecheck(ctx context.Context, utxoStore utxo.Store, hashes []chainhash.Hash, verdicts []error) ([]*bt.Tx, int, error) {
	items := make([]*utxo.UnresolvedMetaData, len(hashes))
	for i, hash := range hashes {
		items[i] = &utxo.UnresolvedMetaData{Hash: hash, Idx: i, Fields: []fields.FieldName{fields.Tx}}
	}

	if err := utxoStore.BatchDecorate(ctx, items, fields.Tx); err != nil {
		return nil, 0, errors.NewProcessingError("[txEraRechecker] failed to read %d transactions", len(hashes), err)
	}

	txs := make([]*bt.Tx, len(hashes))
	read := 0

	for i, item := range items {
		switch {
		case errors.Is(item.Err, errors.ErrTxNotFound):
			verdicts[i] = errors.NewTxNotFoundError("[txEraRechecker][%s] the store holds no such transaction", item.Hash)
		case item.Err != nil:
			verdicts[i] = errors.NewProcessingError("[txEraRechecker][%s] failed to read the transaction", item.Hash, item.Err)
		case item.Data == nil || item.Data.Tx == nil:
			verdicts[i] = errors.NewProcessingError("[txEraRechecker][%s] the store gave no transaction body", item.Hash)
		case !item.Data.Tx.TxIDChainHash().IsEqual(&item.Hash):
			verdicts[i] = errors.NewProcessingError("[txEraRechecker][%s] the store gave the body of %s", item.Hash, item.Data.Tx.TxIDChainHash())
		default:
			read += extendedSize(item.Data.Tx)
			txs[i] = withoutParentOutputs(item.Data.Tx)
		}

		// only the copy is kept
		item.Data = nil
	}

	return txs, read, nil
}

// extendedSize is the size of tx with each input's parent script, as the store read it.
func extendedSize(tx *bt.Tx) int {
	size := tx.Size()

	for _, input := range tx.Inputs {
		if input.PreviousTxScript != nil {
			size += len(*input.PreviousTxScript)
		}
	}

	return size
}

// withoutParentOutputs is a copy of tx whose inputs carry no parent output. tx is the store's,
// possibly a cached body others read, so it is not changed; the copy shares its scripts and
// outputs, which the checks only read.
func withoutParentOutputs(tx *bt.Tx) *bt.Tx {
	out := &bt.Tx{Version: tx.Version, LockTime: tx.LockTime, Outputs: tx.Outputs, Inputs: make([]*bt.Input, len(tx.Inputs))}

	for i, input := range tx.Inputs {
		in := *input
		in.PreviousTxScript = nil
		in.PreviousTxSatoshis = 0
		out.Inputs[i] = &in
	}

	return out
}

// readParentOutputs reads every input's parent output of txs with one store call, and returns
// them per transaction, in input order, and the bytes of their scripts.
func readParentOutputs(ctx context.Context, utxoStore utxo.Store, txs []*bt.Tx) ([][]utxo.ParentOutput, int, error) {
	var outpoints []utxo.Outpoint

	for _, tx := range txs {
		if tx == nil {
			continue
		}

		for _, input := range tx.Inputs {
			outpoints = append(outpoints, utxo.Outpoint{TxID: *input.PreviousTxIDChainHash(), Vout: input.PreviousTxOutIndex})
		}
	}

	answers := make([][]utxo.ParentOutput, len(txs))
	if len(outpoints) == 0 {
		return answers, 0, nil
	}

	stored, err := utxoStore.ParentOutputsForValidation(ctx, outpoints)
	if err != nil {
		return nil, 0, errors.NewProcessingError("[txEraRechecker] failed to read %d parent outputs", len(outpoints), err)
	}

	if len(stored) != len(outpoints) {
		return nil, 0, errors.NewProcessingError("[txEraRechecker] store returned %d parent outputs for %d outpoints", len(stored), len(outpoints))
	}

	read := 0

	for _, answer := range stored {
		if answer.LockingScript != nil {
			read += len(*answer.LockingScript)
		}
	}

	next := 0

	for i, tx := range txs {
		if tx == nil {
			continue
		}

		answers[i] = stored[next : next+len(tx.Inputs)]
		next += len(tx.Inputs)
	}

	return answers, read, nil
}

// nonNil returns the transactions of txs that are not nil, in order.
func nonNil(txs []*bt.Tx) []*bt.Tx {
	out := make([]*bt.Tx, 0, len(txs))

	for _, tx := range txs {
		if tx != nil {
			out = append(out, tx)
		}
	}

	return out
}
