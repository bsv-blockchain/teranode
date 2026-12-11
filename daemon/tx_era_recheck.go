package daemon

import (
	"context"
	"runtime"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/txrules"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"golang.org/x/sync/errgroup"
)

// pastMedianTimes reads the median time past of main-chain heights, as the blockchain client
// does (blockchain.ClientI.GetMedianTimePastForHeights).
type pastMedianTimes interface {
	GetMedianTimePastForHeights(ctx context.Context, heights []uint32) ([]uint32, error)
}

// newTxEraRechecker returns block assembly's TxRechecker, or nil on a network the script engine
// does not know, where block assembly keeps no era and so has nothing to recheck. For each batch
// it reads the transactions with one store call and their parents' outputs and metadata with two
// more, as the validator does, then checks each transaction at the block given on a bounded
// pool: coinbase maturity and finality (validator.CheckStoredTxAtHeight), scripts and policy, and
// BIP68 where it applies, with coin times from mtps. It runs in block assembly's process, so it
// needs no validator service.
func newTxEraRechecker(logger ulogger.Logger, tSettings *settings.Settings, utxoStore utxo.Store, mtps pastMedianTimes) blockassembly.TxRechecker {
	if _, _, ok := txrules.EraBounds(tSettings.ChainCfgParams, 0); !ok {
		return nil
	}

	r := &eraRechecker{
		tSettings:   tSettings,
		utxoStore:   utxoStore,
		mtps:        mtps,
		txValidator: validator.NewTxValidator(logger, tSettings),
		workers:     runtime.GOMAXPROCS(0),
	}

	return r.recheck
}

// eraRechecker is what every batch's checks share.
type eraRechecker struct {
	tSettings   *settings.Settings
	utxoStore   utxo.Store
	mtps        pastMedianTimes
	txValidator validator.TxValidatorI
	workers     int
}

// eraCheck is one transaction of a batch, ready to check: its slot in the batch and what was read
// for it.
type eraCheck struct {
	slot        int
	tx          *bt.Tx
	parents     []validator.InputParent
	utxoHeights []uint32
	// coinTimes is each input's coin time for BIP68, set only while BIP68 applies.
	coinTimes []uint32
}

// recheck is the TxRechecker. A read or check that fails for one transaction is a processing error
// in its verdict; only a failed store call or ctx fails the batch.
func (r *eraRechecker) recheck(ctx context.Context, hashes []chainhash.Hash, at blockassembly.TxRecheckAt) ([]error, error) {
	verdicts := make([]error, len(hashes))

	txs, err := readTxsToRecheck(ctx, r.utxoStore, hashes, verdicts)
	if err != nil {
		return nil, err
	}

	answers, err := readParentOutputs(ctx, r.utxoStore, txs)
	if err != nil {
		return nil, err
	}

	parents, parentVerdicts, err := validator.BatchInputParents(ctx, r.utxoStore, nonNil(txs))
	if err != nil {
		return nil, err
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
		return nil, err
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
		return nil, err
	}

	return verdicts, nil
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
	if err := validator.CheckStoredTxAtHeight(c.tx, c.parents, at.Height, r.tSettings, opts); err != nil {
		return err
	}

	if err := r.txValidator.ValidateTransaction(c.tx, at.Height, c.utxoHeights, validator.NewDefaultOptions()); err != nil {
		return checkFault(err)
	}

	if c.coinTimes == nil {
		return nil
	}

	return checkFault(r.txValidator.ValidateBIP68(c.tx, at.Height, c.utxoHeights, c.coinTimes, at.ParentMedianTime))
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
// median time past of the height its parent was mined at, read with one call, or the tip's for a
// parent at or above the block's height (unmined), as the validator has them.
func (r *eraRechecker) coinTimes(ctx context.Context, checks []eraCheck, at blockassembly.TxRecheckAt) error {
	if !r.bip68Active(at.Height) {
		return nil
	}

	heights, index := coinHeights(checks, at.Height)

	var mtps []uint32

	if len(heights) > 0 {
		if r.mtps == nil {
			return errors.NewProcessingError("[txEraRechecker] BIP68 applies at height %d and no median times can be read", at.Height)
		}

		var err error
		if mtps, err = r.mtps.GetMedianTimePastForHeights(ctx, heights); err != nil {
			return errors.NewProcessingError("[txEraRechecker] failed to read the median time past of %d heights", len(heights), err)
		}

		if len(mtps) != len(heights) {
			return errors.NewProcessingError("[txEraRechecker] %d median times for %d heights", len(mtps), len(heights))
		}
	}

	for k := range checks {
		c := &checks[k]
		c.coinTimes = make([]uint32, len(c.utxoHeights))

		for i, h := range c.utxoHeights {
			if h >= at.Height {
				c.coinTimes[i] = at.ParentMedianTime
			} else {
				c.coinTimes[i] = mtps[index[h]]
			}
		}
	}

	return nil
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

// readTxsToRecheck reads the stored bodies of hashes, in order, with one store call. A
// transaction the store does not hold, or whose read failed, gets its verdict in verdicts (a
// processing error for a failed read) and a nil slot.
func readTxsToRecheck(ctx context.Context, utxoStore utxo.Store, hashes []chainhash.Hash, verdicts []error) ([]*bt.Tx, error) {
	items := make([]*utxo.UnresolvedMetaData, len(hashes))
	for i, hash := range hashes {
		items[i] = &utxo.UnresolvedMetaData{Hash: hash, Idx: i, Fields: []fields.FieldName{fields.Tx}}
	}

	if err := utxoStore.BatchDecorate(ctx, items, fields.Tx); err != nil {
		return nil, errors.NewProcessingError("[txEraRechecker] failed to read %d transactions", len(hashes), err)
	}

	txs := make([]*bt.Tx, len(hashes))

	for i, item := range items {
		switch {
		case item.Err != nil && !errors.Is(item.Err, errors.ErrTxNotFound):
			verdicts[i] = errors.NewProcessingError("[txEraRechecker][%s] failed to read the transaction", item.Hash, item.Err)
		case item.Err != nil || item.Data == nil || item.Data.Tx == nil:
			verdicts[i] = errors.NewTxNotFoundError("[txEraRechecker][%s] the store holds no transaction body", item.Hash)
		default:
			// a copy: extending its inputs must not change a body the store may share
			txs[i] = item.Data.Tx.Clone()
		}

		// the read body is the store's; only the copy is kept
		item.Data = nil
	}

	return txs, nil
}

// readParentOutputs reads every input's parent output of txs with one store call, and returns
// them per transaction, in input order.
func readParentOutputs(ctx context.Context, utxoStore utxo.Store, txs []*bt.Tx) ([][]utxo.ParentOutput, error) {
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
		return answers, nil
	}

	stored, err := utxoStore.ParentOutputsForValidation(ctx, outpoints)
	if err != nil {
		return nil, errors.NewProcessingError("[txEraRechecker] failed to read %d parent outputs", len(outpoints), err)
	}

	if len(stored) != len(outpoints) {
		return nil, errors.NewProcessingError("[txEraRechecker] store returned %d parent outputs for %d outpoints", len(stored), len(outpoints))
	}

	next := 0

	for i, tx := range txs {
		if tx == nil {
			continue
		}

		answers[i] = stored[next : next+len(tx.Inputs)]
		next += len(tx.Inputs)
	}

	return answers, nil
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
