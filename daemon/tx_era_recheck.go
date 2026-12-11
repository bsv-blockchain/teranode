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

// newTxEraRechecker returns block assembly's TxRechecker, or nil on a network the script engine
// does not know, where block assembly keeps no era and so has nothing to recheck. For each batch
// it reads the transactions with one store call and their parents' outputs with another, as the
// validator does, then checks each transaction at blockHeight on a bounded pool: coinbase
// maturity and finality (validator.CheckStoredTxAtHeight), then scripts and policy. It runs in
// block assembly's process, so it needs no validator service.
func newTxEraRechecker(logger ulogger.Logger, tSettings *settings.Settings, utxoStore utxo.Store) blockassembly.TxRechecker {
	if _, _, ok := txrules.EraBounds(tSettings.ChainCfgParams, 0); !ok {
		return nil
	}

	txValidator := validator.NewTxValidator(logger, tSettings)
	workers := runtime.GOMAXPROCS(0)

	return func(ctx context.Context, hashes []chainhash.Hash, blockHeight uint32) ([]error, error) {
		verdicts := make([]error, len(hashes))

		txs, err := readTxsToRecheck(ctx, utxoStore, hashes, verdicts)
		if err != nil {
			return nil, err
		}

		answers, err := readParentOutputs(ctx, utxoStore, txs)
		if err != nil {
			return nil, err
		}

		parents, parentVerdicts, err := validator.BatchInputParents(ctx, utxoStore, nonNil(txs))
		if err != nil {
			return nil, err
		}

		// The next block's parent is the tip, so the tip's median time is what the next block's
		// finality is judged against; before CSV a block's own time is, which is about now.
		opts := validator.NewDefaultOptions()
		opts.SkipPolicyChecks = true
		opts.CandidateParentMedianTime = utxoStore.GetBlockState().MedianTime
		opts.CandidateBlockTime = uint32(time.Now().Unix()) //nolint:gosec // seconds since 1970 fit a uint32 until 2106

		check := eraRecheck{tSettings: tSettings, txValidator: txValidator, opts: opts, blockHeight: blockHeight}

		g, gCtx := errgroup.WithContext(ctx)
		g.SetLimit(workers)

		n := 0

		for i, tx := range txs {
			if tx == nil {
				continue
			}

			txAnswers, txParents, parentVerdict := answers[i], parents[n], parentVerdicts[n]
			n++

			g.Go(func() error {
				if gCtx.Err() != nil {
					return gCtx.Err()
				}

				verdict, checkErr := check.tx(tx, txAnswers, txParents, parentVerdict)
				verdicts[i] = verdict

				return checkErr
			})
		}

		if err = g.Wait(); err != nil {
			return nil, err
		}

		return verdicts, nil
	}
}

// readTxsToRecheck reads the stored bodies of hashes, in order, with one store call. A
// transaction the store does not hold gets its verdict in verdicts and a nil slot.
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
			return nil, errors.NewProcessingError("[txEraRechecker][%s] failed to read the transaction", item.Hash, item.Err)
		case item.Err != nil || item.Data == nil || item.Data.Tx == nil:
			verdicts[i] = errors.NewTxNotFoundError("[txEraRechecker][%s] the store holds no transaction body", item.Hash)
		default:
			// a copy: extending its inputs must not change a body the store may share
			txs[i] = item.Data.Tx.Clone()
		}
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

// eraRecheck is what one batch's checks share: the rules and the height they run at.
type eraRecheck struct {
	tSettings   *settings.Settings
	txValidator *validator.TxValidator
	opts        *validator.Options
	blockHeight uint32
}

// tx checks one transaction at blockHeight. It returns the verdict, nil when the transaction is
// valid there, or err when the check itself failed. parentVerdict is BatchInputParents' verdict.
func (c eraRecheck) tx(tx *bt.Tx, answers []utxo.ParentOutput, parents []validator.InputParent, parentVerdict error) (verdict, err error) {
	utxoHeights, err := validator.ApplyParentOutputs(tx, answers)
	if err != nil {
		if errors.Is(err, errors.ErrProcessing) {
			return nil, err
		}

		return err, nil
	}

	if parentVerdict != nil {
		return parentVerdict, nil
	}

	if err = validator.CheckStoredTxAtHeight(tx, parents, c.blockHeight, c.tSettings, c.opts); err != nil {
		if errors.Is(err, errors.ErrProcessing) {
			return nil, err
		}

		return err, nil
	}

	return c.txValidator.ValidateTransaction(tx, c.blockHeight, utxoHeights, validator.NewDefaultOptions()), nil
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
