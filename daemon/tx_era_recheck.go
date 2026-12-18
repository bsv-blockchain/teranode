package daemon

import (
	"context"
	"math"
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

// The recheck reads a call's transactions in groups, each read, checked and released before the
// next is read. Before it reads any of them it bounds what each will read (readBounds), from its
// own size and its parents' sizes, which a metadata read gives: a group holds transactions whose
// bounds add up to at most txEraRecheckReadBytes, and at most txEraRecheckMaxGroup of them. One
// whose bound is larger, or cannot be known, is read alone.
const (
	txEraRecheckReadBytes = 64 << 20
	txEraRecheckMaxGroup  = 1024
)

// unknownReadBound is the read bound of a transaction whose bound cannot be known: it is read alone.
const unknownReadBound = math.MaxUint64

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
	readBytes uint64
}

// eraCheck is one transaction of a group, ready to check: its slot in the group and what was read
// for it.
type eraCheck struct {
	slot        int
	tx          *bt.Tx
	parents     []validator.InputParent
	utxoHeights []uint32
	// bip68 is set while BIP68 applies at the block; coinTimes then has, for each input with a
	// time-based relative lock, its coin time.
	bip68     bool
	coinTimes []uint32
	// fault is set when its coin times could not be established.
	fault error
}

// recheck is the TxRechecker. A read or check that fails for one transaction is a processing error
// in its verdict; only a failed store call, or ctx, fails the batch.
func (r *eraRechecker) recheck(ctx context.Context, txs []blockassembly.TxToRecheck, at blockassembly.TxRecheckAt, beat func()) ([]error, error) {
	verdicts := make([]error, len(txs))

	bounds, err := r.readBounds(ctx, txs)
	if err != nil {
		return nil, err
	}

	coins := &coinTimeReader{r: r, at: at}

	for start := 0; start < len(txs); {
		if beat != nil {
			beat()
		}

		if err = ctx.Err(); err != nil {
			return nil, err
		}

		end := recheckGroupEnd(bounds, start, r.readBytes)

		hashes := make([]chainhash.Hash, end-start)
		for i := range hashes {
			hashes[i] = txs[start+i].Hash
		}

		if err = r.recheckGroup(ctx, hashes, verdicts[start:end], at, coins); err != nil {
			return nil, err
		}

		start = end
	}

	return verdicts, nil
}

// readBounds returns, per transaction, a bound on the bytes its check reads, from its own size and
// its parents' sizes, read with one metadata-only store call: its body, and per input twice its
// parent's size, for the parent output read and the parent script the store's body may carry
// (neither is larger than the parent transaction). A parent the store does not hold reads nothing.
// A bound that cannot be known, a size missing or a parent's that could not be read, is
// unknownReadBound.
func (r *eraRechecker) readBounds(ctx context.Context, txs []blockassembly.TxToRecheck) ([]uint64, error) {
	index := make(map[chainhash.Hash]int)

	var items []*utxo.UnresolvedMetaData

	for _, tx := range txs {
		if tx.Inpoints == nil {
			continue
		}

		for _, parent := range tx.Inpoints.ParentTxHashes {
			if _, ok := index[parent]; !ok {
				index[parent] = len(items)
				items = append(items, &utxo.UnresolvedMetaData{Hash: parent, Idx: len(items), Fields: []fields.FieldName{fields.SizeInBytes}})
			}
		}
	}

	if len(items) > 0 {
		if err := r.utxoStore.BatchDecorate(ctx, items, fields.SizeInBytes); err != nil {
			return nil, errors.NewProcessingError("[txEraRechecker] failed to read the sizes of %d parents", len(items), err)
		}
	}

	parentSizes := make([]uint64, len(items))
	for i, item := range items {
		parentSizes[i] = parentReadBound(item)
	}

	bounds := make([]uint64, len(txs))
	for i, tx := range txs {
		bounds[i] = txReadBound(tx, parentSizes, index)
	}

	return bounds, nil
}

// parentReadBound is the most a read of one output of the parent item can read: its size, 0 when
// the store does not hold it, unknownReadBound when its size is not known.
func parentReadBound(item *utxo.UnresolvedMetaData) uint64 {
	switch {
	case item.Err == nil && item.Data == nil, errors.Is(item.Err, errors.ErrTxNotFound):
		return 0
	case item.Err != nil || item.Data.SizeInBytes == 0:
		return unknownReadBound
	default:
		return item.Data.SizeInBytes
	}
}

// txReadBound is the read bound of tx, given its parents' bounds.
func txReadBound(tx blockassembly.TxToRecheck, parentSizes []uint64, index map[chainhash.Hash]int) uint64 {
	if tx.Size == 0 || tx.Inpoints == nil {
		return unknownReadBound
	}

	bound := tx.Size

	for p, parent := range tx.Inpoints.ParentTxHashes {
		vouts, err := tx.Inpoints.GetParentVoutsAtIndex(p)
		if err != nil {
			return unknownReadBound
		}

		size := parentSizes[index[parent]]
		if size == unknownReadBound {
			return unknownReadBound
		}

		bound = addBound(bound, mulBound(2*size, uint64(len(vouts))))
	}

	return bound
}

// addBound and mulBound are + and * saturating at unknownReadBound.
func addBound(a, b uint64) uint64 {
	if a > unknownReadBound-b {
		return unknownReadBound
	}

	return a + b
}

func mulBound(a, b uint64) uint64 {
	if a != 0 && b > unknownReadBound/a {
		return unknownReadBound
	}

	return a * b
}

// recheckGroupEnd returns where the group starting at start ends: as many transactions as fit
// budget by their bounds, at most txEraRecheckMaxGroup, and at least one.
func recheckGroupEnd(bounds []uint64, start int, budget uint64) int {
	total := bounds[start]
	end := start + 1

	for end < len(bounds) && end-start < txEraRecheckMaxGroup {
		total = addBound(total, bounds[end])
		if total > budget {
			break
		}

		end++
	}

	return end
}

// recheckGroup checks the transactions of hashes, writing their verdicts.
func (r *eraRechecker) recheckGroup(ctx context.Context, hashes []chainhash.Hash, verdicts []error, at blockassembly.TxRecheckAt, coins *coinTimeReader) error {
	txs, err := readTxsToRecheck(ctx, r.utxoStore, hashes, verdicts)
	if err != nil {
		return err
	}

	answers, err := readParentOutputs(ctx, r.utxoStore, txs)
	if err != nil {
		return err
	}

	parents, parentVerdicts, err := validator.BatchInputParents(ctx, r.utxoStore, nonNil(txs), r.coinbaseHeight)
	if err != nil {
		return err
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

	if err = coins.set(ctx, checks); err != nil {
		return err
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

	return g.Wait()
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
// a processing error when the check itself failed, and a RecheckLaterError when it is not valid
// there for a lock or a maturity a later block can reach.
func (r *eraRechecker) check(c eraCheck, at blockassembly.TxRecheckAt, opts *validator.Options) error {
	if c.fault != nil {
		return c.fault
	}

	if err := validator.CheckStoredTxAtHeight(c.tx, c.parents, at.Height, r.tSettings, opts); err != nil {
		return untilLater(err, errors.Is(err, errors.ErrNonFinal) || errors.Is(err, errors.ErrTxCoinbaseImmature))
	}

	if err := r.txValidator.ValidateTransaction(c.tx, at.Height, c.utxoHeights, validator.NewDefaultOptions()); err != nil {
		return checkFault(err)
	}

	if !c.bip68 {
		return nil
	}

	// an unmined parent is in the same block, as the validator reads it for BIP68
	utxoHeights := validator.UnconfirmedParentsAtHeight(c.utxoHeights, at.Height)

	// every refusal of BIP68 is a relative lock not met yet
	err := checkFault(r.txValidator.ValidateBIP68(c.tx, at.Height, utxoHeights, c.coinTimes, at.ParentMedianTime))

	return untilLater(err, true)
}

// untilLater returns the refusal err as a RecheckLaterError when later is set; a processing error,
// or nil, as it is.
func untilLater(err error, later bool) error {
	if err == nil || !later || errors.Is(err, errors.ErrProcessing) {
		return err
	}

	return blockassembly.NewRecheckLaterError(err)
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

// timeLocked reports whether input carries a time-based relative lock under BIP68, the only kind
// that reads a coin time.
func timeLocked(tx *bt.Tx, input *bt.Input) bool {
	return tx.Version >= 2 && input.SequenceNumber&validator.SequenceLockTimeDisableFlag == 0 &&
		input.SequenceNumber&validator.SequenceLockTimeTypeFlag != 0
}

// coinTimeReader sets the coin times of BIP68 for one TxRechecker call. Only an input with a
// time-based relative lock reads one: the median time past of the main-chain height its parent was
// mined at, or the tip's for a parent not mined yet (in the same block), as the validator has
// them. Each height is read once a call, and the tip is checked once to be on the main chain, as
// the validator's MTP store must hold the candidate's base. A coin time it cannot establish (the
// tip off the main chain, a failed read, no median time for a height from CSV on) is a fault for
// the transactions that need it, not for the batch.
type coinTimeReader struct {
	r    *eraRechecker
	at   blockassembly.TxRecheckAt
	mtps map[uint32]uint32
	// tipChecked is set once the tip was checked, tipErr to why it cannot be read against.
	tipChecked bool
	tipErr     error
}

// set marks checks for BIP68 while it applies, and sets their coin times. It returns an error only
// when ctx ended.
func (ct *coinTimeReader) set(ctx context.Context, checks []eraCheck) error {
	if !ct.r.bip68Active(ct.at.Height) {
		return nil
	}

	readErr := ct.read(ctx, ct.heightsToRead(checks))
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}

	csvHeight := ct.r.tSettings.ChainCfgParams.CSVHeight

	for k := range checks {
		c := &checks[k]
		c.bip68 = true

		for i, input := range c.tx.Inputs {
			if !timeLocked(c.tx, input) {
				continue
			}

			if c.coinTimes == nil {
				c.coinTimes = make([]uint32, len(c.tx.Inputs))
			}

			h := c.utxoHeights[i]
			mtp, ok := ct.mtps[h]

			switch {
			case h >= ct.at.Height:
				c.coinTimes[i] = ct.at.ParentMedianTime
			case !ok:
				c.fault = noCoinTime(c.tx, i, h, readErr)
			case mtp == 0 && h >= csvHeight:
				c.fault = errors.NewProcessingError("[txEraRechecker][%s] no median time past for height %d, where input %d's parent was mined", c.tx.TxIDChainHash(), h, i)
			default:
				c.coinTimes[i] = mtp
			}
		}
	}

	return nil
}

// noCoinTime is the fault of a transaction whose input i, spending a parent mined at h, has no
// coin time because readErr.
func noCoinTime(tx *bt.Tx, i int, h uint32, readErr error) error {
	if readErr == nil {
		readErr = errors.NewProcessingError("not read")
	}

	return errors.NewProcessingError("[txEraRechecker][%s] no coin time for input %d, whose parent was mined at %d", tx.TxIDChainHash(), i, h, readErr)
}

// heightsToRead returns the heights below the block whose median times checks need and that this
// call has not read yet, each once.
func (ct *coinTimeReader) heightsToRead(checks []eraCheck) []uint32 {
	want := make(map[uint32]struct{})

	var heights []uint32

	for _, c := range checks {
		for i, input := range c.tx.Inputs {
			h := c.utxoHeights[i]
			if !timeLocked(c.tx, input) || h >= ct.at.Height {
				continue
			}

			if _, read := ct.mtps[h]; read {
				continue
			}

			if _, ok := want[h]; !ok {
				want[h] = struct{}{}
				heights = append(heights, h)
			}
		}
	}

	return heights
}

// read reads the median time past of heights from the main chain, once the tip is known to be on
// it, into mtps.
func (ct *coinTimeReader) read(ctx context.Context, heights []uint32) error {
	if len(heights) == 0 {
		return nil
	}

	if !ct.tipChecked {
		ct.tipErr, ct.tipChecked = ct.checkTip(ctx), true
	}

	if ct.tipErr != nil {
		return ct.tipErr
	}

	mtps, err := ct.r.chain.GetMedianTimePastForHeights(ctx, heights)
	if err != nil {
		return errors.NewProcessingError("[txEraRechecker] failed to read the median time past of %d heights", len(heights), err)
	}

	if len(mtps) != len(heights) {
		return errors.NewProcessingError("[txEraRechecker] %d median times for %d heights", len(mtps), len(heights))
	}

	if ct.mtps == nil {
		ct.mtps = make(map[uint32]uint32, len(heights))
	}

	for i, h := range heights {
		ct.mtps[h] = mtps[i]
	}

	return nil
}

// checkTip checks that the tip the block is built on is on the main chain, whose median times are
// read by height.
func (ct *coinTimeReader) checkTip(ctx context.Context) error {
	if ct.r.chain == nil {
		return errors.NewProcessingError("[txEraRechecker] BIP68 applies at height %d and no median times can be read", ct.at.Height)
	}

	_, meta, err := ct.r.chain.GetBlockHeader(ctx, &ct.at.TipHash)
	if err != nil {
		return errors.NewProcessingError("[txEraRechecker] failed to read the tip %s", ct.at.TipHash.String(), err)
	}

	onChain, err := ct.r.chain.CheckBlockIsInCurrentChain(ctx, []uint32{meta.ID})
	if err != nil {
		return errors.NewProcessingError("[txEraRechecker] failed to check the tip %s is on the main chain", ct.at.TipHash.String(), err)
	}

	if !onChain {
		return errors.NewProcessingError("[txEraRechecker] the tip %s is not on the main chain, whose median times are read", ct.at.TipHash.String())
	}

	return nil
}

// readTxsToRecheck reads the stored bodies of hashes, in order, with one store call, and returns
// them without their inputs' parent outputs, which ApplyParentOutputs sets. A transaction the store
// does not hold gets TX_NOT_FOUND in verdicts and a nil slot. One whose read failed, or whose body
// is missing or is not the transaction asked for, gets a processing error.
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
		case errors.Is(item.Err, errors.ErrTxNotFound):
			verdicts[i] = errors.NewTxNotFoundError("[txEraRechecker][%s] the store holds no such transaction", item.Hash)
		case item.Err != nil:
			verdicts[i] = errors.NewProcessingError("[txEraRechecker][%s] failed to read the transaction", item.Hash, item.Err)
		case item.Data == nil || item.Data.Tx == nil:
			verdicts[i] = errors.NewProcessingError("[txEraRechecker][%s] the store gave no transaction body", item.Hash)
		case !item.Data.Tx.TxIDChainHash().IsEqual(&item.Hash):
			verdicts[i] = errors.NewProcessingError("[txEraRechecker][%s] the store gave the body of %s", item.Hash, item.Data.Tx.TxIDChainHash())
		default:
			txs[i] = withoutParentOutputs(item.Data.Tx)
		}

		// only the copy is kept
		item.Data = nil
	}

	return txs, nil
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
