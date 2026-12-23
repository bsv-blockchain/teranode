package daemon

import (
	"context"
	"math"
	"runtime"
	"slices"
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
// next is read. Before it reads any of them it bounds what each group will read (readBounds,
// recheckGroupEnd), from the transactions' own sizes and their parents' sizes, which a metadata
// read gives: a group holds transactions whose reads add up to at most txEraRecheckReadBytes, and
// at most txEraRecheckMaxGroup of them. One whose read alone is larger, or cannot be bounded, is
// read alone: no more than the validator read to validate it. Every store call asks for at most
// validator.MaxBatchReadKeys keys.
const (
	txEraRecheckReadBytes = 64 << 20
	txEraRecheckMaxGroup  = 1024
)

// unknownReadBound is the saturated read bound: a group that reaches it holds one transaction.
const unknownReadBound = math.MaxUint64

// coinTimeSpanHeaders is the most headers one read of coin times asks for.
const coinTimeSpanHeaders = 2016

// chainMedianTimes is what the recheck reads from the blockchain service: for BIP68, main-chain
// headers by height and whether a block is an ancestor of the tip; and at utxostore_laneMigration
// lanes, a block's height by ID (validator.LaneCoinbaseHeights).
type chainMedianTimes interface {
	validator.BlockByID
	GetBlockHeadersByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
	CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error)
}

// newTxEraRechecker returns block assembly's TxRechecker, or nil on a network the script engine
// does not know, where block assembly keeps no era and so has nothing to recheck. For each group
// of a batch it reads the transactions with one store call and their parents' outputs and
// metadata with two more, as the validator does, then checks each transaction at the block given
// on a bounded pool: coinbase maturity and finality (validator.CheckStoredTxAtHeight), scripts and
// policy, and BIP68 where it applies, with coin times from the tip's chain. It runs in block assembly's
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

	// a transaction whose parent's size could not be read is not read
	toRead := make([]int, 0, len(txs))

	for i := range bounds {
		if bounds[i].fault != nil {
			verdicts[i] = bounds[i].fault
			continue
		}

		toRead = append(toRead, i)
	}

	coins := &coinTimeReader{r: r, at: at}

	for start := 0; start < len(toRead); {
		if beat != nil {
			beat()
		}

		if err = ctx.Err(); err != nil {
			return nil, err
		}

		end := recheckGroupEnd(bounds, toRead[start:], r.readBytes) + start

		hashes := make([]chainhash.Hash, end-start)
		groupVerdicts := make([]error, end-start)

		for j := range hashes {
			hashes[j] = txs[toRead[start+j]].Hash
		}

		if err = r.recheckGroup(ctx, hashes, groupVerdicts, at, coins); err != nil {
			return nil, err
		}

		for j, verdict := range groupVerdicts {
			verdicts[toRead[start+j]] = verdict
		}

		start = end
	}

	return verdicts, nil
}

// txReadBound is what a transaction's check reads, as known before it reads any of it: its own
// size, and per parent its size and the outputs it spends. unbounded is set when that cannot be
// known (no size, no inpoints, or a parent's size the store does not have), fault when a parent's
// size could not be read.
type txReadBound struct {
	own       uint64
	parents   []parentSpend
	unbounded bool
	fault     error
}

// parentSpend is one parent of a transaction: its size, 0 when the store does not hold it, and
// the outputs of it the transaction spends.
type parentSpend struct {
	hash  chainhash.Hash
	size  uint64
	vouts []uint32
}

// readBounds returns, per transaction, its txReadBound. It reads its parents' sizes with
// metadata-only store calls of at most validator.MaxBatchReadKeys keys, keeping only the sizes.
func (r *eraRechecker) readBounds(ctx context.Context, txs []blockassembly.TxToRecheck) ([]txReadBound, error) {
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

	sizes := make([]parentSize, len(items))

	for start := 0; start < len(items); start += validator.MaxBatchReadKeys {
		chunk := items[start:min(start+validator.MaxBatchReadKeys, len(items))]

		if err := r.utxoStore.BatchDecorate(ctx, chunk, fields.SizeInBytes); err != nil {
			return nil, errors.NewProcessingError("[txEraRechecker] failed to read the sizes of %d parents", len(chunk), err)
		}

		for j, item := range chunk {
			sizes[start+j] = readParentSize(item)
			// only the size is kept
			item.Data = nil
		}
	}

	bounds := make([]txReadBound, len(txs))
	for i, tx := range txs {
		bounds[i] = boundTx(tx, sizes, index)
	}

	return bounds, nil
}

// parentSize is what the size read of one parent gave.
type parentSize struct {
	size  uint64
	known bool
	err   error
}

// readParentSize is the parentSize of one answer: 0 when the store does not hold the parent.
func readParentSize(item *utxo.UnresolvedMetaData) parentSize {
	switch {
	case item.Err == nil && item.Data == nil, errors.Is(item.Err, errors.ErrTxNotFound):
		return parentSize{known: true}
	case item.Err != nil:
		return parentSize{err: item.Err}
	default:
		return parentSize{size: item.Data.SizeInBytes, known: item.Data.SizeInBytes > 0}
	}
}

// boundTx is the txReadBound of tx, given its parents' sizes.
func boundTx(tx blockassembly.TxToRecheck, sizes []parentSize, index map[chainhash.Hash]int) txReadBound {
	if tx.Size == 0 || tx.Inpoints == nil {
		return txReadBound{unbounded: true}
	}

	b := txReadBound{own: tx.Size, parents: make([]parentSpend, len(tx.Inpoints.ParentTxHashes))}

	for p, parent := range tx.Inpoints.ParentTxHashes {
		ps := sizes[index[parent]]

		switch {
		case ps.err != nil:
			b.fault = errors.NewProcessingError("[txEraRechecker][%s] failed to read the size of parent %s", tx.Hash, parent, ps.err)
			return b
		case !ps.known:
			b.unbounded = true
		}

		vouts, err := tx.Inpoints.GetParentVoutsAtIndex(p)
		if err != nil {
			b.unbounded = true
		}

		b.parents[p] = parentSpend{hash: parent, size: ps.size, vouts: vouts}
	}

	return b
}

// readGroup adds up what a group's checks read. A transaction reads its own body, and per input
// one output of a parent twice: in the parent output read, and as the parent script the store's
// body may carry. The outputs of one parent together are no larger than the parent, so the group
// is charged, per parent, twice its size times the most times any one output of it is spent in
// the group (once, unless transactions in the group conflict).
type readGroup struct {
	total  uint64
	spends map[chainhash.Hash]*outputSpends
}

// outputSpends counts the spends of each output of one parent in a group, and the most of any.
type outputSpends struct {
	count map[uint32]uint64
	most  uint64
}

// add adds b's reads to the group, and returns the group's total.
func (g *readGroup) add(b *txReadBound) uint64 {
	if g.spends == nil {
		g.spends = make(map[chainhash.Hash]*outputSpends)
	}

	g.total = addBound(g.total, b.own)

	for _, p := range b.parents {
		spends := g.spends[p.hash]
		if spends == nil {
			spends = &outputSpends{count: make(map[uint32]uint64, len(p.vouts))}
			g.spends[p.hash] = spends
		}

		for _, vout := range p.vouts {
			spends.count[vout]++

			if n := spends.count[vout]; n > spends.most {
				g.total = addBound(g.total, mulBound(2, mulBound(p.size, n-spends.most)))
				spends.most = n
			}
		}
	}

	return g.total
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

// recheckGroupEnd returns how many of the transactions toRead (indexes in bounds) the next group
// holds: as many as fit budget together, at most txEraRecheckMaxGroup, and at least one. One that
// cannot be bounded goes alone.
func recheckGroupEnd(bounds []txReadBound, toRead []int, budget uint64) int {
	var g readGroup

	n := 0

	for n < len(toRead) && n < txEraRecheckMaxGroup {
		b := &bounds[toRead[n]]

		if b.unbounded {
			if n == 0 {
				n++
			}

			break
		}

		if g.add(b) > budget && n > 0 {
			break
		}

		n++
	}

	return n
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
// there for a lock or a maturity a later block can reach, with the lowest height it may be valid
// at when that is known.
func (r *eraRechecker) check(c eraCheck, at blockassembly.TxRecheckAt, opts *validator.Options) error {
	if c.fault != nil {
		return c.fault
	}

	if err := validator.CheckStoredTxAtHeight(c.tx, c.parents, at.Height, r.tSettings, opts); err != nil {
		switch {
		case errors.Is(err, errors.ErrProcessing):
			return err
		case errors.Is(err, errors.ErrTxCoinbaseImmature):
			return blockassembly.NewRecheckLaterErrorFrom(err, r.maturityHeight(c.parents))
		case errors.Is(err, errors.ErrNonFinal):
			return blockassembly.NewRecheckLaterErrorFrom(err, lockTimeHeight(c.tx))
		default:
			return err
		}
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
	if err == nil || errors.Is(err, errors.ErrProcessing) {
		return err
	}

	return blockassembly.NewRecheckLaterErrorFrom(err, relativeLockHeight(c.tx, utxoHeights))
}

// maturityHeight is the lowest height every coinbase parent of parents is mature at.
func (r *eraRechecker) maturityHeight(parents []validator.InputParent) uint32 {
	maturity := uint32(r.tSettings.ChainCfgParams.CoinbaseMaturity) //nolint:gosec // a small count

	var height uint32

	for _, parent := range parents {
		if parent.IsCoinbase {
			height = max(height, parent.Height+maturity)
		}
	}

	return height
}

// lockTimeHeight is the lowest height tx's lock time is met at when it is a height, 0 when it is
// a time (util.ValidLockTime: final once the height passes it).
func lockTimeHeight(tx *bt.Tx) uint32 {
	if tx.LockTime >= txLockTimeThreshold {
		return 0
	}

	return tx.LockTime + 1
}

// txLockTimeThreshold is where a lock time stops being a height and becomes a time.
const txLockTimeThreshold = 500_000_000

// relativeLockHeight is the lowest height every height-based relative lock of tx is met at, its
// inputs' parents mined at utxoHeights (the validator's rule: from the parent's height plus the
// lock). A time-based lock adds nothing; it is checked again on each block.
func relativeLockHeight(tx *bt.Tx, utxoHeights []uint32) uint32 {
	var height uint32

	for i, input := range tx.Inputs {
		if tx.Version < 2 || input.SequenceNumber&validator.SequenceLockTimeDisableFlag != 0 ||
			input.SequenceNumber&validator.SequenceLockTimeTypeFlag != 0 || i >= len(utxoHeights) {
			continue
		}

		height = max(height, utxoHeights[i]+input.SequenceNumber&validator.SequenceLockTimeMask)
	}

	return height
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
// time-based relative lock reads one, as the validator has it: for a parent mined at h, the median
// of the timestamps of the 11 blocks below h (fewer near genesis), worked out from headers, never
// read from the stored median_time_past, which the store saves as 0 below CSVHeight; for a parent
// not mined yet (in the same block), the tip's median time. Headers are read by main-chain height,
// in spans each checked to be one chain and an ancestor of the tip the block is built on, so the
// times are the tip's chain's whatever the main chain does meanwhile. Each height is read once a
// call. A coin time it cannot establish is a fault for the transactions that need it, not for the
// batch.
type coinTimeReader struct {
	r  *eraRechecker
	at blockassembly.TxRecheckAt
	// times has the coin time of each height read, faults why one could not be.
	times  map[uint32]uint32
	faults map[uint32]error
}

// set marks checks for BIP68 while it applies, and sets their coin times. It returns an error only
// when ctx ended.
func (ct *coinTimeReader) set(ctx context.Context, checks []eraCheck) error {
	if !ct.r.bip68Active(ct.at.Height) {
		return nil
	}

	ct.read(ctx, ct.heightsToRead(checks))

	if err := ctx.Err(); err != nil {
		return err
	}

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

			if h >= ct.at.Height {
				c.coinTimes[i] = ct.at.ParentMedianTime
				continue
			}

			mtp, ok := ct.times[h]
			if !ok {
				c.fault = noCoinTime(c.tx, i, h, ct.faults[h])
				break
			}

			c.coinTimes[i] = mtp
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

// heightsToRead returns, in ascending order, the heights below the block whose coin times checks
// need and that this call has not tried to read yet, each once.
func (ct *coinTimeReader) heightsToRead(checks []eraCheck) []uint32 {
	want := make(map[uint32]struct{})

	var heights []uint32

	for _, c := range checks {
		for i, input := range c.tx.Inputs {
			h := c.utxoHeights[i]
			if !timeLocked(c.tx, input) || h >= ct.at.Height {
				continue
			}

			_, read := ct.times[h]
			_, failed := ct.faults[h]

			if _, ok := want[h]; !ok && !read && !failed {
				want[h] = struct{}{}
				heights = append(heights, h)
			}
		}
	}

	slices.Sort(heights)

	return heights
}

// coinTimeSpan is one read of headers, heights lo to hi, and the coin heights it gives times for.
type coinTimeSpan struct {
	lo, hi  uint32
	heights []uint32
}

// coinTimeWindow is the heights of the blocks whose timestamps give the coin time of h: the 11
// below it, or all of them nearer genesis. h is at least 1.
func coinTimeWindow(h uint32) (lo, hi uint32) {
	return h - min(h, medianTimeBlocks), h - 1
}

// medianTimeBlocks is how many blocks a median time past covers.
const medianTimeBlocks = 11

// coinTimeSpans groups heights, ascending, into spans of headers to read: windows that overlap or
// touch share one, of at most coinTimeSpanHeaders headers.
func coinTimeSpans(heights []uint32) []coinTimeSpan {
	var spans []coinTimeSpan

	for _, h := range heights {
		lo, hi := coinTimeWindow(h)

		if n := len(spans); n > 0 && lo <= spans[n-1].hi+1 && hi-spans[n-1].lo < coinTimeSpanHeaders {
			spans[n-1].hi = max(spans[n-1].hi, hi)
			spans[n-1].heights = append(spans[n-1].heights, h)

			continue
		}

		spans = append(spans, coinTimeSpan{lo: lo, hi: hi, heights: []uint32{h}})
	}

	return spans
}

// read reads the coin times of heights, ascending, into times, and why one could not be into
// faults. Height 0 has no block below it, and no coin time.
func (ct *coinTimeReader) read(ctx context.Context, heights []uint32) {
	if len(heights) == 0 {
		return
	}

	if ct.times == nil {
		ct.times = make(map[uint32]uint32, len(heights))
		ct.faults = make(map[uint32]error)
	}

	if heights[0] == 0 {
		ct.faults[0] = errors.NewProcessingError("[txEraRechecker] no block below height 0")
		heights = heights[1:]
	}

	for _, span := range coinTimeSpans(heights) {
		timestamps, err := ct.readSpan(ctx, span)

		for _, h := range span.heights {
			if err != nil {
				ct.faults[h] = err
				continue
			}

			lo, hi := coinTimeWindow(h)
			ct.times[h] = medianTimestamp(timestamps[lo-span.lo : hi-span.lo+1])
		}
	}
}

// readSpan reads the timestamps of the headers at heights span.lo to span.hi of the tip's chain.
func (ct *coinTimeReader) readSpan(ctx context.Context, span coinTimeSpan) ([]uint32, error) {
	if ct.r.chain == nil {
		return nil, errors.NewProcessingError("[txEraRechecker] BIP68 applies at height %d and no headers can be read", ct.at.Height)
	}

	headers, metas, err := ct.r.chain.GetBlockHeadersByHeight(ctx, span.lo, span.hi)
	if err != nil {
		return nil, errors.NewProcessingError("[txEraRechecker] failed to read the headers at heights %d to %d", span.lo, span.hi, err)
	}

	if n := int(span.hi-span.lo) + 1; len(headers) != n || len(metas) != n {
		return nil, errors.NewProcessingError("[txEraRechecker] %d headers for heights %d to %d", len(headers), span.lo, span.hi)
	}

	timestamps := make([]uint32, len(headers))

	for k, header := range headers {
		if metas[k].Height != span.lo+uint32(k) || k > 0 && !header.HashPrevBlock.IsEqual(headers[k-1].Hash()) { //nolint:gosec // k < 2016
			return nil, errors.NewProcessingError("[txEraRechecker] the headers at heights %d to %d are not one chain", span.lo, span.hi)
		}

		timestamps[k] = header.Timestamp
	}

	if err = ct.checkOnTipChain(ctx, headers[len(headers)-1], metas[len(metas)-1]); err != nil {
		return nil, err
	}

	return timestamps, nil
}

// checkOnTipChain checks the block of header is on the chain of the tip the block is built on: the
// tip, an ancestor of it, or genesis.
func (ct *coinTimeReader) checkOnTipChain(ctx context.Context, header *model.BlockHeader, meta *model.BlockHeaderMeta) error {
	hash := header.Hash()

	switch {
	case hash.IsEqual(&ct.at.TipHash):
		return nil
	case meta.Height == 0:
		if !hash.IsEqual(ct.r.tSettings.ChainCfgParams.GenesisHash) {
			return errors.NewProcessingError("[txEraRechecker] the block at height 0 is not genesis")
		}

		return nil
	}

	onTipChain, err := ct.r.chain.CheckBlockIsAncestorOfBlock(ctx, []uint32{meta.ID}, &ct.at.TipHash)
	if err != nil {
		return errors.NewProcessingError("[txEraRechecker] failed to check block %s is an ancestor of the tip %s", hash, ct.at.TipHash.String(), err)
	}

	if !onTipChain {
		return errors.NewProcessingError("[txEraRechecker] block %s at height %d is not an ancestor of the tip %s", hash, meta.Height, ct.at.TipHash.String())
	}

	return nil
}

// medianTimestamp is the median of timestamps as model.CalculateMedianTimestamp picks it: the
// middle one after sorting, the upper middle for an even count.
func medianTimestamp(timestamps []uint32) uint32 {
	sorted := slices.Clone(timestamps)
	slices.Sort(sorted)

	return sorted[len(sorted)/2]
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

// readParentOutputs reads every input's parent output of txs, with store calls of at most
// validator.MaxBatchReadKeys outpoints, and returns them per transaction, in input order.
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

	stored := make([]utxo.ParentOutput, 0, len(outpoints))

	for start := 0; start < len(outpoints); start += validator.MaxBatchReadKeys {
		chunk := outpoints[start:min(start+validator.MaxBatchReadKeys, len(outpoints))]

		answers, err := utxoStore.ParentOutputsForValidation(ctx, chunk)
		if err != nil {
			return nil, errors.NewProcessingError("[txEraRechecker] failed to read %d parent outputs", len(chunk), err)
		}

		if len(answers) != len(chunk) {
			return nil, errors.NewProcessingError("[txEraRechecker] store returned %d parent outputs for %d outpoints", len(answers), len(chunk))
		}

		stored = append(stored, answers...)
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
