package blockassembly

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

// TxRecheckAt is the block a TxRechecker checks transactions for: the next one, on the tip.
type TxRecheckAt struct {
	Height uint32
	// ParentMedianTime is the median time past of the tip, the next block's parent: finality and
	// BIP68 are judged against it from CSV on.
	ParentMedianTime uint32
	// TipHash is the tip's hash: the checker reads the coin times of BIP68 from the main chain,
	// so it checks the tip is on it.
	TipHash chainhash.Hash
}

// TxToRecheck is one transaction a TxRechecker checks: its hash, its own serialized size and its
// parents. They let the checker bound what it reads for the transaction before it reads any of it.
type TxToRecheck struct {
	Hash chainhash.Hash
	// Size is the transaction's serialized size, without its parents' outputs; 0 when unknown.
	Size uint64
	// Inpoints are the parent outputs it spends; nil when unknown.
	Inpoints *subtree.TxInpoints
}

// TxRechecker checks stored, unmined transactions again, as the validator would accept them in
// the block at: inputs, scripts, policy, coinbase maturity, finality and, where it applies, BIP68.
// verdicts has one entry per transaction: nil when it is valid there, otherwise why not (an
// invalid transaction, a missing parent, or one the store no longer holds). A verdict that is a
// processing error (errors.ErrProcessing) means the check of that one transaction failed, such
// as a read of its record; one that is a RecheckLaterError means it is not valid at this block
// but may be at a later one (a lock or a maturity not reached yet). Neither is remembered: the
// transaction is kept out, and block assembly checks it again later (probeTxEraRetries). err is
// set only when the check of the whole batch failed, such as a store call or ctx; the reload
// running it then fails and is retried. beat, when set, is called between the checker's reads, so
// the reload running it stays alive (issue 1447).
//
// Block assembly mines a transaction without checking it, so one validated under other rules
// than the next block's is kept out of the template (subtreeprocessor.SetTxEra). That includes
// every transaction validated before the tip crosses an activation height and still unmined
// when the first block under the new rules is built. Its recorded height stays under the old
// rules, so without a recheck every later reload keeps it out too, and it is never mined. Block
// assembly cannot import the validator (the validator imports block assembly), so the daemon
// supplies the check.
type TxRechecker func(ctx context.Context, txs []TxToRecheck, at TxRecheckAt, beat func()) (verdicts []error, err error)

// RecheckLaterError is a TxRechecker verdict that holds only for the block checked: the
// transaction is not valid there for a reason the chain's growth can end, such as a relative or
// absolute lock, or a coinbase maturity, not reached yet.
type RecheckLaterError struct {
	Err error
}

// NewRecheckLaterError marks err as a verdict that holds only for the block checked.
func NewRecheckLaterError(err error) *RecheckLaterError {
	return &RecheckLaterError{Err: err}
}

func (e *RecheckLaterError) Error() string { return "not yet: " + e.Err.Error() }

func (e *RecheckLaterError) Unwrap() error { return e.Err }

// IsRecheckLater reports whether verdict is, or wraps, a RecheckLaterError. It walks the chain
// itself: errors.As stops at the first *errors.Error it meets.
func IsRecheckLater(verdict error) bool {
	for err := verdict; err != nil; {
		if _, ok := err.(*RecheckLaterError); ok {
			return true
		}

		wrapper, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}

		err = wrapper.Unwrap()
	}

	return false
}

// A TxRechecker call checks at most txEraRecheckChunk transactions, and no more than
// txEraRecheckChunkBytes of them or txEraRecheckChunkInputs inputs unless one alone is larger.
// The bytes are the transactions' own sizes; the checker bounds what it reads with them, their
// parents' outputs included, itself. Block assembly beats its heartbeat and checks for
// cancellation between calls, and the checker beats it between its reads.
const (
	txEraRecheckChunk       = 1024
	txEraRecheckChunkBytes  = 32 << 20
	txEraRecheckChunkInputs = 16384
)

// defaultTxEraRecheckMinInterval is the default txEraRecheckMinInterval: the least time between
// the end of one reset and a reload asked for by the dequeue (TakeTxEraRecheckRequested), so
// the transactions in flight at an activation height share one reload. It is also the first wait
// before transactions kept out for a fault are checked again (probeTxEraRetries).
const defaultTxEraRecheckMinInterval = 30 * time.Second

// maxTxEraRecheckBackoff caps the wait before transactions kept out for a fault are checked
// again: it doubles from txEraRecheckMinInterval while their checks keep faulting.
const maxTxEraRecheckBackoff = 30 * time.Minute

// WithTxRechecker makes block assembly recheck, under the next block's rules, each unmined
// transaction a reload would keep out for being validated under an earlier era's rules, and
// admit the ones that pass. Without it they stay out.
func WithTxRechecker(r TxRechecker) Option {
	return func(ba *BlockAssembly) {
		ba.txRechecker = r
	}
}

// withTxRechecker is WithTxRechecker for the assembler.
func withTxRechecker(r TxRechecker) BlockAssemblerOption {
	return func(o *blockAssemblerOptions) { o.txRechecker = r }
}

// txEraReload is what the recheck of one reload found, across the batches of a sorted reload.
type txEraReload struct {
	// lo is the era's lowest height and next the height checked at; gen stamps the verdicts the
	// reload meets (subtreeprocessor.TxEraVerdicts). Set by the first batch.
	lo, next, gen uint32
	started       bool
	// below counts the transactions validated below the era.
	below    int
	checked  int
	failed   int
	faulted  int
	later    int
	admitted int
	sample   error
	fault    error
	// retry is every transaction kept out for a fault or a RecheckLaterError, checked again
	// later (probeTxEraRetries).
	retry []TxToRecheck
}

// newTxEraReload starts the recheck record of one reload.
func newTxEraReload() *txEraReload {
	return &txEraReload{}
}

// reloadTxEraRecord returns the recheck record of the reload in progress, which
// loadUnminedTransactions finishes once the whole reload has succeeded, or a record of its own for
// a load that does not run through it.
func (b *BlockAssembler) reloadTxEraRecord() *txEraReload {
	if b.txEraReload != nil {
		return b.txEraReload
	}

	return newTxEraReload()
}

// filterReloadTxEra rechecks the transactions of a reload batch validated under an earlier era's
// rules (recheckOutOfEra), then keeps out of it the ones still under other rules than the next
// block's, and their descendants (subtreeprocessor.FilterUnminedTxEra). heights has one entry per
// transaction, or is nil when no era is set; it is changed in place. rl collects what it found for
// finishTxEraReload.
func (b *BlockAssembler) filterReloadTxEra(ctx context.Context, rl *txEraReload, txs []*utxo.UnminedTransaction, heights []uint32) ([]*utxo.UnminedTransaction, error) {
	passed, err := b.recheckOutOfEra(ctx, rl, txs, heights)
	if err != nil {
		return nil, err
	}

	kept := b.subtreeProcessor.FilterUnminedTxEra(txs, heights)

	// counted after the filter: one that passed can still be kept out for a parent
	for _, tx := range kept {
		if _, ok := passed[tx.Node.Hash]; ok {
			rl.admitted++
		}
	}

	return kept, nil
}

// finishTxEraReload ends the recheck of a reload that completed, every step of it, the start-up
// load included: it logs one summary, forgets the verdicts of transactions the reload did not meet
// below the era, and hands the ones it kept out for a fault or until later to probeTxEraRetries.
func (b *BlockAssembler) finishTxEraReload(rl *txEraReload) {
	if !rl.started {
		b.txEraRetry.Store(nil)
		return
	}

	b.subtreeProcessor.TxEraVerdicts().Prune(rl.lo, rl.gen)

	var retry *txEraRetrySet
	if len(rl.retry) > 0 {
		retry = &txEraRetrySet{lo: rl.lo, txs: rl.retry, faulted: rl.faulted, later: rl.later, tip: rl.next - 1, checked: time.Now()}
	}

	b.txEraRetry.Store(retry)

	if rl.below == 0 {
		return
	}

	b.logger.Infof("[recheckOutOfEra] %d transactions validated under an earlier era than height %d's: %d rechecked now, %d not valid there, %d admitted, %d not valid yet, %d not checked for a fault (first refusal: %v, first fault: %v)",
		rl.below, rl.next, rl.checked, rl.failed, rl.admitted, rl.later, rl.faulted, rl.sample, rl.fault)
}

// recheckOutOfEra rechecks, under the next block's rules, each transaction validated under an
// earlier era's rules (a height below the era), and moves the ones that pass to the next height
// in heights, so FilterUnminedTxEra admits them and, in queue order, their descendants. One that
// fails, or whose check faulted, stays out. A transaction validated above the era, which a reorg
// or reset to a lower tip leaves, is not rechecked: it stays out, as before, until the chain
// crosses its era again. A verdict that holds for the era is remembered
// (subtreeprocessor.TxEraVerdicts); a fault or a RecheckLaterError is not. It returns the
// transactions that passed, or an error when the check of a whole batch failed or ctx ended.
func (b *BlockAssembler) recheckOutOfEra(ctx context.Context, rl *txEraReload, txs []*utxo.UnminedTransaction, heights []uint32) (map[chainhash.Hash]struct{}, error) {
	if b.txRechecker == nil || len(heights) == 0 {
		return nil, nil
	}

	lo, hi, ok := b.subtreeProcessor.TxEra()
	if !ok {
		return nil, nil
	}

	verdicts := b.subtreeProcessor.TxEraVerdicts()
	tipHeader, tip := b.CurrentBlock()

	if !rl.started {
		rl.lo, rl.next, rl.gen, rl.started = lo, txEraRecheckHeight(tip, lo, hi), verdicts.NextGen(lo), true
	}

	passed := make(map[chainhash.Hash]struct{})

	toCheck := b.takeKnownTxEraVerdicts(verdicts, rl, txs, heights, passed)
	if len(toCheck) == 0 {
		return passed, nil
	}

	at, err := b.txEraRecheckAt(ctx, tipHeader, tip, rl.next)
	if err != nil {
		return nil, err
	}

	recheck := make([]TxToRecheck, len(toCheck))
	for j, i := range toCheck {
		recheck[j] = txToRecheck(txs[i])
	}

	for start := 0; start < len(recheck); {
		// Beats per chunk, like the rest of the reload this runs inside (issue 1447).
		b.heartbeat.BeatIfStarted()

		if err = ctx.Err(); err != nil {
			return nil, err
		}

		end := txEraRecheckChunkEnd(recheck, start)

		results, err := b.callTxRechecker(ctx, recheck[start:end], at, b.heartbeat.BeatIfStarted)
		if err != nil {
			return nil, err
		}

		b.recordTxEraVerdicts(verdicts, rl, heights, toCheck[start:end], recheck[start:end], results, passed)
		start = end
	}

	return passed, nil
}

// txEraRecheckAt is the block a recheck checks for: next, on the tip, with the tip's median time.
func (b *BlockAssembler) txEraRecheckAt(ctx context.Context, tipHeader *model.BlockHeader, tip, next uint32) (TxRecheckAt, error) {
	at := TxRecheckAt{Height: next}

	if tipHeader == nil {
		return at, nil
	}

	at.TipHash = *tipHeader.Hash()

	mtp, err := b.ParentMedianTimePast(ctx, tipHeader.Hash())
	if err != nil {
		return at, errors.NewProcessingError("[recheckOutOfEra] median time past of the tip at height %d", tip, err)
	}

	at.ParentMedianTime = mtp

	return at, nil
}

// callTxRechecker runs the TxRechecker on txs, and checks it gave one verdict per transaction.
func (b *BlockAssembler) callTxRechecker(ctx context.Context, txs []TxToRecheck, at TxRecheckAt, beat func()) ([]error, error) {
	results, err := b.txRechecker(ctx, txs, at, beat)
	if err != nil {
		return nil, errors.NewProcessingError("[recheckOutOfEra] error rechecking %d transactions under the rules of height %d", len(txs), at.Height, err)
	}

	if len(results) != len(txs) {
		return nil, errors.NewProcessingError("[recheckOutOfEra] %d verdicts for %d transactions", len(results), len(txs))
	}

	return results, nil
}

// txToRecheck is what a TxRechecker is given of tx.
func txToRecheck(tx *utxo.UnminedTransaction) TxToRecheck {
	return TxToRecheck{Hash: tx.Node.Hash, Size: tx.Node.SizeInBytes, Inpoints: tx.TxInpoints}
}

// txEraRecheckHeight is the height a reload rechecks at: the next one, tip+1. The era's lowest
// height has the same rules as any in it; it stands in when a reset has set the era [lo, hi]
// before the tip it reads.
func txEraRecheckHeight(tip, lo, hi uint32) uint32 {
	if next := tip + 1; next >= lo && next <= hi {
		return next
	}

	return lo
}

// txEraRecheckChunkEnd returns where the chunk of txs starting at start ends: at most
// txEraRecheckChunk transactions, txEraRecheckChunkBytes and txEraRecheckChunkInputs, but always
// at least one transaction.
func txEraRecheckChunkEnd(txs []TxToRecheck, start int) int {
	var size, inputs uint64

	end := start

	for end < len(txs) && end-start < txEraRecheckChunk {
		size += txs[end].Size
		inputs += uint64(inputCount(txs[end].Inpoints)) //nolint:gosec // a count

		if end > start && (size > txEraRecheckChunkBytes || inputs > txEraRecheckChunkInputs) {
			break
		}

		end++
	}

	return end
}

// inputCount returns how many inputs inpoints holds. Its serialized form is a 4-byte count, then
// per parent a 32-byte hash and a 4-byte vout count, then 4 bytes per input.
func inputCount(inpoints *subtree.TxInpoints) int {
	if inpoints == nil {
		return 0
	}

	size, err := inpoints.SerializedSize()
	if err != nil {
		return 0
	}

	return (size - 4 - len(inpoints.ParentTxHashes)*(chainhash.HashSize+4)) / 4
}

// takeKnownTxEraVerdicts applies to txs the verdicts remembered for the era, stamping them as met
// by this reload, counts in rl every transaction validated below it, and returns, by index in txs,
// those with no verdict yet.
func (b *BlockAssembler) takeKnownTxEraVerdicts(verdicts *subtreeprocessor.TxEraVerdicts, rl *txEraReload, txs []*utxo.UnminedTransaction, heights []uint32, passed map[chainhash.Hash]struct{}) []int {
	var toCheck []int

	for i := range min(len(txs), len(heights)) {
		if h := heights[i]; h == 0 || h >= rl.lo {
			continue
		}

		hash := txs[i].Node.Hash
		rl.below++

		ok, seen := verdicts.Mark(rl.lo, rl.gen, hash)

		switch {
		case !seen:
			toCheck = append(toCheck, i)
		case ok:
			heights[i] = rl.next
			passed[hash] = struct{}{}
		default:
			rl.failed++
		}
	}

	return toCheck
}

// txEraVerdict is what block assembly does with a TxRechecker verdict.
type txEraVerdict int

const (
	// txEraPassed: valid; remembered for the era.
	txEraPassed txEraVerdict = iota
	// txEraRefused: not valid under the era's rules; remembered for the era.
	txEraRefused
	// txEraLater: not valid at this block, and may be at a later one; checked again on the next.
	txEraLater
	// txEraFaulted: the check failed; checked again after a backoff.
	txEraFaulted
)

// classifyTxEraVerdict sorts a TxRechecker verdict.
func classifyTxEraVerdict(verdict error) txEraVerdict {
	switch {
	case verdict == nil:
		return txEraPassed
	case errors.Is(verdict, errors.ErrProcessing):
		return txEraFaulted
	case IsRecheckLater(verdict):
		return txEraLater
	default:
		return txEraRefused
	}
}

// recordTxEraVerdicts remembers the verdicts of the transactions of chunk, indexes in heights, for
// the era, and moves the ones that passed to the next height. A fault or a RecheckLaterError is
// not remembered: its transaction goes to rl.retry.
func (b *BlockAssembler) recordTxEraVerdicts(verdicts *subtreeprocessor.TxEraVerdicts, rl *txEraReload, heights []uint32, chunk []int, txs []TxToRecheck, results []error, passed map[chainhash.Hash]struct{}) {
	for j, i := range chunk {
		hash := txs[j].Hash
		verdict := results[j]

		switch classifyTxEraVerdict(verdict) {
		case txEraPassed:
			rl.checked++
			verdicts.Record(rl.lo, rl.gen, hash, true)
			heights[i] = rl.next
			passed[hash] = struct{}{}
		case txEraFaulted:
			rl.faulted++
			rl.retry = append(rl.retry, txs[j])

			if rl.fault == nil {
				rl.fault = verdict
			}

			b.logger.Debugf("[recheckOutOfEra][%s] could not be rechecked under the rules of height %d; kept out until checked again: %v", hash, rl.next, verdict)
		case txEraLater:
			rl.checked++
			rl.later++
			rl.retry = append(rl.retry, txs[j])

			b.logger.Debugf("[recheckOutOfEra][%s] not valid yet under the rules of height %d; kept out until a block arrives: %v", hash, rl.next, verdict)
		default:
			rl.checked++
			rl.failed++
			verdicts.Record(rl.lo, rl.gen, hash, false)

			if rl.sample == nil {
				rl.sample = verdict
			}

			b.logger.Debugf("[recheckOutOfEra][%s] validated at height %d, not valid under the rules of height %d; kept out: %v", hash, heights[i], rl.next, verdict)
		}
	}
}

// txEraRetrySet is what the last completed reload kept out for a fault or until later
// (finishTxEraReload), for probeTxEraRetries; a probe replaces it with what is still kept out.
type txEraRetrySet struct {
	lo  uint32
	txs []TxToRecheck
	// faulted and later count the transactions of txs kept out for a fault and until later.
	faulted, later int
	// tip and checked are the tip and the time txs were last checked at.
	tip     uint32
	checked time.Time
}

// txEraProbeDue reports whether the set is due for another check: one kept out for a fault once
// wait has passed since the last check, one kept out until later once a block has arrived.
func (s *txEraRetrySet) txEraProbeDue(tip uint32, wait time.Duration) bool {
	return s.faulted > 0 && time.Since(s.checked) >= wait || s.later > 0 && tip != s.tip
}

// pollTxEraRecheck runs on the heartbeat tick of the main loop. It takes a request from the
// dequeue (TakeTxEraRecheckRequested), or from a probe that found a verdict for a transaction kept
// out (probeTxEraRetries), and, once txEraRecheckMinInterval has passed since the last reset,
// queues a reset whose reload rechecks the transaction. A request stays pending until a reset
// completes, so a failed one is retried on a later tick. When resetCh is full a reset is already
// queued, and its reload rechecks too. While halted on a deep reorg it waits, as
// requeueRefusedReset does: the halt would refuse the reset. It also starts a probe when one is
// due.
func (b *BlockAssembler) pollTxEraRecheck(ctx context.Context) {
	if b.txRechecker == nil {
		return
	}

	if b.subtreeProcessor.TakeTxEraRecheckRequested() || b.txEraProbeFound.Swap(false) {
		b.txEraRecheckPending = true
	}

	b.startTxEraProbe(ctx)

	if !b.txEraRecheckPending || time.Since(b.lastResetDone) < b.txEraRecheckInterval() || b.DeepReorgHalted() {
		return
	}

	select {
	case b.resetCh <- resetRequest{}:
		b.logger.Infof("[BlockAssembler] resetting to recheck transactions kept out for being validated under an earlier era's rules")
	default:
	}

	// Stamped when queued too, so the next tick does not queue a second one before this ends.
	b.lastResetDone = time.Now()
}

// startTxEraProbe starts probeTxEraRetries when the retry set is due and no probe is running.
func (b *BlockAssembler) startTxEraProbe(ctx context.Context) {
	set := b.txEraRetry.Load()
	if set == nil {
		return
	}

	_, tip := b.CurrentBlock()
	wait := max(b.txEraRecheckInterval(), time.Duration(b.txEraProbeBackoff.Load()))

	if !set.txEraProbeDue(tip, wait) || !b.txEraProbing.CompareAndSwap(false, true) {
		return
	}

	go func() {
		defer b.txEraProbing.Store(false)

		b.probeTxEraRetries(ctx, set)
	}()
}

// probeTxEraRetries checks again the transactions the last reload kept out for a fault or until
// later, outside any reload, so a fault that persists or a lock not met yet costs a check of those
// transactions, not a reset. A verdict that holds for the era is remembered, and asks for a reset
// (txEraProbeFound), whose reload admits the ones that passed and their descendants. The others
// stay in the set for the next probe. While checks keep faulting with no verdict found, the wait
// before the next probe doubles, up to maxTxEraRecheckBackoff.
func (b *BlockAssembler) probeTxEraRetries(ctx context.Context, set *txEraRetrySet) {
	lo, hi, ok := b.subtreeProcessor.TxEra()
	if !ok || lo != set.lo {
		// another era: its reload rechecks them anew
		b.txEraRetry.CompareAndSwap(set, nil)
		return
	}

	next, found, err := b.recheckTxEraRetries(ctx, set, lo, hi)

	stillOut := next
	if len(next.txs) == 0 {
		stillOut = nil
	}

	// a reload completed meanwhile has its own set
	b.txEraRetry.CompareAndSwap(set, stillOut)

	switch {
	case found > 0:
		b.txEraProbeBackoff.Store(0)
		b.txEraProbeFound.Store(true)
	case next.faulted > 0:
		backoff := min(max(2*time.Duration(b.txEraProbeBackoff.Load()), b.txEraRecheckInterval()), maxTxEraRecheckBackoff)
		b.txEraProbeBackoff.Store(int64(backoff))
	}

	if found > 0 || err != nil {
		b.logger.Infof("[recheckOutOfEra] checked again %d transactions kept out: %d have a verdict now, so a reset admits the ones that passed; %d still not valid yet, %d still kept out for a fault (%v)",
			len(set.txs), found, next.later, next.faulted, err)
	}
}

// recheckTxEraRetries checks the transactions of set at the next block, records the verdicts that
// hold for the era, and returns what is still kept out and how many verdicts it recorded. A check
// of a whole chunk that fails keeps it, and the rest, out for a fault.
func (b *BlockAssembler) recheckTxEraRetries(ctx context.Context, set *txEraRetrySet, lo, hi uint32) (*txEraRetrySet, int, error) {
	tipHeader, tip := b.CurrentBlock()
	verdicts := b.subtreeProcessor.TxEraVerdicts()
	gen := verdicts.Gen(lo)
	next := &txEraRetrySet{lo: lo, tip: tip, checked: time.Now()}
	found := 0

	at, err := b.txEraRecheckAt(ctx, tipHeader, tip, txEraRecheckHeight(tip, lo, hi))

	for start := 0; start < len(set.txs); {
		end := txEraRecheckChunkEnd(set.txs, start)

		var results []error
		if err == nil {
			results, err = b.callTxRechecker(ctx, set.txs[start:end], at, nil)
		}

		if err != nil {
			next.txs = append(next.txs, set.txs[start:]...)
			next.faulted += len(set.txs) - start

			return next, found, err
		}

		for j, verdict := range results {
			tx := set.txs[start+j]

			switch classifyTxEraVerdict(verdict) {
			case txEraPassed, txEraRefused:
				verdicts.Record(lo, gen, tx.Hash, verdict == nil)
				found++
			case txEraLater:
				next.txs = append(next.txs, tx)
				next.later++
			default:
				next.txs = append(next.txs, tx)
				next.faulted++
			}
		}

		start = end
	}

	return next, found, nil
}

// txEraRecheckInterval is txEraRecheckMinInterval, or its default.
func (b *BlockAssembler) txEraRecheckInterval() time.Duration {
	if b.txEraRecheckMinInterval > 0 {
		return b.txEraRecheckMinInterval
	}

	return defaultTxEraRecheckMinInterval
}

// noteResetForTxEraRecheck records that a reset ended with resetErr; the next recheck reset waits
// txEraRecheckMinInterval from now. A reset that succeeded reloaded, and so rechecked, every
// transaction a request pending from before it was for. The subtree processor's own request is
// taken by the reload itself, before its scan (RestartDroppedTxs), so one raised after it, while
// the reset ends, stays for the next tick.
func (b *BlockAssembler) noteResetForTxEraRecheck(resetErr error) {
	b.lastResetDone = time.Now()

	if resetErr == nil {
		b.txEraRecheckPending = false
	}
}
