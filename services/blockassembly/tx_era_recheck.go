package blockassembly

import (
	"context"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

// TxRechecker checks stored, unmined transactions again, as the validator would accept them,
// under the rules of a block at blockHeight: inputs, scripts, policy, coinbase maturity and
// finality. verdicts has one entry per hash: nil when the transaction is valid there, otherwise
// why not (an invalid transaction, a missing parent, or one the store no longer holds). err is
// set only when the check itself failed, such as a store error; the reload running it then fails
// and is retried, rather than keeping the batch out.
//
// Block assembly mines a transaction without checking it, so one validated under other rules
// than the next block's is kept out of the template (subtreeprocessor.SetTxEra). That includes a
// transaction in flight while the tip crosses an activation height: validated for the last block
// under the old rules, it is still unmined when the first block under the new ones is built. Its
// recorded height stays under the old rules, so without a recheck every later reload keeps it out
// too, and it is never mined. Block assembly cannot import the validator (the validator imports
// block assembly), so the daemon supplies the check.
type TxRechecker func(ctx context.Context, hashes []chainhash.Hash, blockHeight uint32) (verdicts []error, err error)

// txEraRecheckChunk is how many transactions one TxRechecker call checks. Block assembly beats
// its heartbeat and checks for cancellation between calls.
const txEraRecheckChunk = 1024

// defaultTxEraRecheckMinInterval is the default txEraRecheckMinInterval: the least time between
// the end of one reset and a reload asked for by the dequeue (TakeTxEraRecheckRequested), so
// the transactions in flight at an activation height share one reload.
const defaultTxEraRecheckMinInterval = 30 * time.Second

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

// txEraVerdicts remembers, for the era starting at lo, whether each rechecked transaction passed,
// so a later reload in the same era does not check it again. Only transactions in flight at an
// activation height are rechecked, so it stays small; it starts empty when the era changes.
type txEraVerdicts struct {
	mu     sync.Mutex
	lo     uint32
	passed map[chainhash.Hash]bool
}

// lookup returns the verdicts of the era starting at lo, emptied if they were for another era.
// The caller holds mu.
func (v *txEraVerdicts) lookup(lo uint32) map[chainhash.Hash]bool {
	if v.passed == nil || v.lo != lo {
		v.lo = lo
		v.passed = make(map[chainhash.Hash]bool)
	}

	return v.passed
}

// txEraRecheckResult is what one recheck found, for the summary log.
type txEraRecheckResult struct {
	next    uint32
	checked int
	failed  int
	passed  map[chainhash.Hash]struct{}
	sample  error
}

// filterReloadTxEra rechecks the transactions of a reload validated under an earlier era's rules
// (recheckOutOfEra), then keeps out of it the ones still under other rules than the next block's,
// and their descendants (subtreeprocessor.FilterUnminedTxEra). heights has one entry per
// transaction, or is nil when no era is set; it is changed in place.
func (b *BlockAssembler) filterReloadTxEra(ctx context.Context, txs []*utxo.UnminedTransaction, heights []uint32) ([]*utxo.UnminedTransaction, error) {
	res, err := b.recheckOutOfEra(ctx, txs, heights)
	if err != nil {
		return nil, err
	}

	kept := b.subtreeProcessor.FilterUnminedTxEra(txs, heights)

	if res.checked > 0 || len(res.passed) > 0 {
		// counted after the filter: one that passed can still be kept out for a parent
		admitted := 0

		for _, tx := range kept {
			if _, ok := res.passed[tx.Node.Hash]; ok {
				admitted++
			}
		}

		b.logger.Infof("[recheckOutOfEra] %d transactions validated under an earlier era than height %d's: %d rechecked now, %d not valid there, %d admitted (first refusal: %v)",
			len(res.passed)+res.failed, res.next, res.checked, res.failed, admitted, res.sample)
	}

	return kept, nil
}

// recheckOutOfEra rechecks, under the next block's rules, each transaction validated under an
// earlier era's rules (a height below the era), and moves the ones that pass to the next height
// in heights, so FilterUnminedTxEra admits them and, in queue order, their descendants. One that
// fails stays out. A transaction validated above the era, which a reorg or reset to a lower tip
// leaves, is not rechecked: it stays out, as before, until the chain crosses its era again. A
// verdict is remembered for the era (txEraVerdicts). It returns an error when the check itself
// fails, or ctx ends.
func (b *BlockAssembler) recheckOutOfEra(ctx context.Context, txs []*utxo.UnminedTransaction, heights []uint32) (txEraRecheckResult, error) {
	var res txEraRecheckResult

	if b.txRechecker == nil || len(heights) == 0 {
		return res, nil
	}

	lo, hi, ok := b.subtreeProcessor.TxEra()
	if !ok {
		return res, nil
	}

	_, tip := b.CurrentBlock()

	// The era's lowest height has the same rules as any in it; it stands in when a reset has set
	// the era before the tip it reads.
	res.next = tip + 1
	if res.next < lo || res.next > hi {
		res.next = lo
	}

	res.passed = make(map[chainhash.Hash]struct{})

	toCheck := b.takeKnownTxEraVerdicts(lo, txs, heights, &res)

	hashes := make([]chainhash.Hash, 0, min(len(toCheck), txEraRecheckChunk))

	for start := 0; start < len(toCheck); start += txEraRecheckChunk {
		// Beats per chunk, like the rest of the reload this runs inside (issue 1447).
		b.heartbeat.BeatIfStarted()

		if err := ctx.Err(); err != nil {
			return res, err
		}

		chunk := toCheck[start:min(start+txEraRecheckChunk, len(toCheck))]

		hashes = hashes[:0]
		for _, i := range chunk {
			hashes = append(hashes, txs[i].Node.Hash)
		}

		verdicts, err := b.txRechecker(ctx, hashes, res.next)
		if err != nil {
			return res, errors.NewProcessingError("[recheckOutOfEra] error rechecking %d transactions under the rules of height %d", len(hashes), res.next, err)
		}

		if len(verdicts) != len(hashes) {
			return res, errors.NewProcessingError("[recheckOutOfEra] %d verdicts for %d transactions", len(verdicts), len(hashes))
		}

		b.recordTxEraVerdicts(lo, txs, heights, chunk, verdicts, &res)
	}

	return res, nil
}

// takeKnownTxEraVerdicts applies to txs the verdicts remembered for the era starting at lo, and
// returns, by index in txs, the transactions validated below the era that have none yet.
func (b *BlockAssembler) takeKnownTxEraVerdicts(lo uint32, txs []*utxo.UnminedTransaction, heights []uint32, res *txEraRecheckResult) []int {
	var toCheck []int

	b.txEraVerdicts.mu.Lock()
	defer b.txEraVerdicts.mu.Unlock()

	known := b.txEraVerdicts.lookup(lo)

	for i := range min(len(txs), len(heights)) {
		if h := heights[i]; h == 0 || h >= lo {
			continue
		}

		hash := txs[i].Node.Hash
		passed, seen := known[hash]

		switch {
		case !seen:
			toCheck = append(toCheck, i)
		case passed:
			heights[i] = res.next
			res.passed[hash] = struct{}{}
		default:
			res.failed++
		}
	}

	return toCheck
}

// recordTxEraVerdicts remembers the verdicts of the transactions at chunk, indexes in txs, for the
// era starting at lo, and moves the ones that passed to the next height.
func (b *BlockAssembler) recordTxEraVerdicts(lo uint32, txs []*utxo.UnminedTransaction, heights []uint32, chunk []int, verdicts []error, res *txEraRecheckResult) {
	b.txEraVerdicts.mu.Lock()
	defer b.txEraVerdicts.mu.Unlock()

	known := b.txEraVerdicts.lookup(lo)

	for j, i := range chunk {
		hash := txs[i].Node.Hash
		known[hash] = verdicts[j] == nil
		res.checked++

		if verdicts[j] != nil {
			res.failed++

			if res.sample == nil {
				res.sample = verdicts[j]
			}

			b.logger.Debugf("[recheckOutOfEra][%s] validated at height %d, not valid under the rules of height %d; kept out: %v", hash, heights[i], res.next, verdicts[j])

			continue
		}

		heights[i] = res.next
		res.passed[hash] = struct{}{}
	}
}

// pollTxEraRecheck runs on the heartbeat tick of the main loop. It takes a request from the
// dequeue (TakeTxEraRecheckRequested) and, once txEraRecheckMinInterval has passed since the last
// reset, queues a reset whose reload rechecks the transaction. A request stays pending until a
// reset completes, so a failed one is retried on a later tick. When resetCh is full a reset is
// already queued, and its reload rechecks too.
func (b *BlockAssembler) pollTxEraRecheck() {
	if b.txRechecker == nil {
		return
	}

	if b.subtreeProcessor.TakeTxEraRecheckRequested() {
		b.txEraRecheckPending = true
	}

	interval := b.txEraRecheckMinInterval
	if interval <= 0 {
		interval = defaultTxEraRecheckMinInterval
	}

	if !b.txEraRecheckPending || time.Since(b.lastResetDone) < interval {
		return
	}

	select {
	case b.resetCh <- resetRequest{}:
		b.logger.Infof("[BlockAssembler] resetting to recheck transactions the dequeue kept out for being validated under an earlier era's rules")
	default:
	}

	// Stamped when queued too, so the next tick does not queue a second one before this ends.
	b.lastResetDone = time.Now()
}

// noteResetForTxEraRecheck records that a reset ended with resetErr. Its reload rechecked every
// transaction a dequeue had kept out, so a request pending from before it is met when it
// succeeded; either way the next recheck reset waits txEraRecheckMinInterval from now.
func (b *BlockAssembler) noteResetForTxEraRecheck(resetErr error) {
	b.lastResetDone = time.Now()

	if resetErr == nil {
		b.txEraRecheckPending = false
	}
}
