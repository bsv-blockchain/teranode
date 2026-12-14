package blockassembly

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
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

// TxRechecker checks stored, unmined transactions again, as the validator would accept them in
// the block at: inputs, scripts, policy, coinbase maturity, finality and, where it applies, BIP68.
// verdicts has one entry per hash: nil when the transaction is valid there, otherwise why not (an
// invalid transaction, a missing parent, or one the store no longer holds). A verdict that is a
// processing error (errors.ErrProcessing) means the check of that one transaction failed, such
// as a read of its record: it is kept out of this reload, and block assembly runs another, backing
// off while faults repeat (noteResetForTxEraRecheck). err is set
// only when the check of the whole batch failed, such as a store call or ctx; the reload running
// it then fails and is retried.
//
// Block assembly mines a transaction without checking it, so one validated under other rules
// than the next block's is kept out of the template (subtreeprocessor.SetTxEra). That includes
// every transaction validated before the tip crosses an activation height and still unmined
// when the first block under the new rules is built. Its recorded height stays under the old
// rules, so without a recheck every later reload keeps it out too, and it is never mined. Block
// assembly cannot import the validator (the validator imports block assembly), so the daemon
// supplies the check.
type TxRechecker func(ctx context.Context, hashes []chainhash.Hash, at TxRecheckAt) (verdicts []error, err error)

// A TxRechecker call checks at most txEraRecheckChunk transactions, and no more than
// txEraRecheckChunkBytes of them or txEraRecheckChunkInputs inputs unless one alone is larger.
// The bytes are the transactions' own sizes (Node.SizeInBytes); the parent scripts the checker
// reads with them are not known here, so the checker bounds what it holds at once by the bytes it
// actually reads. Block assembly beats its heartbeat and checks for cancellation between calls.
const (
	txEraRecheckChunk       = 1024
	txEraRecheckChunkBytes  = 32 << 20
	txEraRecheckChunkInputs = 16384
)

// defaultTxEraRecheckMinInterval is the default txEraRecheckMinInterval: the least time between
// the end of one reset and a reload asked for by the dequeue (TakeTxEraRecheckRequested), so
// the transactions in flight at an activation height share one reload.
const defaultTxEraRecheckMinInterval = 30 * time.Second

// maxTxEraRecheckBackoff caps the wait before another reload for transactions a reload kept out
// for a fault: it doubles from txEraRecheckMinInterval while reloads keep faulting.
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
	// lo is the era's lowest height and next the height checked at; set by the first batch.
	lo, next uint32
	started  bool
	// below is every transaction of the reload validated below the era. Its verdicts are kept
	// when the reload ends; any other is forgotten, which drops those of transactions mined since.
	below    map[chainhash.Hash]struct{}
	checked  int
	failed   int
	faulted  int
	admitted int
	sample   error
	fault    error
}

// newTxEraReload starts the recheck record of one reload.
func newTxEraReload() *txEraReload {
	return &txEraReload{below: make(map[chainhash.Hash]struct{})}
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

// finishTxEraReload ends the recheck of a reload that completed, every step of it: it logs one
// summary, forgets the verdicts of transactions the reload did not meet below the era, and records
// how many it kept out for a fault, for noteResetForTxEraRecheck.
func (b *BlockAssembler) finishTxEraReload(rl *txEraReload) {
	b.txEraLastFaulted.Store(int64(rl.faulted))

	if !rl.started {
		return
	}

	b.subtreeProcessor.TxEraVerdicts().Retain(rl.lo, rl.below)

	if len(rl.below) == 0 {
		return
	}

	b.logger.Infof("[recheckOutOfEra] %d transactions validated under an earlier era than height %d's: %d rechecked now, %d not valid there, %d admitted, %d not checked for a fault (first refusal: %v, first fault: %v)",
		len(rl.below), rl.next, rl.checked, rl.failed, rl.admitted, rl.faulted, rl.sample, rl.fault)
}

// recheckOutOfEra rechecks, under the next block's rules, each transaction validated under an
// earlier era's rules (a height below the era), and moves the ones that pass to the next height
// in heights, so FilterUnminedTxEra admits them and, in queue order, their descendants. One that
// fails, or whose check faulted, stays out. A transaction validated above the era, which a reorg
// or reset to a lower tip leaves, is not rechecked: it stays out, as before, until the chain
// crosses its era again. A verdict is remembered for the era (subtreeprocessor.TxEraVerdicts); a
// fault is not. It returns the transactions that passed, or an error when the check of a whole
// batch failed or ctx ended.
func (b *BlockAssembler) recheckOutOfEra(ctx context.Context, rl *txEraReload, txs []*utxo.UnminedTransaction, heights []uint32) (map[chainhash.Hash]struct{}, error) {
	if b.txRechecker == nil || len(heights) == 0 {
		return nil, nil
	}

	lo, hi, ok := b.subtreeProcessor.TxEra()
	if !ok {
		return nil, nil
	}

	tipHeader, tip := b.CurrentBlock()

	if !rl.started {
		rl.lo, rl.next, rl.started = lo, txEraRecheckHeight(tip, lo, hi), true
	}

	verdicts := b.subtreeProcessor.TxEraVerdicts()
	passed := make(map[chainhash.Hash]struct{})

	toCheck := b.takeKnownTxEraVerdicts(verdicts, rl, txs, heights, passed)
	if len(toCheck) == 0 {
		return passed, nil
	}

	at := TxRecheckAt{Height: rl.next}

	if tipHeader != nil {
		at.TipHash = *tipHeader.Hash()

		mtp, err := b.ParentMedianTimePast(ctx, tipHeader.Hash())
		if err != nil {
			return nil, errors.NewProcessingError("[recheckOutOfEra] median time past of the tip at height %d", tip, err)
		}

		at.ParentMedianTime = mtp
	}

	hashes := make([]chainhash.Hash, 0, min(len(toCheck), txEraRecheckChunk))

	for start := 0; start < len(toCheck); {
		// Beats per chunk, like the rest of the reload this runs inside (issue 1447).
		b.heartbeat.BeatIfStarted()

		if err := ctx.Err(); err != nil {
			return nil, err
		}

		end := txEraRecheckChunkEnd(txs, toCheck, start)
		chunk := toCheck[start:end]
		start = end

		hashes = hashes[:0]
		for _, i := range chunk {
			hashes = append(hashes, txs[i].Node.Hash)
		}

		results, err := b.txRechecker(ctx, hashes, at)
		if err != nil {
			return nil, errors.NewProcessingError("[recheckOutOfEra] error rechecking %d transactions under the rules of height %d", len(hashes), at.Height, err)
		}

		if len(results) != len(hashes) {
			return nil, errors.NewProcessingError("[recheckOutOfEra] %d verdicts for %d transactions", len(results), len(hashes))
		}

		b.recordTxEraVerdicts(verdicts, rl, txs, heights, chunk, results, passed)
	}

	return passed, nil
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

// txEraRecheckChunkEnd returns where the chunk of toCheck starting at start ends: at most
// txEraRecheckChunk transactions, txEraRecheckChunkBytes and txEraRecheckChunkInputs, but always
// at least one transaction.
func txEraRecheckChunkEnd(txs []*utxo.UnminedTransaction, toCheck []int, start int) int {
	var size, inputs uint64

	end := start

	for end < len(toCheck) && end-start < txEraRecheckChunk {
		tx := txs[toCheck[end]]
		size += tx.Node.SizeInBytes
		inputs += uint64(inputCount(tx.TxInpoints)) //nolint:gosec // a count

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

// takeKnownTxEraVerdicts applies to txs the verdicts remembered for the era, notes in rl every
// transaction validated below it, and returns, by index in txs, those with no verdict yet.
func (b *BlockAssembler) takeKnownTxEraVerdicts(verdicts *subtreeprocessor.TxEraVerdicts, rl *txEraReload, txs []*utxo.UnminedTransaction, heights []uint32, passed map[chainhash.Hash]struct{}) []int {
	var toCheck []int

	verdicts.With(rl.lo, func(known map[chainhash.Hash]bool) {
		for i := range min(len(txs), len(heights)) {
			if h := heights[i]; h == 0 || h >= rl.lo {
				continue
			}

			hash := txs[i].Node.Hash
			rl.below[hash] = struct{}{}

			ok, seen := known[hash]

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
	})

	return toCheck
}

// recordTxEraVerdicts remembers the verdicts of the transactions at chunk, indexes in txs, for the
// era, and moves the ones that passed to the next height. A fault is not remembered.
func (b *BlockAssembler) recordTxEraVerdicts(verdicts *subtreeprocessor.TxEraVerdicts, rl *txEraReload, txs []*utxo.UnminedTransaction, heights []uint32, chunk []int, results []error, passed map[chainhash.Hash]struct{}) {
	verdicts.With(rl.lo, func(known map[chainhash.Hash]bool) {
		for j, i := range chunk {
			hash := txs[i].Node.Hash
			verdict := results[j]

			switch {
			case verdict == nil:
				rl.checked++
				known[hash] = true
				heights[i] = rl.next
				passed[hash] = struct{}{}
			case errors.Is(verdict, errors.ErrProcessing):
				rl.faulted++

				if rl.fault == nil {
					rl.fault = verdict
				}

				b.logger.Debugf("[recheckOutOfEra][%s] could not be rechecked under the rules of height %d; kept out of this reload: %v", hash, rl.next, verdict)
			default:
				rl.checked++
				rl.failed++
				known[hash] = false

				if rl.sample == nil {
					rl.sample = verdict
				}

				b.logger.Debugf("[recheckOutOfEra][%s] validated at height %d, not valid under the rules of height %d; kept out: %v", hash, heights[i], rl.next, verdict)
			}
		}
	})
}

// pollTxEraRecheck runs on the heartbeat tick of the main loop. It takes a request from the
// dequeue (TakeTxEraRecheckRequested) and, once txEraRecheckMinInterval has passed since the last
// reset, queues a reset whose reload rechecks the transaction. A request stays pending until a
// reset completes, so a failed one is retried on a later tick. When resetCh is full a reset is
// already queued, and its reload rechecks too. While halted on a deep reorg it waits, as
// requeueRefusedReset does: the halt would refuse the reset.
func (b *BlockAssembler) pollTxEraRecheck() {
	if b.txRechecker == nil {
		return
	}

	if b.subtreeProcessor.TakeTxEraRecheckRequested() {
		b.txEraRecheckPending = true
	}

	if !b.txEraRecheckPending || time.Since(b.lastResetDone) < max(b.txEraRecheckInterval(), b.txEraRecheckBackoff) || b.DeepReorgHalted() {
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

// txEraRecheckInterval is txEraRecheckMinInterval, or its default.
func (b *BlockAssembler) txEraRecheckInterval() time.Duration {
	if b.txEraRecheckMinInterval > 0 {
		return b.txEraRecheckMinInterval
	}

	return defaultTxEraRecheckMinInterval
}

// noteResetForTxEraRecheck records that a reset ended with resetErr; the next recheck reset waits
// txEraRecheckMinInterval from now. A reset that succeeded reloaded, and so rechecked, every
// transaction a dequeue had kept out, which meets a request pending from before it, the subtree
// processor's included. Unless its reload kept transactions out for a fault: then the request
// stays pending, and the wait doubles each time, up to maxTxEraRecheckBackoff, so a fault that
// persists does not reset every interval.
func (b *BlockAssembler) noteResetForTxEraRecheck(resetErr error) {
	b.lastResetDone = time.Now()

	if resetErr != nil {
		return
	}

	b.subtreeProcessor.TakeTxEraRecheckRequested()

	if b.txRechecker != nil && b.txEraLastFaulted.Swap(0) > 0 {
		b.txEraRecheckPending = true
		b.txEraRecheckBackoff = min(max(2*b.txEraRecheckBackoff, b.txEraRecheckInterval()), maxTxEraRecheckBackoff)

		return
	}

	b.txEraRecheckPending = false
	b.txEraRecheckBackoff = 0
}
