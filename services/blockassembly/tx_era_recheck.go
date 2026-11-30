package blockassembly

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

// TxRechecker checks a stored, unmined transaction again, as the validator would accept it,
// under the rules of a block at blockHeight. It returns nil when the transaction is valid there.
//
// Block assembly mines a transaction without checking it, so one validated under other rules
// than the next block's is kept out of the template (subtreeprocessor.SetTxEra). That includes a
// transaction in flight while the tip crosses an activation height: validated for the last block
// under the old rules, it is still unmined when the first block under the new ones is built. Its
// recorded height stays under the old rules, so without a recheck every later reload keeps it out
// too, and it is never mined. Block assembly cannot import the validator (the validator imports
// block assembly), so the daemon supplies the check.
type TxRechecker func(ctx context.Context, hash chainhash.Hash, blockHeight uint32) error

// WithTxRechecker makes block assembly recheck, under the next block's rules, each unmined
// transaction a reload would keep out for the height it was validated at, and admit the ones
// that pass. Without it they stay out.
func WithTxRechecker(r TxRechecker) Option {
	return func(ba *BlockAssembly) {
		ba.txRechecker = r
	}
}

// withTxRechecker is WithTxRechecker for the assembler.
func withTxRechecker(r TxRechecker) BlockAssemblerOption {
	return func(o *blockAssemblerOptions) { o.txRechecker = r }
}

// recheckOutOfEra rechecks, under the next block's rules, each transaction whose validated height
// in heights is under other rules, and moves the ones that pass to the next height, so
// FilterUnminedTxEra admits them and, in queue order, their descendants. A transaction that fails,
// or that the check cannot read, keeps its height and stays out. heights is changed in place; it
// has one entry per transaction, or is nil when no era is set.
func (b *BlockAssembler) recheckOutOfEra(ctx context.Context, txs []*utxo.UnminedTransaction, heights []uint32) {
	if b.txRechecker == nil || len(heights) == 0 {
		return
	}

	lo, hi, ok := b.subtreeProcessor.TxEra()
	if !ok {
		return
	}

	_, tip := b.CurrentBlock()

	// The era's lowest height has the same rules as any in it; it stands in when a reset has set
	// the era before the tip it reads.
	next := tip + 1
	if next < lo || next > hi {
		next = lo
	}

	var rechecked, admitted int

	for i, tx := range txs {
		if i >= len(heights) {
			break
		}

		if h := heights[i]; h == 0 || (h >= lo && h <= hi) {
			continue
		}

		rechecked++

		if err := b.txRechecker(ctx, tx.Node.Hash, next); err != nil {
			b.logger.Infof("[recheckOutOfEra][%s] validated at height %d, not valid under the rules of height %d; kept out: %v", tx.Node.Hash, heights[i], next, err)
			continue
		}

		heights[i] = next
		admitted++
	}

	if rechecked > 0 {
		b.logger.Infof("[recheckOutOfEra] rechecked %d transactions validated under other rules than height %d's, %d admitted", rechecked, next, admitted)
	}
}

// requestEraReload asks for a reload after the dequeue kept a transaction out for the height it
// was validated at: the reload rechecks it (recheckOutOfEra). Requests made while one waits to be
// taken share it; one made after is a new reload, which also sees the transaction, since the
// validator stores it before handing it to block assembly.
func (b *BlockAssembler) requestEraReload() {
	if !b.eraReloadRequested.CompareAndSwap(false, true) {
		return
	}

	go func() {
		errCh := make(chan error, 1)

		b.resetCh <- resetRequest{ErrCh: errCh}
		b.eraReloadRequested.Store(false)

		if err := <-errCh; err != nil {
			b.logger.Errorf("[BlockAssembler] error reloading to recheck transactions kept out for their validated height: %v", err)
		}
	}()
}
