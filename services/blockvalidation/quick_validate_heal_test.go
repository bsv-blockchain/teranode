package blockvalidation

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// cutStore stands for a node that stops part way through quick validation's writes, as a
// shutdown or a crash does. It lets the first firstWave first-wave calls (a combined spend and
// create, or a create-only) and then the first spends second-wave spends through, refuses every
// call after that, and cancels the run at the cut so quick validation stops retrying.
type cutStore struct {
	utxo.Store

	mu        sync.Mutex
	firstWave int
	spends    int
	cut       bool
	onCut     context.CancelFunc
}

// SpendAndCreateMulti applies the list one call at a time through this store, in list order, so
// the cut falls at the same transaction on every run.
func (c *cutStore) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	return utxo.DefaultSpendAndCreateMulti(ctx, c, utxo.UniformSpendAndCreateMultiWidths(1), txs, blockHeight, opts...)
}

func (c *cutStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	parsed, err := utxo.ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	c.mu.Lock()

	allowed := false

	switch {
	case c.cut:
	case parsed.SpendOnly && c.spends > 0:
		c.spends--
		allowed = true
	case !parsed.SpendOnly && c.firstWave > 0:
		c.firstWave--
		allowed = true
	}

	if !allowed && !c.cut {
		c.cut = true
		c.onCut()
	}

	c.mu.Unlock()

	if !allowed {
		return nil, nil, errors.NewProcessingError("the node stopped")
	}

	return c.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
}

// interruptedBlock is a block of seven transactions in three chains, so quick validation's list
// has both shapes: a1, b1 and c1 spend stored parents and get one combined call, and a2, a3, b2
// and c2 spend a parent in the block and get a create, then a spend in the second wave.
type interruptedBlock struct {
	block   *model.Block
	txs     []*bt.Tx
	parents []*bt.Tx
}

func (h *preBindHarness) interruptedBlock() interruptedBlock {
	h.t.Helper()

	p1, p2, p3 := h.storeGenuineParent(0xc1), h.storeGenuineParent(0xc2), h.storeGenuineParent(0xc3)

	a1 := preBindSpendOf(h.t, p1, 9_000)
	a2 := preBindSpendOf(h.t, a1, 8_000)
	a3 := preBindSpendOf(h.t, a2, 7_000)
	b1 := preBindSpendOf(h.t, p2, 9_000)
	b2 := preBindSpendOf(h.t, b1, 8_000)
	c1 := preBindSpendOf(h.t, p3, 9_000)
	c2 := preBindSpendOf(h.t, c1, 8_000)

	txs := []*bt.Tx{a1, a2, a3, b1, b2, c1, c2}
	coinbase := preBindCoinbase(h.t, 0xc0)
	_, roots, merkleRoot := h.multiSubtreeBody(coinbase, [][]*bt.Tx{txs})

	return interruptedBlock{
		block:   h.newPreBindBlock(coinbase, roots, merkleRoot, uint64(len(txs)+1)),
		txs:     txs,
		parents: []*bt.Tx{p1, p2, p3},
	}
}

// cutQuickValidation runs quick validation of f.block on a store cut as cut says, and then leaves
// the block's .subtree file on disk, as the async route's writer does while the creates run.
func (h *preBindHarness) cutQuickValidation(f interruptedBlock, cut interruptionCut) {
	h.t.Helper()

	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()

	store := h.bv.utxoStore
	h.bv.utxoStore = &cutStore{Store: store, firstWave: cut.firstWave, spends: cut.spends, onCut: cancel}

	defer func() { h.bv.utxoStore = store }()

	h.bv.settings.BlockValidation.SubtreeBatchPrefetchDepth = 0

	_, err := h.bv.processBlockSubtrees(ctx, f.block, false, nil)
	require.Error(h.t, err, "precondition: the cut must stop the run")

	root := f.block.Subtrees[0]

	structure, err := h.subtreeStore.Get(h.ctx, root[:], fileformat.FileTypeSubtreeToCheck)
	require.NoError(h.t, err)
	require.NoError(h.t, h.subtreeStore.Set(h.ctx, root[:], fileformat.FileTypeSubtree, structure, options.WithAllowOverwrite(true)))
}

// interruptionCut is where a run stops: after firstWave first-wave calls and spends second-wave
// spends.
type interruptionCut struct {
	name      string
	firstWave int
	spends    int
}

var interruptionCuts = []interruptionCut{
	{name: "cut after zero creates", firstWave: 0},
	{name: "cut after three creates", firstWave: 3},
	{name: "cut after all creates", firstWave: 7},
	{name: "cut during the spends", firstWave: 7, spends: 2},
}

// outputSpenders reads who spends each output f's transactions spend: the stored parents' and
// the in-block ones'. An unspent output maps to "".
func (h *preBindHarness) outputSpenders(f interruptedBlock) map[string]string {
	h.t.Helper()

	byTxID := make(map[chainhash.Hash]*bt.Tx)
	for _, tx := range append(append([]*bt.Tx{}, f.parents...), f.txs...) {
		byTxID[*tx.TxIDChainHash()] = tx
	}

	spenders := make(map[string]string)

	for _, tx := range f.txs {
		for _, in := range tx.Inputs {
			parent := byTxID[*in.PreviousTxIDChainHash()]
			require.NotNil(h.t, parent)

			utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[in.PreviousTxOutIndex], in.PreviousTxOutIndex)
			require.NoError(h.t, err)

			resp, err := h.utxoStore.GetSpend(h.ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: in.PreviousTxOutIndex, UTXOHash: utxoHash})
			require.NoError(h.t, err)

			key := fmt.Sprintf("%s:%d", parent.TxID(), in.PreviousTxOutIndex)
			spenders[key] = ""

			if resp.SpendingData != nil && resp.SpendingData.TxID != nil {
				spenders[key] = resp.SpendingData.TxID.String()
			}
		}
	}

	return spenders
}

// cleanSpenders is outputSpenders after a quick validation of the same transactions that was
// never cut.
func cleanSpenders(t *testing.T) map[string]string {
	t.Helper()

	clean := newPreBindHarness(t, nil)
	clean.useCheckpointAbove()

	f := clean.interruptedBlock()
	require.NoError(t, clean.bv.quickValidateBlock(clean.ctx, f.block, "peer", ""))

	return clean.outputSpenders(f)
}

// useCheckpointAbove puts a checkpoint above the harness's blocks, where quick validation runs.
func (h *preBindHarness) useCheckpointAbove() {
	h.bv.settings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: 1000}}
}

// requireBlockComplete asserts every record of f exists, carries the block's stored id and is
// unlocked, that the block is marked mined, and that every output is spent as a clean run spends it.
func (h *preBindHarness) requireBlockComplete(f interruptedBlock, want map[string]string) {
	h.t.Helper()

	_, blockMeta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
	require.NoError(h.t, err)
	require.True(h.t, blockMeta.MinedSet, "the block must be marked mined")

	for _, tx := range f.txs {
		record, err := h.utxoStore.Get(h.ctx, tx.TxIDChainHash())
		require.NoError(h.t, err, "every record of the block must exist: %s", tx.TxID())
		require.Contains(h.t, record.BlockIDs, blockMeta.ID, "the record must carry the stored block's id")
		require.False(h.t, record.Locked, "the record must be spendable")
	}

	require.Equal(h.t, want, h.outputSpenders(f), "every output must be spent as a clean run spends it")
}

// spendingFrom returns tx with its one input extended from parent's first output, as the store's
// Spend needs it.
func spendingFrom(tx, parent *bt.Tx) *bt.Tx {
	extended := tx.Clone()
	extended.Inputs[0].PreviousTxSatoshis = parent.Outputs[0].Satoshis
	extended.Inputs[0].PreviousTxScript = parent.Outputs[0].LockingScript

	return extended
}

// A quick validation cut short wrote part of its block, and full validation stored the block over
// the leftovers. That store must now be refused, and quick validation must finish the block as a
// clean run would, wherever the cut fell.
func TestQuickValidate_CutShort_OnlyQuickValidationFinishesTheBlock(t *testing.T) {
	want := cleanSpenders(t)

	for _, cut := range interruptionCuts {
		t.Run(cut.name, func(t *testing.T) {
			h := newPreBindHarness(t, nil)
			h.useCheckpointAbove()

			f := h.interruptedBlock()
			h.cutQuickValidation(f, cut)

			// Full validation's store: the block it builds carries no id.
			err := h.chain.AddBlock(h.ctx, sameBlock(f.block), "legacy")
			require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished, "a route other than quick validation must not store the block")
			h.requireNotStored(f.block)

			require.NoError(t, h.bv.quickValidateBlock(h.ctx, sameBlock(f.block), "peer", ""), "quick validation must finish the block")
			h.requireBlockComplete(f, want)
			require.NoError(t, h.bv.setTxMinedStatus(h.ctx, f.block.Hash()))
		})
	}
}

// A catch-up quick validation that fails after it reserved the block's id must not fall through to
// normal validation, which would store the block under that id over the partial records. The
// retry of quick validation then finishes the block as a clean run does.
func TestQuickValidate_CutShort_CatchupRetriesInsteadOfFallingThrough(t *testing.T) {
	want := cleanSpenders(t)

	for _, cut := range interruptionCuts {
		t.Run(cut.name, func(t *testing.T) {
			h := newPreBindHarness(t, nil)
			h.useCheckpointAbove()

			f := h.interruptedBlock()
			server, catchupCtx := h.newAbortServer()
			catchupCtx.blockUpTo = f.block

			ctx, cancel := context.WithCancel(h.ctx)
			defer cancel()

			store := h.bv.utxoStore
			h.bv.utxoStore = &cutStore{Store: store, firstWave: cut.firstWave, spends: cut.spends, onCut: func() {}}

			writeJobsChan := make(chan *SubtreeWriteJob, 16)

			g, gCtx := errgroup.WithContext(ctx)
			g.Go(func() error { return h.bv.subtreeWriteWorker(gCtx, writeJobsChan) })

			tryNormal, err := server.tryQuickValidation(ctx, f.block, catchupCtx, "peer", "http://peer", writeJobsChan, nil)

			close(writeJobsChan)
			require.NoError(t, g.Wait())

			require.False(t, tryNormal, "normal validation must not take a block quick validation has started")
			require.Error(t, err)
			require.True(t, isLocalCatchupFault(err), "the retry charges no peer, got %v", err)
			h.requireNotStored(f.block)

			h.bv.utxoStore = store

			require.NoError(t, h.bv.quickValidateBlock(h.ctx, sameBlock(f.block), "peer", ""))
			h.requireBlockComplete(f, want)
		})
	}
}

// A run cut after all its creates and before the second pass leaves no record missing, so only the
// reservation holds full validation off. However old the reservation is, the sweep keeps it, and
// full validation's store is refused until quick validation finishes the block.
func TestQuickValidate_CutAfterAllCreates_SweepKeepsTheBlockForQuickValidation(t *testing.T) {
	want := cleanSpenders(t)

	h := newPreBindHarness(t, nil)
	h.useCheckpointAbove()
	h.bv.settings.DataFolder = t.TempDir()
	store := h.openFileChain()

	f := h.interruptedBlock()
	h.cutQuickValidation(f, interruptionCuts[2])

	_, err := store.GetDB().ExecContext(h.ctx, `UPDATE block_id_reservations SET reserved_at = datetime('now', '-2 hours') WHERE hash = $1`, f.block.Hash()[:])
	require.NoError(t, err)

	sweeper, ok := store.(interface{ SweepStaleReservations(context.Context) })
	require.True(t, ok, "the SQL blockchain store sweeps reservations")
	sweeper.SweepStaleReservations(h.ctx)

	h.openFileChain() // a restart, so only the durable reservation is left

	err = h.chain.AddBlock(h.ctx, sameBlock(f.block), "legacy")
	require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
	h.requireNotStored(f.block)

	require.NoError(t, h.bv.quickValidateBlock(h.ctx, sameBlock(f.block), "peer", ""))
	h.requireBlockComplete(f, want)
}

// storedWithoutItsRecords puts the harness in the state a node is left in by a cut run whose block
// another route stored before this fix: the block stored under a new id with no reservation left.
// before, when given, runs on the fresh chain before anything is stored.
func (h *preBindHarness) storedWithoutItsRecords(f interruptedBlock, cut interruptionCut, before ...func(h *preBindHarness)) {
	h.t.Helper()

	h.bv.settings.DataFolder = h.t.TempDir()
	store := h.openFileChain()

	for _, fn := range before {
		fn(h)
	}

	h.cutQuickValidation(f, cut)

	_, err := store.GetDB().ExecContext(h.ctx, `DELETE FROM block_id_reservations WHERE hash = $1`, f.block.Hash()[:])
	require.NoError(h.t, err)
	h.openFileChain()

	require.NoError(h.t, h.chain.AddBlock(h.ctx, sameBlock(f.block), "legacy"))
}

// A block already stored without the records its cut run never wrote: setMined fails on them, and
// its failure path must write them and mark the block. Only the two cuts that leave records missing
// make setMined fail.
func TestSetMined_StoredWithoutItsRecords_HealsByRewritingThem(t *testing.T) {
	want := cleanSpenders(t)

	for _, cut := range interruptionCuts[:2] {
		t.Run(cut.name, func(t *testing.T) {
			h := newPreBindHarness(t, nil)
			h.useCheckpointAbove()

			f := h.interruptedBlock()
			h.storedWithoutItsRecords(f, cut)

			err := h.bv.setTxMinedStatus(h.ctx, f.block.Hash())
			require.Error(t, err, "precondition: setMined fails on the records the cut run never wrote")

			require.NoError(t, h.bv.retrySetMinedAfterHeal(h.ctx, f.block.Hash(), err))
			h.requireBlockComplete(f, want)

			// A record still missing after the heal, such as one quick validation skips, must not
			// make every later setMined failure run the pass again.
			require.NoError(t, h.utxoStore.Delete(h.ctx, f.txs[6].TxIDChainHash()))

			healed, err := h.bv.healIncompleteQuickValidation(h.ctx, f.block.Hash())
			require.NoError(t, err)
			require.False(t, healed, "a block is healed once per process")
		})
	}
}

// The cut node may have spent an input of a transaction whose record it never wrote: a combined
// call spends before it creates. The heal spends it again with the same transaction, which the
// store accepts. An input another transaction spent is still refused, and the block stays unmarked.
func TestSetMined_StoredWithoutItsRecords_RepeatSpends(t *testing.T) {
	want := cleanSpenders(t)

	t.Run("an input already spent by the same transaction is spent again", func(t *testing.T) {
		h := newPreBindHarness(t, nil)
		h.useCheckpointAbove()

		f := h.interruptedBlock()
		h.storedWithoutItsRecords(f, interruptionCuts[1])

		b1 := spendingFrom(f.txs[3], f.parents[1])
		_, err := h.utxoStore.Spend(h.ctx, b1, preBindHeight)
		require.NoError(t, err, "precondition: the cut node spent b1's input before creating b1")

		err = h.bv.setTxMinedStatus(h.ctx, f.block.Hash())
		require.Error(t, err)
		require.NoError(t, h.bv.retrySetMinedAfterHeal(h.ctx, f.block.Hash(), err))
		h.requireBlockComplete(f, want)
	})

	t.Run("an input spent by a different transaction is refused", func(t *testing.T) {
		h := newPreBindHarness(t, nil)
		h.useCheckpointAbove()

		f := h.interruptedBlock()
		h.storedWithoutItsRecords(f, interruptionCuts[1])

		rival := spendingFrom(preBindSpendOf(t, f.parents[1], 5_000), f.parents[1])
		_, err := h.utxoStore.Spend(h.ctx, rival, preBindHeight)
		require.NoError(t, err)

		err = h.bv.setTxMinedStatus(h.ctx, f.block.Hash())
		require.Error(t, err)
		require.Error(t, h.bv.retrySetMinedAfterHeal(h.ctx, f.block.Hash(), err), "the heal must not overrule a different spender")

		require.Equal(t, rival.TxID(), h.outputSpenders(f)[fmt.Sprintf("%s:0", f.parents[1].TxID())], "the rival keeps the output")

		_, blockMeta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
		require.NoError(t, err)
		require.False(t, blockMeta.MinedSet, "the block must stay unmarked")
	})
}

// The heal writes records only where no record can have been pruned, and only for a block quick
// validation can have written. Each row leaves setMined's failure as it was.
func TestSetMined_StoredWithoutItsRecords_HealRefusals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		before  func(h *preBindHarness)
		prepare func(h *preBindHarness, f interruptedBlock)
	}{
		{"the block is not on the main chain", func(h *preBindHarness) {
			coinbase := preBindCoinbase(h.t, 0xca)
			require.NoError(h.t, h.chain.AddBlock(h.ctx, h.newPreBindBlock(coinbase, nil, coinbase.TxIDChainHash(), 1), "legacy"))
		}, func(*preBindHarness, interruptedBlock) {}},
		{"the chain is half the retention past the block", nil, func(h *preBindHarness, f interruptedBlock) {
			h.bv.settings.GlobalBlockHeightRetention = 2

			coinbase := preBindCoinbase(h.t, 0xc9)
			child := h.newPreBindBlock(coinbase, nil, coinbase.TxIDChainHash(), 1)
			child.Header.HashPrevBlock = f.block.Hash()
			child.Height = f.block.Height + 1

			for ok := false; !ok; child.Header.Nonce++ {
				ok, _, _ = child.Header.HasMetTargetDifficulty()
				if ok {
					break
				}
			}

			require.NoError(h.t, h.chain.AddBlock(h.ctx, child, "legacy"))
		}},
		{"the block is above every checkpoint", nil, func(h *preBindHarness, _ interruptedBlock) {
			h.bv.settings.ChainCfgParams.Checkpoints = nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPreBindHarness(t, nil)
			h.useCheckpointAbove()

			f := h.interruptedBlock()

			if tc.before != nil {
				h.storedWithoutItsRecords(f, interruptionCuts[1], tc.before)
			} else {
				h.storedWithoutItsRecords(f, interruptionCuts[1])
			}

			tc.prepare(h, f)

			setMinedErr := h.bv.setTxMinedStatus(h.ctx, f.block.Hash())
			require.Error(t, setMinedErr)
			require.Equal(t, setMinedErr, h.bv.retrySetMinedAfterHeal(h.ctx, f.block.Hash(), setMinedErr))

			_, err := h.utxoStore.Get(h.ctx, f.txs[3].TxIDChainHash())
			require.ErrorIs(t, err, errors.ErrTxNotFound, "no record may be written")
		})
	}
}

// A block whose records all exist is left alone: the heal runs quick validation's pass only for
// records that are missing.
func TestSetMined_StoredWithEveryRecord_NotHealed(t *testing.T) {
	h := newPreBindHarness(t, nil)
	h.useCheckpointAbove()

	f := h.interruptedBlock()
	h.storedWithoutItsRecords(f, interruptionCuts[2])

	healed, err := h.bv.healIncompleteQuickValidation(h.ctx, f.block.Hash())
	require.NoError(t, err)
	require.False(t, healed)
}

// The setMined worker heals the block on its own: it is the path a node already in this state
// takes once it runs the fixed build.
func TestSetMined_StoredWithoutItsRecords_WorkerHeals(t *testing.T) {
	want := cleanSpenders(t)

	h := newPreBindHarness(t, nil)
	h.useCheckpointAbove()

	f := h.interruptedBlock()
	h.storedWithoutItsRecords(f, interruptionCuts[1])

	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()

	worker := NewBlockValidation(ctx, ulogger.TestLogger{}, h.bv.settings, h.chain, h.subtreeStore, blobmemory.New(), h.utxoStore, nil, &subtreevalidation.MockSubtreeValidation{})
	worker.setMinedChan <- f.block.Hash()

	require.Eventually(t, func() bool {
		_, blockMeta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())

		return err == nil && blockMeta.MinedSet
	}, 10*time.Second, 20*time.Millisecond, "the worker must mark the block mined")

	h.requireBlockComplete(f, want)
}
