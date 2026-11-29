package blockvalidation

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	aerospikestore "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	aerospiketest "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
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

// storeExtendedParent is storeGenuineParent with its input extended, which the Aerospike store needs
// to compute the fee. The extension does not change the txid.
func (h *preBindHarness) storeExtendedParent(seed byte) *bt.Tx {
	h.t.Helper()

	payTo, err := bscript.NewP2PKHFromAddress(preBindPayToAddress)
	require.NoError(h.t, err)

	parent := bt.NewTx()

	in := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x00}), PreviousTxSatoshis: 20_000, PreviousTxScript: payTo}
	require.NoError(h.t, in.PreviousTxIDAdd(&chainhash.Hash{seed}))
	parent.Inputs = append(parent.Inputs, in)
	parent.Outputs = append(parent.Outputs, &bt.Output{Satoshis: 10_000, LockingScript: payTo})

	_, err = h.utxoStore.Create(h.ctx, parent, preBindHeight)
	require.NoError(h.t, err)

	return parent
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

	p1, p2, p3 := h.storeExtendedParent(0xc1), h.storeExtendedParent(0xc2), h.storeExtendedParent(0xc3)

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

	block := h.newPreBindBlock(coinbase, roots, merkleRoot, uint64(len(txs)+1))

	block.SizeInBytes = uint64(model.BlockHeaderSize + 1 + coinbase.Size())
	for _, tx := range txs {
		block.SizeInBytes += uint64(tx.Size())
	}

	return interruptedBlock{block: block, txs: txs, parents: []*bt.Tx{p1, p2, p3}}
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

	// A failure before the reservation leaves no record written, so normal validation may take it.
	t.Run("a failure before the reservation falls through", func(t *testing.T) {
		h := newPreBindHarness(t, nil)
		h.useCheckpointAbove()

		f := h.interruptedBlock()
		server, catchupCtx := h.newAbortServer()
		catchupCtx.blockUpTo = f.block

		chain := h.bv.blockchainClient
		h.bv.blockchainClient = &killChain{ClientI: chain, k: &killSwitch{at: 1}}

		writeJobsChan := make(chan *SubtreeWriteJob, 16)

		g, gCtx := errgroup.WithContext(h.ctx)
		g.Go(func() error { return h.bv.subtreeWriteWorker(gCtx, writeJobsChan) })

		tryNormal, err := server.tryQuickValidation(h.ctx, f.block, catchupCtx, "peer", "http://peer", writeJobsChan, nil)

		close(writeJobsChan)
		require.NoError(t, g.Wait())

		require.NoError(t, err)
		require.True(t, tryNormal, "with no id reserved, normal validation takes the block")
		require.Zero(t, f.block.ID)
		h.requireNotStored(f.block)
	})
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

// killSwitch stands for a process that dies at one write: every write to the UTXO store, the
// subtree store and the blockchain counts, the write numbered at fails, and every write after it
// fails too. With lostReply the write at lands and only its reply is lost, as a kill between the
// store's commit and the caller's next step leaves it. at 0 counts the writes of a clean run.
type killSwitch struct {
	mu        sync.Mutex
	at        int
	lostReply bool
	calls     int
	dead      bool
	names     []string
	onDeath   context.CancelFunc
}

// gate reports whether the write may run, and the error it returns after running, or instead. A
// write whose reply is lost runs on the live context; the node dies when its wrapper returns.
func (k *killSwitch) gate(name string) (run bool, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.dead {
		return false, errors.NewProcessingError("the node is dead")
	}

	k.calls++
	k.names = append(k.names, name)

	if k.at == 0 || k.calls != k.at {
		return true, nil
	}

	k.dead = true
	err = errors.NewProcessingError("the node died at write %d (%s)", k.calls, name)

	if !k.lostReply {
		k.die()
	}

	return k.lostReply, err
}

// die cancels the killed process's context. A wrapper calls it after a write whose reply is lost.
func (k *killSwitch) die() {
	if k.onDeath != nil {
		k.onDeath()
	}
}

type killUtxoStore struct {
	utxo.Store
	k *killSwitch
}

func (s *killUtxoStore) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	return utxo.DefaultSpendAndCreateMulti(ctx, s, utxo.UniformSpendAndCreateMultiWidths(1), txs, blockHeight, opts...)
}

func (s *killUtxoStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	run, err := s.k.gate("utxo.SpendAndCreate")
	if !run {
		return nil, nil, err
	}

	md, spends, callErr := s.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
	if err != nil {
		s.k.die()

		return nil, nil, err
	}

	return md, spends, callErr
}

func (s *killUtxoStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	run, err := s.k.gate("utxo.SetMinedMulti")
	if !run {
		return nil, err
	}

	ids, callErr := s.Store.SetMinedMulti(ctx, hashes, info)
	if err != nil {
		s.k.die()

		return nil, err
	}

	return ids, callErr
}

func (s *killUtxoStore) SetLocked(ctx context.Context, hashes []chainhash.Hash, value bool) error {
	run, err := s.k.gate("utxo.SetLocked")
	if !run {
		return err
	}

	callErr := s.Store.SetLocked(ctx, hashes, value)
	if err == nil {
		return callErr
	}

	s.k.die()

	return err
}

func (s *killUtxoStore) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) error {
	run, err := s.k.gate("utxo.Unspend")
	if !run {
		return err
	}

	callErr := s.Store.Unspend(ctx, spends, flagAsLocked...)
	if err == nil {
		return callErr
	}

	s.k.die()

	return err
}

type killBlobStore struct {
	blob.Store
	k *killSwitch
}

func (s *killBlobStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	run, err := s.k.gate("blob.Set " + fileType.String())
	if !run {
		return err
	}

	callErr := s.Store.Set(ctx, key, fileType, value, opts...)
	if err == nil {
		return callErr
	}

	s.k.die()

	return err
}

func (s *killBlobStore) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error {
	run, err := s.k.gate("blob.Del " + fileType.String())
	if !run {
		return err
	}

	callErr := s.Store.Del(ctx, key, fileType, opts...)
	if err == nil {
		return callErr
	}

	s.k.die()

	return err
}

type killChain struct {
	blockchain.ClientI
	k *killSwitch
}

func (c *killChain) AssignBlockID(ctx context.Context, hash *chainhash.Hash) (uint64, error) {
	run, err := c.k.gate("chain.AssignBlockID")
	if !run {
		return 0, err
	}

	id, callErr := c.ClientI.AssignBlockID(ctx, hash)
	if err != nil {
		c.k.die()

		return 0, err
	}

	return id, callErr
}

func (c *killChain) AddBlock(ctx context.Context, block *model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) error {
	run, err := c.k.gate("chain.AddBlock")
	if !run {
		return err
	}

	callErr := c.ClientI.AddBlock(ctx, block, peerID, opts...)
	if err == nil {
		return callErr
	}

	c.k.die()

	return err
}

func (c *killChain) SetBlockMinedSet(ctx context.Context, hash *chainhash.Hash, generation uint64) error {
	run, err := c.k.gate("chain.SetBlockMinedSet")
	if !run {
		return err
	}

	callErr := c.ClientI.SetBlockMinedSet(ctx, hash, generation)
	if err == nil {
		return callErr
	}

	c.k.die()

	return err
}

func (c *killChain) SetBlockSubtreesSet(ctx context.Context, hash *chainhash.Hash) error {
	run, err := c.k.gate("chain.SetBlockSubtreesSet")
	if !run {
		return err
	}

	callErr := c.ClientI.SetBlockSubtreesSet(ctx, hash)
	if err == nil {
		return callErr
	}

	c.k.die()

	return err
}

// restart stands for the next process: the same stores, a block validation with nothing in memory
// and the blockchain store opened again, so no in-memory reservation survives.
func (h *preBindHarness) restart(utxoStore utxo.Store, subtreeStore blob.Store) {
	h.t.Helper()

	old := h.bv
	h.bv = &BlockValidation{
		logger:                        old.logger,
		settings:                      old.settings,
		utxoStore:                     utxoStore,
		subtreeStore:                  subtreeStore,
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](2 * time.Minute),
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		subtreeBlockHeightRetention:   old.subtreeBlockHeightRetention,
	}
	h.openFileChain()
}

// recoverByCatchup is what the next process does when catch-up meets the block again: quick
// validation until it is stored, then the setMined worker's run for a block not yet marked mined.
func (h *preBindHarness) recoverByCatchup(block *model.Block) error {
	h.t.Helper()

	var err error

	for attempt := 0; attempt < 3; attempt++ {
		if stored, _ := h.chain.GetBlockExists(h.ctx, block.Hash()); stored {
			break
		}

		err = h.bv.quickValidateBlock(h.ctx, sameBlock(block), "peer", "")
	}

	if err != nil {
		return err
	}

	return h.setMinedAsTheWorkerDoes(block)
}

// setMinedAsTheWorkerDoes runs the setMined worker's step for block when it is not marked mined.
func (h *preBindHarness) setMinedAsTheWorkerDoes(block *model.Block) error {
	h.t.Helper()

	_, meta, err := h.chain.GetBlockHeader(h.ctx, block.Hash())
	if err != nil || meta.MinedSet {
		return err
	}

	if err = h.bv.setTxMinedStatus(h.ctx, block.Hash()); err != nil {
		err = h.bv.retrySetMinedAfterHeal(h.ctx, block.Hash(), err)
	}

	return err
}

// childOf builds and stores the body of a block on top of f.block whose transactions spend the
// three chain tips of f, so the tip moves only if f's outputs are where a clean run leaves them.
func (h *preBindHarness) childOf(f interruptedBlock) *model.Block {
	h.t.Helper()

	spends := []*bt.Tx{preBindSpendOf(h.t, f.txs[2], 6_000), preBindSpendOf(h.t, f.txs[4], 7_000), preBindSpendOf(h.t, f.txs[6], 7_000)}
	coinbase := preBindCoinbase(h.t, 0xd0)
	_, roots, merkleRoot := h.multiSubtreeBody(coinbase, [][]*bt.Tx{spends})

	child := h.newPreBindBlock(coinbase, roots, merkleRoot, uint64(len(spends)+1))
	child.Header.HashPrevBlock = f.block.Hash()
	child.Height = f.block.Height + 1

	for ok, _, _ := child.Header.HasMetTargetDifficulty(); !ok; ok, _, _ = child.Header.HasMetTargetDifficulty() {
		child.Header.Nonce++
	}

	return child
}

// crashRun is one kill: a fresh harness, quick validation of the block on stores that die at the
// write numbered at, then the next process recovering by recover. It returns the killed run's
// write names and the recovery's error, or the first broken property.
func crashRun(t *testing.T, mode crashMode, at int, lostReply bool, recoverBlock func(h *preBindHarness, f interruptedBlock) error) (names []string, failure string) {
	h := newCrashHarness(t, mode)
	h.bv.settings.DataFolder = t.TempDir()
	h.openFileChain()

	f := h.interruptedBlock()
	child := h.childOf(f)

	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()

	k := &killSwitch{at: at, lostReply: lostReply, onDeath: cancel}
	utxoStore, subtreeStore, chain := h.bv.utxoStore, h.bv.subtreeStore, h.bv.blockchainClient

	h.bv.utxoStore = &killUtxoStore{Store: utxoStore, k: k}
	h.bv.subtreeStore = &killBlobStore{Store: subtreeStore, k: k}
	h.bv.blockchainClient = &killChain{ClientI: chain, k: k}

	server, catchupCtx := h.newAbortServer()
	server.blockchainClient = h.bv.blockchainClient
	server.subtreeStore = h.bv.subtreeStore
	catchupCtx.blockUpTo = f.block

	writeJobsChan := make(chan *SubtreeWriteJob, 16)
	g, gCtx := errgroup.WithContext(ctx)
	g.Go(func() error { return h.bv.subtreeWriteWorker(gCtx, writeJobsChan) })

	_, _ = server.tryQuickValidation(ctx, f.block, catchupCtx, "peer", "http://peer", writeJobsChan, nil)

	close(writeJobsChan)
	_ = g.Wait()

	k.mu.Lock()
	names = append([]string(nil), k.names...)
	k.mu.Unlock()

	h.restart(utxoStore, subtreeStore)

	if err := recoverBlock(h, f); err != nil {
		return names, "recovery failed: " + err.Error()
	}

	return names, h.blockCompleteFailure(f, child)
}

// blockCompleteFailure is requireBlockComplete as a value, and then quick validation of child.
func (h *preBindHarness) blockCompleteFailure(f interruptedBlock, child *model.Block) string {
	_, blockMeta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
	if err != nil {
		return "block not stored: " + err.Error()
	}

	if !blockMeta.MinedSet {
		return "mined_set is false"
	}

	for _, tx := range f.txs {
		record, err := h.utxoStore.Get(h.ctx, tx.TxIDChainHash())
		if err != nil {
			return "record missing: " + tx.TxID()
		}

		if !slices.Contains(record.BlockIDs, blockMeta.ID) {
			return "record not tagged with the stored id: " + tx.TxID()
		}

		if record.Locked {
			return "record still locked: " + tx.TxID()
		}
	}

	for key, spender := range h.outputSpenders(f) {
		if spender == "" {
			return "input never spent: " + key
		}
	}

	if err := h.bv.quickValidateBlock(h.ctx, child, "peer", ""); err != nil {
		return "the tip does not move: " + err.Error()
	}

	return ""
}

// Kill quick validation at every write it makes, before the write and after it with its reply lost,
// then recover in the next process the way catch-up does. Every kill must end with the block
// complete and its child validating.
func TestQuickValidate_KillAtEveryWrite_CatchupRecovers(t *testing.T) {
	forEachCrashMode(t, func(t *testing.T, mode crashMode) {
		names, failure := crashRun(t, mode, 0, false, func(h *preBindHarness, f interruptedBlock) error { return nil })
		require.Empty(t, failure, "the clean run must complete the block")

		t.Logf("a clean run makes %d writes: %v", len(names), names)

		for at := 1; at <= len(names); at++ {
			for _, lostReply := range []bool{false, true} {
				t.Run(fmt.Sprintf("write %d %s lost reply %t", at, names[at-1], lostReply), func(t *testing.T) {
					_, failure := crashRun(t, mode, at, lostReply, func(h *preBindHarness, f interruptedBlock) error { return h.recoverByCatchup(f.block) })
					require.Empty(t, failure)
				})
			}
		}
	})
}

// crashHealRun kills the setMined worker's step at the write numbered at, for a block an older build
// stored without the records its cut quick validation never wrote, then runs the step again in the
// next process.
func crashHealRun(t *testing.T, mode crashMode, at int, lostReply bool) (names []string, failure string) {
	h := newCrashHarness(t, mode)

	f := h.interruptedBlock()
	h.storedWithoutItsRecords(f, interruptionCuts[1])
	child := h.childOf(f)

	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()

	k := &killSwitch{at: at, lostReply: lostReply, onDeath: cancel}
	utxoStore, subtreeStore, chain := h.bv.utxoStore, h.bv.subtreeStore, h.bv.blockchainClient

	h.bv.utxoStore = &killUtxoStore{Store: utxoStore, k: k}
	h.bv.subtreeStore = &killBlobStore{Store: subtreeStore, k: k}
	h.bv.blockchainClient = &killChain{ClientI: chain, k: k}

	if err := h.bv.setTxMinedStatus(ctx, f.block.Hash()); err != nil {
		_ = h.bv.retrySetMinedAfterHeal(ctx, f.block.Hash(), err)
	}

	k.mu.Lock()
	names = append([]string(nil), k.names...)
	k.mu.Unlock()

	h.restart(utxoStore, subtreeStore)

	if err := h.setMinedAsTheWorkerDoes(f.block); err != nil {
		return names, "recovery failed: " + err.Error()
	}

	return names, h.blockCompleteFailure(f, child)
}

// Kill the setMined worker's heal of a block stored without its records at every write, then run the
// worker again in the next process. Every kill must end with the block complete and its child valid.
func TestSetMined_KillAtEveryWriteOfTheHeal_NextRunRecovers(t *testing.T) {
	forEachCrashMode(t, func(t *testing.T, mode crashMode) {
		names, failure := crashHealRun(t, mode, 0, false)
		require.Empty(t, failure, "the clean run must complete the block")

		t.Logf("a clean heal makes %d writes: %v", len(names), names)

		for at := 1; at <= len(names); at++ {
			for _, lostReply := range []bool{false, true} {
				t.Run(fmt.Sprintf("write %d %s lost reply %t", at, names[at-1], lostReply), func(t *testing.T) {
					_, failure := crashHealRun(t, mode, at, lostReply)
					require.Empty(t, failure)
				})
			}
		}
	})
}

// Kill quick validation at every write, then recover with legacy alone and the unified route off,
// as on Aerospike: full validation's store, which carries no id, and on its refusal quick
// validation as processBlockFound runs it; then the setMined worker's step.
func TestQuickValidate_KillAtEveryWrite_LegacyAloneRecovers(t *testing.T) {
	forEachCrashMode(t, func(t *testing.T, mode crashMode) {
		names, _ := crashRun(t, mode, 0, false, func(h *preBindHarness, f interruptedBlock) error { return nil })

		for at := 1; at <= len(names); at++ {
			for _, lostReply := range []bool{false, true} {
				t.Run(fmt.Sprintf("write %d %s lost reply %t", at, names[at-1], lostReply), func(t *testing.T) {
					_, failure := crashRun(t, mode, at, lostReply, func(h *preBindHarness, f interruptedBlock) error {
						if stored, _ := h.chain.GetBlockExists(h.ctx, f.block.Hash()); !stored {
							err := h.chain.AddBlock(h.ctx, blockForQuickValidationRetry(f.block), "legacy")
							if errors.Is(err, errors.ErrBlockQuickValidationUnfinished) {
								server, _ := h.newAbortServer()
								err = server.quickValidateLegacyBlock(h.ctx, blockForQuickValidationRetry(f.block), "peer", "legacy")
							}

							if err != nil {
								return err
							}
						}

						if stored, err := h.chain.GetBlock(h.ctx, f.block.Hash()); err != nil {
							return err
						} else if stored.SizeInBytes != f.block.SizeInBytes {
							return errors.NewProcessingError("stored with size %d, not %d", stored.SizeInBytes, f.block.SizeInBytes)
						}

						return h.setMinedAsTheWorkerDoes(f.block)
					})
					require.Empty(t, failure)
				})
			}
		}
	})
}

// crashMode is one store and lock setting the kill tests run on.
type crashMode struct {
	backend  string
	skipLock bool
	url      *url.URL
	sets     *atomic.Int64
}

// forEachCrashMode runs fn on SQLite and on one Aerospike container, each with the UTXO lock taken
// and skipped. Each run on Aerospike gets a set of its own, since every run writes the same
// transactions.
func forEachCrashMode(t *testing.T, fn func(t *testing.T, mode crashMode)) {
	var aerospikeURL *url.URL

	parent := t
	sets := &atomic.Int64{}

	for _, backend := range []string{"sqlite", "aerospike"} {
		for _, skipLock := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s skip lock %t", backend, skipLock), func(t *testing.T) {
				mode := crashMode{backend: backend, skipLock: skipLock, sets: sets}

				if backend == "aerospike" {
					if aerospikeURL == nil {
						raw, cleanup, err := aerospiketest.InitAerospikeContainer()
						if err != nil {
							t.Skipf("Aerospike container not available: %v", err)
						}

						parent.Cleanup(func() { _ = cleanup() })

						aerospikeURL, err = url.Parse(raw)
						require.NoError(t, err)
					}

					mode.url = aerospikeURL
				}

				fn(t, mode)
			})
		}
	}
}

// newCrashHarness is a preBindHarness on mode's store and lock setting.
func newCrashHarness(t *testing.T, mode crashMode) *preBindHarness {
	h := newPreBindHarness(t, nil)
	h.useCheckpointAbove()
	h.bv.settings.BlockValidation.QuickValidateSkipUtxoLock = mode.skipLock

	if mode.backend != "aerospike" {
		return h
	}

	u := *mode.url
	q := u.Query()
	q.Set("set", fmt.Sprintf("crash%d", mode.sets.Add(1)))
	u.RawQuery = q.Encode()

	store, err := aerospikestore.New(h.ctx, ulogger.TestLogger{}, h.bv.settings, &u)
	require.NoError(t, err)
	require.NoError(t, store.SetBlockHeight(preBindHeight))

	h.utxoStore = store
	h.bv.utxoStore = store

	return h
}

// A quick validation cut after all its creates leaves every record present, tagged with the id it
// reserved, and the second-wave inputs unspent. A route that stores the block under a new id makes
// setMined succeed, so only the unstored id it finds on the records can start the heal.
func TestSetMined_CutAfterAllCreates_StoredUnderANewID_HealedAndMarked(t *testing.T) {
	want := cleanSpenders(t)

	h := newPreBindHarness(t, nil)
	h.useCheckpointAbove()
	h.bv.settings.DataFolder = t.TempDir()
	store := h.openFileChain()

	f := h.interruptedBlock()
	h.cutQuickValidation(f, interruptionCuts[2])

	_, err := store.GetDB().ExecContext(h.ctx, `DELETE FROM block_id_reservations WHERE hash = $1`, f.block.Hash()[:])
	require.NoError(t, err)
	h.openFileChain()

	require.NoError(t, h.chain.AddBlock(h.ctx, sameBlock(f.block), "legacy"), "another route stores it under a new id")
	require.NoError(t, h.bv.setTxMinedStatus(h.ctx, f.block.Hash()))

	_, blockMeta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
	require.NoError(t, err)
	require.False(t, blockMeta.Invalid, "the extra id must not invalidate the block")

	h.requireBlockComplete(f, want)
}

// A store call can land in part: on Aerospike a combined call spends each input in a batch and then
// creates the record, so a kill between them leaves the spends with no record. Quick validation must
// finish the block from that state, on both stores and with the lock taken or skipped.
func TestQuickValidate_CombinedCallLandsInPart_RetryFinishes(t *testing.T) {
	want := cleanSpenders(t)

	forEachCrashMode(t, func(t *testing.T, mode crashMode) {
		for _, landed := range []struct {
			name string
			txs  []int
		}{
			{name: "one transaction's spends", txs: []int{0}},
			{name: "every combined call's spends", txs: []int{0, 3, 5}},
		} {
			t.Run(landed.name, func(t *testing.T) {
				h := newCrashHarness(t, mode)
				f := h.interruptedBlock()

				parentOf := map[chainhash.Hash]*bt.Tx{}
				for _, parent := range f.parents {
					parentOf[*parent.TxIDChainHash()] = parent
				}

				for _, i := range landed.txs {
					spender := f.txs[i].Clone()
					for _, in := range spender.Inputs {
						out := parentOf[*in.PreviousTxIDChainHash()].Outputs[in.PreviousTxOutIndex]
						in.PreviousTxSatoshis, in.PreviousTxScript = out.Satoshis, out.LockingScript
					}

					_, err := h.utxoStore.Spend(h.ctx, spender, f.block.Height)
					require.NoError(t, err, "precondition: the spends land")

					_, err = h.utxoStore.Get(h.ctx, f.txs[i].TxIDChainHash())
					require.ErrorIs(t, err, errors.ErrTxNotFound, "precondition: the record does not")
				}

				require.NoError(t, h.bv.quickValidateBlock(h.ctx, sameBlock(f.block), "peer", ""))
				h.requireBlockComplete(f, want)
			})
		}
	})
}
