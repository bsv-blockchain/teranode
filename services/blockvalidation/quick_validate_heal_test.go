package blockvalidation

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	aerospikestore "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/mock"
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
	return h.interruptedBlockWidening(-1)
}

// interruptedBlockWidening is interruptedBlock with four more outputs on txs[wide], so on an
// Aerospike store with two outputs a record that transaction takes three records.
func (h *preBindHarness) interruptedBlockWidening(wide int) interruptedBlock {
	return h.interruptedBlockBuilt(wide, false)
}

// interruptedBlockBuilt is interruptedBlockWidening, with an eighth transaction when unspendable: one
// spending a fourth stored parent into a single OP_FALSE OP_RETURN output, so it has no spendable output.
func (h *preBindHarness) interruptedBlockBuilt(wide int, unspendable bool) interruptedBlock {
	h.t.Helper()

	p1, p2, p3 := h.storeExtendedParent(0xc1), h.storeExtendedParent(0xc2), h.storeExtendedParent(0xc3)

	built := 0
	spend := func(parent *bt.Tx, satoshis uint64) *bt.Tx {
		tx := preBindSpendOf(h.t, parent, satoshis)
		if built == wide {
			for range 4 {
				tx.Outputs = append(tx.Outputs, &bt.Output{Satoshis: 100, LockingScript: tx.Outputs[0].LockingScript})
			}
		}

		built++

		return tx
	}

	a1 := spend(p1, 9_000)
	a2 := spend(a1, 8_000)
	a3 := spend(a2, 7_000)
	b1 := spend(p2, 9_000)
	b2 := spend(b1, 8_000)
	c1 := spend(p3, 9_000)
	c2 := spend(c1, 8_000)

	txs := []*bt.Tx{a1, a2, a3, b1, b2, c1, c2}
	parents := []*bt.Tx{p1, p2, p3}

	if unspendable {
		p4 := h.storeExtendedParent(0xc4)
		data := preBindSpendOf(h.t, p4, 0)
		data.Outputs[0].LockingScript = bscript.NewFromBytes([]byte{0x00, 0x6a, 0x04, 'd', 'a', 't', 'a'})
		require.True(h.t, utxo.HasNoSpendableOutputs(data, false, preBindHeight+1, h.bv.settings.ChainCfgParams.GenesisActivationHeight), "precondition: the transaction has no spendable output")

		txs = append(txs, data)
		parents = append(parents, p4)
	}

	// The first subtree holds the coinbase and seven transactions, a power of two; the unspendable
	// transaction goes in a second.
	bodies := [][]*bt.Tx{txs[:7]}
	if unspendable {
		bodies = append(bodies, txs[7:])
	}

	coinbase := preBindCoinbase(h.t, 0xc0)
	_, roots, merkleRoot := h.multiSubtreeBody(coinbase, bodies)

	block := h.newPreBindBlock(coinbase, roots, merkleRoot, uint64(len(txs)+1))

	block.SizeInBytes = uint64(model.BlockHeaderSize + 1 + coinbase.Size())
	for _, tx := range txs {
		block.SizeInBytes += uint64(tx.Size())
	}

	return interruptedBlock{block: block, txs: txs, parents: parents}
}

// fullValidationCreates writes a record for every transaction of f, with no block id, as legacy's
// full validation does before its store: subtree validation creates each transaction, unspendable
// ones included. A record a cut quick validation already wrote is left as it is.
func (h *preBindHarness) fullValidationCreates(f interruptedBlock) {
	h.fullValidationCreatesOf(f, f.txs)
}

// fullValidationCreatesOf is fullValidationCreates for txs only, as a full validation cut short leaves.
func (h *preBindHarness) fullValidationCreatesOf(f interruptedBlock, txs []*bt.Tx) {
	h.t.Helper()

	for _, tx := range txs {
		_, _, err := h.utxoStore.SpendAndCreate(h.ctx, extendedIn(f, tx), f.block.Height, utxo.WithIgnoreLocked(true))
		if err != nil && !errors.Is(err, errors.ErrTxExists) {
			require.NoError(h.t, err, "full validation's create of %s", tx.TxID())
		}
	}
}

// unstoredIDsOn returns the ids f's records carry that no stored block holds.
func (h *preBindHarness) unstoredIDsOn(f interruptedBlock) []uint32 {
	h.t.Helper()

	var unstored []uint32

	for _, tx := range f.txs {
		record, err := h.utxoStore.Get(h.ctx, tx.TxIDChainHash(), fields.BlockIDs)
		if errors.Is(err, errors.ErrTxNotFound) {
			continue
		}

		require.NoError(h.t, err)

		for _, id := range record.BlockIDs {
			if _, err := h.chain.GetBlockByID(h.ctx, uint64(id)); errors.Is(err, errors.ErrBlockNotFound) {
				unstored = append(unstored, id)
			} else {
				require.NoError(h.t, err)
			}
		}
	}

	return unstored
}

// extendedIn returns tx with each input extended from its parent among f's transactions and parents.
func extendedIn(f interruptedBlock, tx *bt.Tx) *bt.Tx {
	byID := map[chainhash.Hash]*bt.Tx{}
	for _, known := range append(append([]*bt.Tx{}, f.parents...), f.txs...) {
		byID[*known.TxIDChainHash()] = known
	}

	extended := tx.Clone()
	for _, in := range extended.Inputs {
		out := byID[*in.PreviousTxIDChainHash()].Outputs[in.PreviousTxOutIndex]
		in.PreviousTxSatoshis, in.PreviousTxScript = out.Satoshis, out.LockingScript
	}

	return extended
}

// requireEveryRecordTagged asserts the block is marked mined and every transaction of f has a record
// carrying the block's stored id and no unmined mark.
func (h *preBindHarness) requireEveryRecordTagged(f interruptedBlock) {
	h.t.Helper()

	_, blockMeta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
	require.NoError(h.t, err)

	require.True(h.t, blockMeta.MinedSet, "the block must be marked mined")

	for i, tx := range f.txs {
		record, err := h.utxoStore.Get(h.ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.SubtreeIdxs, fields.UnminedSince)
		require.NoError(h.t, err, "record of %s", tx.TxID())

		at := slices.Index(record.BlockIDs, blockMeta.ID)
		require.GreaterOrEqual(h.t, at, 0, "the record of %s must carry the stored block's id", tx.TxID())
		require.Equal(h.t, i/7, record.SubtreeIdxs[at], "the record of %s must carry its subtree's index", tx.TxID()) // seven transactions in the first subtree
		require.Zero(h.t, record.UnminedSince, "the record of %s must not be left marked unmined", tx.TxID())
	}
}

// cutQuickValidation runs quick validation of f.block on a store cut as cut says, and then leaves
// the block's .subtree file on disk, as the async route's writer does while the creates run.
func (h *preBindHarness) cutQuickValidation(f interruptedBlock, cut interruptionCut) {
	h.t.Helper()

	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()

	h.bv.settings.BlockValidation.SubtreeBatchPrefetchDepth = 0

	if cut == notCut {
		_, err := h.bv.processBlockSubtrees(ctx, f.block, false, nil)
		require.NoError(h.t, err, "precondition: the run finishes")
	} else {
		store := h.bv.utxoStore
		h.bv.utxoStore = &cutStore{Store: store, firstWave: cut.firstWave, spends: cut.spends, onCut: cancel}

		_, err := h.bv.processBlockSubtrees(ctx, f.block, false, nil)
		h.bv.utxoStore = store

		require.Error(h.t, err, "precondition: the cut must stop the run")
	}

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

// notCut is a run that finishes: quick validation writes every record it does not skip.
var notCut = interruptionCut{name: "not cut", firstWave: -1}

var interruptionCuts = []interruptionCut{
	{name: "cut after zero creates", firstWave: 0},
	{name: "cut after three creates", firstWave: 3},
	{name: "cut after all creates", firstWave: 7},
	{name: "cut during the spends", firstWave: 7, spends: 2},
}

// interruptionCutNamed returns the interruptionCut called name.
func interruptionCutNamed(t *testing.T, name string) interruptionCut {
	t.Helper()

	for _, cut := range interruptionCuts {
		if cut.name == name {
			return cut
		}
	}

	t.Fatalf("no interruption cut named %q", name)

	return interruptionCut{}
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
		record, err := h.utxoStore.Get(h.ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.Locked, fields.UnminedSince)
		require.NoError(h.t, err, "every record of the block must exist: %s", tx.TxID())
		require.Contains(h.t, record.BlockIDs, blockMeta.ID, "the record must carry the stored block's id")
		require.False(h.t, record.Locked, "the record must be spendable")
		require.Zero(h.t, record.UnminedSince, "the record must not be left marked unmined: %s", tx.TxID())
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
		for _, byCatchup := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s finished by catch-up with quick validation off %t", cut.name, byCatchup), func(t *testing.T) {
				h := newPreBindHarness(t, nil)
				h.useCheckpointAbove()

				f := h.interruptedBlock()
				h.cutQuickValidation(f, cut)

				// Full validation's store: the block it builds carries no id.
				err := h.chain.AddBlock(h.ctx, sameBlock(f.block), "legacy")
				require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished, "a route other than quick validation must not store the block")
				h.requireNotStored(f.block)

				if byCatchup {
					require.NoError(t, h.finishByCatchupWithQuickValidationOff(sameBlock(f.block)), "catch-up must finish the block")
				} else {
					require.NoError(t, h.bv.quickValidateBlock(h.ctx, sameBlock(f.block), "peer", ""), "quick validation must finish the block")
				}

				h.requireBlockComplete(f, want)
			})
		}
	}
}

// finishByCatchupWithQuickValidationOff runs block through catch-up's block loop with
// blockvalidation_quick_validate_below_checkpoint off and a checkpoint proven at the block's height.
func (h *preBindHarness) finishByCatchupWithQuickValidationOff(block *model.Block) error {
	h.t.Helper()

	h.bv.settings.BlockValidation.QuickValidateBelowCheckpoint = false
	h.bv.settings.BlockValidation.OptimisticMining = false
	subtrees := &subtreevalidation.MockSubtreeValidation{}
	subtrees.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	h.t.Cleanup(func() { subtrees.AssertExpectations(h.t) })
	h.bv.subtreeValidationClient = subtrees

	srv := &Server{
		logger: ulogger.TestLogger{}, settings: h.bv.settings, blockchainClient: h.chain, utxoStore: h.utxoStore,
		blockValidation: h.bv, headerChainCache: catchup.NewHeaderChainCache(ulogger.TestLogger{}),
	}
	catchupCtx := &CatchupContext{blockUpTo: block, baseURL: "http://peer", peerID: "peer", provenWithQuickValidationOff: true, highestCheckpointHeight: block.Height}

	writeJobs := make(chan *SubtreeWriteJob, 16)
	go func() { _ = h.bv.subtreeWriteWorker(h.ctx, writeJobs) }()

	defer close(writeJobs)

	input := make(chan blockForValidation, 1)
	input <- blockForValidation{block: block}
	close(input)

	var size atomic.Int64
	size.Store(1)

	return srv.validateBlocksOnChannel(input, h.ctx, catchupCtx, &size, writeJobs)
}

// Quick validation is cut and full validation writes some or all records, unspendable ones included,
// and is refused; legacy's hand-back must then store the block mined, every record tagged with its
// block and subtree and none left marked unmined.
func TestQuickValidate_FinishAfterFullValidation_TagsEveryRecord(t *testing.T) {
	forEachCrashMode(t, func(t *testing.T, mode crashMode) {
		for _, tc := range []struct {
			name    string
			cut     interruptionCut
			written func(f interruptedBlock) []*bt.Tx
		}{
			{"quick validation cut after all creates", interruptionCuts[2], func(f interruptedBlock) []*bt.Tx { return f.txs }},
			{"quick validation cut after three creates", interruptionCuts[1], func(f interruptedBlock) []*bt.Tx { return f.txs }},
			{"full validation cut after one record and the unspendable one", interruptionCuts[0], func(f interruptedBlock) []*bt.Tx { return []*bt.Tx{f.txs[0], f.txs[7]} }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := newCrashHarness(t, mode)
				h.bv.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = true

				f := h.interruptedBlockBuilt(-1, true)
				h.cutQuickValidation(f, tc.cut)
				h.fullValidationCreatesOf(f, tc.written(f))

				require.ErrorIs(t, h.chain.AddBlock(h.ctx, sameBlock(f.block), "legacy"), errors.ErrBlockQuickValidationUnfinished)

				server, _ := h.newAbortServer()
				require.NoError(t, server.quickValidateLegacyBlock(h.ctx, blockForQuickValidationRetry(f.block), "peer", "legacy"))

				h.requireEveryRecordTagged(f)
			})
		}
	})
}

// A first attempt finds no record, so it looks up none of the unspendable transactions it skips;
// a failed lookup on a later attempt leaves the block unstored for the next one to finish.
func TestQuickValidate_UnspendableLookup(t *testing.T) {
	forEachCrashModeOn(t, []string{"sqlite"}, func(t *testing.T, mode crashMode) {
		if !mode.skipLock {
			t.Skip("an unspendable transaction is skipped only with the lock skipped")
		}

		t.Run("a first attempt looks nothing up", func(t *testing.T) {
			h := newCrashHarness(t, mode)
			h.bv.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = true

			f := h.interruptedBlockBuilt(-1, true)
			lookups := &unspendableLookupStore{Store: h.bv.utxoStore, hash: *f.txs[7].TxIDChainHash()}
			h.bv.utxoStore = lookups

			require.NoError(t, h.bv.quickValidateBlock(h.ctx, sameBlock(f.block), "peer", ""))
			require.Zero(t, lookups.calls.Load(), "a first attempt must not look up the unspendable transaction")
		})

		for _, tc := range []struct {
			name             string
			callErr, itemErr error
		}{
			{name: "the lookup fails", callErr: errors.NewStorageError("lookup failed")},
			{name: "the record's lookup fails", itemErr: errors.NewStorageError("record lookup failed")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := newCrashHarness(t, mode)
				h.bv.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = true

				f := h.interruptedBlockBuilt(-1, true)
				h.cutQuickValidation(f, interruptionCuts[2])
				h.fullValidationCreates(f)

				store := h.bv.utxoStore
				h.bv.utxoStore = &unspendableLookupStore{Store: store, hash: *f.txs[7].TxIDChainHash(), callErr: tc.callErr, itemErr: tc.itemErr}
				require.Error(t, h.bv.quickValidateBlock(h.ctx, sameBlock(f.block), "peer", ""))
				h.requireNotStored(f.block)

				h.bv.utxoStore = store
				require.NoError(t, h.bv.quickValidateBlock(h.ctx, sameBlock(f.block), "peer", ""))
				h.requireEveryRecordTagged(f)
			})
		}
	})
}

// unspendableLookupStore counts the lookups that include hash, and fails them with callErr, or with
// itemErr on hash's item.
type unspendableLookupStore struct {
	utxo.Store
	hash             chainhash.Hash
	callErr, itemErr error
	calls            atomic.Int64
}

func (s *unspendableLookupStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	at := slices.IndexFunc(items, func(item *utxo.UnresolvedMetaData) bool { return item.Hash == s.hash })
	if at < 0 {
		return s.Store.BatchDecorate(ctx, items, fieldNames...)
	}

	s.calls.Add(1)

	if s.callErr != nil {
		return s.callErr
	}

	if err := s.Store.BatchDecorate(ctx, items, fieldNames...); err != nil {
		return err
	}

	if s.itemErr != nil {
		items[at].Err = s.itemErr
	}

	return nil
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

	// setMined needs every record, so the heal writes the unspendable ones quick validation skips.
	t.Run("with the lock and unspendable records skipped, the heal writes the unspendable record too", func(t *testing.T) {
		h := newPreBindHarness(t, nil)
		h.useCheckpointAbove()
		h.bv.settings.BlockValidation.QuickValidateSkipUtxoLock = true
		h.bv.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = true

		f := h.interruptedBlockBuilt(-1, true)
		h.storedWithoutItsRecords(f, interruptionCuts[0])

		err := h.bv.setTxMinedStatus(h.ctx, f.block.Hash())
		require.Error(t, err, "precondition: setMined fails on the records the cut run never wrote")

		require.NoError(t, h.bv.retrySetMinedAfterHeal(h.ctx, f.block.Hash(), err))
		h.requireEveryRecordTagged(f)
	})

	// Quick validation writes no record for an unspendable transaction and spends its input after the
	// batch's creates. Finished or cut before that spend, setMined fails on the missing record, and the
	// heal writes it with its input spent by it.
	for _, tc := range []struct {
		name string
		cut  interruptionCut
		// inputSpent is whether the run spent the unspendable transaction's input before the heal.
		inputSpent bool
	}{
		{name: "a finished run's skipped record is written by the heal", cut: notCut, inputSpent: true},
		{name: "cut before the unspendable transaction's spend, the heal spends its input", cut: interruptionCutNamed(t, "cut after all creates")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPreBindHarness(t, nil)
			h.useCheckpointAbove()
			h.bv.settings.BlockValidation.QuickValidateSkipUtxoLock = true
			h.bv.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = true

			f := h.interruptedBlockBuilt(-1, true)
			h.storedWithoutItsRecords(f, tc.cut)

			unspendable := f.txs[7]
			in := unspendable.Inputs[0]
			spent := fmt.Sprintf("%s:%d", in.PreviousTxIDStr(), in.PreviousTxOutIndex)

			spenderBefore := ""
			if tc.inputSpent {
				spenderBefore = unspendable.TxID()
			}

			require.Equal(t, spenderBefore, h.outputSpenders(f)[spent], "precondition: the input's spender before the heal")

			err := h.bv.setTxMinedStatus(h.ctx, f.block.Hash())
			require.Error(t, err, "precondition: setMined fails on the missing record")

			require.NoError(t, h.bv.retrySetMinedAfterHeal(h.ctx, f.block.Hash(), err))
			h.requireEveryRecordTagged(f)
			require.Equal(t, unspendable.TxID(), h.outputSpenders(f)[spent], "the input is spent by the unspendable transaction")
		})
	}

	// Each case leaves setMined's failure and then heals the block with a second call where it says.
	for _, tc := range []struct {
		name string
		// first runs the first heal, which may not finish the block.
		first func(h *preBindHarness, f interruptedBlock, setMinedErr error)
	}{
		{"retention 0 prunes nothing, so the heal runs however far the chain is", func(h *preBindHarness, f interruptedBlock, setMinedErr error) {
			h.bv.settings.GlobalBlockHeightRetention = 0
		}},
		{"a heal whose pass fails runs again on the next failure", func(h *preBindHarness, f interruptedBlock, setMinedErr error) {
			store := h.bv.utxoStore
			h.bv.utxoStore = &cutStore{Store: store, firstWave: 1, onCut: func() {}}
			require.Error(h.t, h.bv.retrySetMinedAfterHeal(h.ctx, f.block.Hash(), setMinedErr), "precondition: the pass fails")
			h.bv.utxoStore = store
		}},
		{"a cancelled run does not start the heal", func(h *preBindHarness, f interruptedBlock, setMinedErr error) {
			reads := &faultyChain{ClientI: h.bv.blockchainClient}
			h.bv.blockchainClient = reads

			ctx, cancel := context.WithCancel(h.ctx)
			cancel()

			require.Equal(h.t, setMinedErr, h.bv.retrySetMinedAfterHeal(ctx, f.block.Hash(), setMinedErr))
			require.Zero(h.t, reads.getBlocks.Load(), "the heal must not read the block")
			h.bv.blockchainClient = reads.ClientI
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPreBindHarness(t, nil)
			h.useCheckpointAbove()

			f := h.interruptedBlock()
			h.storedWithoutItsRecords(f, interruptionCuts[1])

			err := h.bv.setTxMinedStatus(h.ctx, f.block.Hash())
			require.Error(t, err)

			tc.first(h, f, err)

			if err = h.bv.setTxMinedStatus(h.ctx, f.block.Hash()); err != nil {
				err = h.bv.retrySetMinedAfterHeal(h.ctx, f.block.Hash(), err)
			}

			require.NoError(t, err)
			h.requireBlockComplete(f, want)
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

// A heal killed after it marked the records can leave an input unspent with every record present.
// Past half the retention the heal cannot run again, so setMined must leave the block unmarked.
func TestSetMined_InterruptedHealPastTheRetention_LeavesTheBlockUnmarked(t *testing.T) {
	want := cleanSpenders(t)

	for _, rewind := range []bool{false, true} {
		t.Run(fmt.Sprintf("reservations cleared by a rewind %t", rewind), func(t *testing.T) {
			h := newCrashHarness(t, crashMode{backend: "sqlite"})
			f := h.interruptedBlock()
			h.storedWithoutItsRecords(f, interruptionCuts[0])

			_, meta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
			require.NoError(t, err)

			_, err = h.utxoStore.Create(h.ctx, extendedIn(f, f.txs[1]), f.block.Height, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: meta.ID, BlockHeight: f.block.Height}))
			require.NoError(t, err)
			h.fullValidationCreatesOf(f, f.txs[2:])

			// The heal marks the records, writes the parent's and dies before it spends the child's input.
			stored, err := h.chain.GetBlock(h.ctx, f.block.Hash())
			require.NoError(t, err)

			existing, _, _, _, err := h.bv.countMissingRecords(h.ctx, stored, nil)
			require.NoError(t, err)

			markerID, err := h.bv.healMarkerID(h.ctx, f.block.Hash())
			require.NoError(t, err)
			require.NoError(t, h.bv.setBlockIDOn(h.ctx, stored, markerID, existing, false))
			h.fullValidationCreatesOf(f, f.txs[:1])

			if rewind { // the rewind tool clears every reservation before it deletes blocks
				_, err = h.openFileChain().GetDB().ExecContext(h.ctx, `DELETE FROM block_id_reservations`)
				require.NoError(t, err)
				h.openFileChain()
			}

			h.bv.settings.GlobalBlockHeightRetention = 1 // half of it is 0, so the chain is already past it
			require.Error(t, h.setMinedAsTheWorkerDoes(f.block))

			_, meta, err = h.chain.GetBlockHeader(h.ctx, f.block.Hash())
			require.NoError(t, err)
			require.False(t, meta.MinedSet, "the block must stay unmarked while its heal cannot run")

			h.bv.settings.GlobalBlockHeightRetention = 288
			require.NoError(t, h.setMinedAsTheWorkerDoes(f.block))
			h.requireBlockComplete(f, want)
			require.Empty(t, h.unstoredIDsOn(f), "a finished heal takes every id no stored block holds off the records, the first mark included")

			// So a later run of setMined past half the retention, as after an operator clears mined_set,
			// finds nothing to refuse.
			require.NoError(t, h.chain.ClearBlockMinedSet(h.ctx, f.block.Hash()))
			h.bv.settings.GlobalBlockHeightRetention = 1
			require.NoError(t, h.bv.setTxMinedStatus(h.ctx, f.block.Hash()))
		})
	}
}

// The heal writes records only where no record can have been pruned, and only for a block quick
// validation can have written. Each row leaves setMined's failure as it was.
func TestSetMined_StoredWithoutItsRecords_HealRefusals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		before  func(h *preBindHarness)
		prepare func(h *preBindHarness, f interruptedBlock)
		// beforeHeal, when set, runs after setMined has failed and before the heal.
		beforeHeal func(h *preBindHarness)
	}{
		{"the block is not on the main chain", func(h *preBindHarness) {
			coinbase := preBindCoinbase(h.t, 0xca)
			require.NoError(h.t, h.chain.AddBlock(h.ctx, h.newPreBindBlock(coinbase, nil, coinbase.TxIDChainHash(), 1), "legacy"))
		}, func(*preBindHarness, interruptedBlock) {}, nil},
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
		}, nil},
		{"the block is above every checkpoint", nil, func(h *preBindHarness, _ interruptedBlock) {
			h.bv.settings.ChainCfgParams.Checkpoints = nil
		}, nil},
		{"the block is invalid", nil, func(h *preBindHarness, f interruptedBlock) {
			_, err := h.chain.InvalidateBlock(h.ctx, f.block.Hash())
			require.NoError(h.t, err)
		}, nil},
		{"the chain's height cannot be read", nil, func(*preBindHarness, interruptedBlock) {}, func(h *preBindHarness) {
			h.bv.blockchainClient = &faultyChain{ClientI: h.bv.blockchainClient, bestHeightErr: errors.NewServiceError("best height unavailable")}
		}},
		{"a record cannot be read", nil, func(*preBindHarness, interruptedBlock) {}, func(h *preBindHarness) {
			h.bv.utxoStore = &decorateErrStore{Store: h.bv.utxoStore, err: errors.NewStorageError("record unreadable")}
		}},
		{"the node runs at lanes, where the mined write it repairs stops", nil, func(*preBindHarness, interruptedBlock) {}, func(h *preBindHarness) {
			h.bv.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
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

			if tc.beforeHeal != nil {
				tc.beforeHeal(h)
			}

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

	require.Never(t, func() bool {
		_, retried := worker.setMinedRetries.Load(*f.block.Hash())
		return retried
	}, 300*time.Millisecond, 20*time.Millisecond, "a healed block is a success, not a failure to retry")

	h.requireBlockComplete(f, want)
}

// killSwitch stands for a process that dies at one write: every write to the UTXO store, the
// subtree store and the blockchain counts, the write numbered at fails, and every write after it
// fails too. With lostReply the write at lands and only its reply is lost, as a kill between the
// store's commit and the caller's next step leaves it. at 0 counts the writes of a clean run.
type killSwitch struct {
	mu        sync.Mutex
	at        int
	target    string // when set, the write named target dies instead of the one numbered at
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

	if k.target != "" && name != k.target || k.target == "" && (k.at == 0 || k.calls != k.at) {
		return true, nil
	}

	k.dead = true
	err = errors.NewProcessingError("the node died at write %d (%s)", k.calls, name)

	if !k.lostReply {
		k.die()
	}

	return k.lostReply, err
}

// isDead reports whether the node has died, without counting a write.
func (k *killSwitch) isDead() bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	return k.dead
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

// SetFromReader is a kill point of its own: the UTXO store streams an external transaction's
// file through it.
func (s *killBlobStore) SetFromReader(ctx context.Context, key []byte, fileType fileformat.FileType, reader io.ReadCloser, opts ...options.FileOption) error {
	run, err := s.k.gate("blob.SetFromReader " + fileType.String())
	if !run {
		_ = reader.Close()

		return err
	}

	callErr := s.Store.SetFromReader(ctx, key, fileType, reader, opts...)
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
		setMinedOverflow:              map[chainhash.Hash]struct{}{},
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
	return crashRunOf(t, mode, false, at, lostReply, recoverBlock)
}

// crashRunOf is crashRun, on a block with an unspendable transaction when unspendable, with quick
// validation skipping such a transaction's record as blockvalidation_skipUnspendableTxStorageDuringCatchup does.
func crashRunOf(t *testing.T, mode crashMode, unspendable bool, at int, lostReply bool, recoverBlock func(h *preBindHarness, f interruptedBlock) error) (names []string, failure string) {
	h := newCrashHarnessWithoutChain(t, mode)
	h.bv.settings.DataFolder = t.TempDir()
	h.bv.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = unspendable
	h.openFileChain()

	return h.crashAndRecover(h.interruptedBlockBuilt(-1, unspendable), &killSwitch{at: at, lostReply: lostReply}, recoverBlock)
}

// crashAndRecover is crashRun on h's stores for block f, killed by k.
func (h *preBindHarness) crashAndRecover(f interruptedBlock, k *killSwitch, recoverBlock func(h *preBindHarness, f interruptedBlock) error) (names []string, failure string) {
	child := h.childOf(f)

	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()

	k.onDeath = cancel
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
		record, err := h.utxoStore.Get(h.ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.Locked, fields.UnminedSince)
		if errors.Is(err, errors.ErrTxNotFound) && shouldSkipUnspendableCreate(!h.bv.quickValidateSkipsUtxoLock(f.block), h.bv.settings, tx, f.block.Height) {
			continue // quick validation writes no record for it, and no other route wrote one
		}

		if err != nil {
			return "record missing: " + tx.TxID()
		}

		if !slices.Contains(record.BlockIDs, blockMeta.ID) {
			return "record not tagged with the stored id: " + tx.TxID()
		}

		if record.Locked {
			return "record still locked: " + tx.TxID()
		}

		if record.UnminedSince != 0 {
			return "record left marked unmined: " + tx.TxID()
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
		names, failure := crashRunOf(t, mode, true, 0, false, func(h *preBindHarness, f interruptedBlock) error { return h.setMinedAsTheWorkerDoes(f.block) })
		require.Empty(t, failure, "the clean run must complete the block")

		t.Logf("a clean run makes %d writes: %v", len(names), names)

		for at := 1; at <= len(names); at++ {
			for _, lostReply := range []bool{false, true} {
				t.Run(fmt.Sprintf("write %d %s lost reply %t", at, names[at-1], lostReply), func(t *testing.T) {
					t.Parallel() // each kill run has stores of its own

					_, failure := crashRunOf(t, mode, true, at, lostReply, func(h *preBindHarness, f interruptedBlock) error { return h.recoverByCatchup(f.block) })
					require.Empty(t, failure)
				})
			}
		}
	})
}

// crashHealRun kills the setMined worker's step at the write numbered at, for a block an older build
// stored without the records its cut quick validation never wrote, then runs the step again in the
// next process.
func crashHealRun(t *testing.T, mode crashMode, leave func(h *preBindHarness, f interruptedBlock), at int, lostReply bool) (names []string, failure string) {
	h := newCrashHarnessWithoutChain(t, mode)

	f := h.interruptedBlock()
	leave(h, f)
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

	if unstored := h.unstoredIDsOn(f); len(unstored) > 0 {
		return names, fmt.Sprintf("records still name ids no stored block holds: %v", unstored)
	}

	return names, h.blockCompleteFailure(f, child)
}

// Kill the setMined worker's heal of a block stored without its records at every write, then run the
// worker again in the next process. Every kill must end with the block complete and its child valid,
// whatever records the cut run left: three, none, or a child's without its parent's.
func TestSetMined_KillAtEveryWriteOfTheHeal_NextRunRecovers(t *testing.T) {
	forEachCrashMode(t, func(t *testing.T, mode crashMode) {
		for _, start := range []struct {
			name  string
			leave func(h *preBindHarness, f interruptedBlock)
		}{
			{"cut after three creates", func(h *preBindHarness, f interruptedBlock) { h.storedWithoutItsRecords(f, interruptionCuts[1]) }},
			{"cut after zero creates", func(h *preBindHarness, f interruptedBlock) { h.storedWithoutItsRecords(f, interruptionCuts[0]) }},
			{"every record written but one, with a child's written and its input unspent", func(h *preBindHarness, f interruptedBlock) {
				h.storedWithoutItsRecords(f, interruptionCuts[0])

				_, meta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
				require.NoError(h.t, err)

				_, err = h.utxoStore.Create(h.ctx, extendedIn(f, f.txs[1]), f.block.Height, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: meta.ID, BlockHeight: f.block.Height}))
				require.NoError(h.t, err)

				h.fullValidationCreatesOf(f, f.txs[2:]) // only the parent's record is missing
			}},
		} {
			t.Run(start.name, func(t *testing.T) {
				names, failure := crashHealRun(t, mode, start.leave, 0, false)
				require.Empty(t, failure, "the clean run must complete the block")

				t.Logf("a clean heal makes %d writes: %v", len(names), names)

				for at := 1; at <= len(names); at++ {
					for _, lostReply := range []bool{false, true} {
						t.Run(fmt.Sprintf("write %d %s lost reply %t", at, names[at-1], lostReply), func(t *testing.T) {
							t.Parallel() // each kill run has stores of its own

							_, failure := crashHealRun(t, mode, start.leave, at, lostReply)
							require.Empty(t, failure)
						})
					}
				}
			})
		}
	})
}

// Kill quick validation at every write, then recover with legacy alone and the unified route off,
// as on Aerospike: full validation writes every record, unspendable ones included, and stores the
// block without an id; on its refusal quick validation finishes it as processBlockFound runs it.
func TestQuickValidate_KillAtEveryWrite_LegacyAloneRecovers(t *testing.T) {
	forEachCrashMode(t, func(t *testing.T, mode crashMode) {
		names, _ := crashRunOf(t, mode, true, 0, false, func(h *preBindHarness, f interruptedBlock) error { return nil })

		for at := 1; at <= len(names); at++ {
			for _, lostReply := range []bool{false, true} {
				t.Run(fmt.Sprintf("write %d %s lost reply %t", at, names[at-1], lostReply), func(t *testing.T) {
					t.Parallel() // each kill run has stores of its own

					_, failure := crashRunOf(t, mode, true, at, lostReply, func(h *preBindHarness, f interruptedBlock) error {
						if stored, _ := h.chain.GetBlockExists(h.ctx, f.block.Hash()); !stored {
							h.fullValidationCreates(f)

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
}

// forEachCrashMode runs fn on SQLite and on the shared Aerospike container, each with the UTXO lock
// taken and skipped. Each run on Aerospike gets a set of its own, since every run writes the same
// transactions.
func forEachCrashMode(t *testing.T, fn func(t *testing.T, mode crashMode)) {
	forEachCrashModeOn(t, []string{"sqlite", "aerospike"}, fn)
}

// forEachCrashModeOn is forEachCrashMode on the named backends only.
func forEachCrashModeOn(t *testing.T, backends []string, fn func(t *testing.T, mode crashMode)) {
	for _, backend := range backends {
		for _, skipLock := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s skip lock %t", backend, skipLock), func(t *testing.T) {
				fn(t, crashMode{backend: backend, skipLock: skipLock})
			})
		}
	}
}

// newCrashHarness is a preBindHarness on mode's store and lock setting.
func newCrashHarness(t *testing.T, mode crashMode) *preBindHarness {
	h := newCrashHarnessWithoutChain(t, mode)
	h.openMemoryChain()

	return h
}

// newCrashHarnessWithoutChain is newCrashHarness with no blockchain store, for a kill run, which
// opens its own in a file before it stores a block.
func newCrashHarnessWithoutChain(t *testing.T, mode crashMode) *preBindHarness {
	h := newPreBindHarnessWithoutStores(t, nil)
	h.useCheckpointAbove()
	h.bv.settings.BlockValidation.QuickValidateSkipUtxoLock = mode.skipLock

	if mode.backend != "aerospike" {
		h.useUtxoStore(h.openSQLUtxoStore())

		return h
	}

	// t.Context ends with the test, and with it the store's background index self-test, while the
	// Aerospike client, shared by every set on the container, stays open.
	store, err := aerospikestore.New(t.Context(), ulogger.TestLogger{}, h.bv.settings, sharedAerospikeSet(t, "crash"))
	require.NoError(t, err)
	require.NoError(t, store.SetBlockHeight(preBindHeight))

	h.useUtxoStore(store)

	return h
}

// A quick validation cut after all its creates leaves every record present, tagged with the id it
// reserved, and the second-wave inputs unspent. A route that stores the block under a new id makes
// setMined succeed, so only the unstored id it finds on the records can start the heal.
func TestSetMined_CutAfterAllCreates_StoredUnderANewID_HealedAndMarked(t *testing.T) {
	want := cleanSpenders(t)
	h, f := storedUnderANewIDAfterACutRun(t)

	// A failed lookup of the unstored id is returned, and the block stays unmarked.
	faulty := &faultyChain{ClientI: h.bv.blockchainClient, blockByIDErr: errors.NewServiceError("lookup failed")}
	h.bv.blockchainClient = faulty
	require.Error(t, h.bv.setTxMinedStatus(h.ctx, f.block.Hash()))
	h.bv.blockchainClient = faulty.ClientI

	_, blockMeta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
	require.NoError(t, err)
	require.False(t, blockMeta.MinedSet, "a failed heal check leaves the block unmarked")

	require.NoError(t, h.bv.setTxMinedStatus(h.ctx, f.block.Hash()))

	_, blockMeta, err = h.chain.GetBlockHeader(h.ctx, f.block.Hash())
	require.NoError(t, err)
	require.False(t, blockMeta.Invalid, "the extra id must not invalidate the block")

	h.requireBlockComplete(f, want)
}

// storedUnderANewIDAfterACutRun cuts a quick validation after all its creates and stores the block
// under a new id, as an older build did, so its records name an id no stored block holds.
func storedUnderANewIDAfterACutRun(t *testing.T) (*preBindHarness, interruptedBlock) {
	t.Helper()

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

	return h, f
}

// healIfRecordsNameAnUnstoredBlock heals only for an id no stored block holds, and returns a failed
// lookup or a failed heal rather than reading either as done.
func TestSetMined_HealIfRecordsNameAnUnstoredBlock(t *testing.T) {
	for _, tc := range []struct {
		name  string
		chain func(chain blockchain.ClientI) blockchain.ClientI
		// ids are the ids asked about: true for the stored block's own id, false for an unstored one.
		ids        []bool
		wantHealed bool
		wantErr    bool
		// wantNoHeal requires the error to come before the heal reads the block.
		wantNoHeal bool
	}{
		{name: "an id a stored block holds starts no heal", ids: []bool{true}},
		{name: "a stored id is passed over, and an unstored one after it heals", ids: []bool{true, false}, wantHealed: true},
		{name: "a failed lookup is returned", chain: func(chain blockchain.ClientI) blockchain.ClientI {
			return &faultyChain{ClientI: chain, blockByIDErr: errors.NewServiceError("lookup failed")}
		}, ids: []bool{false}, wantErr: true, wantNoHeal: true},
		{name: "a failed heal is returned", chain: func(chain blockchain.ClientI) blockchain.ClientI {
			return &faultyChain{ClientI: chain, getBlockErr: errors.NewServiceError("block unreadable")}
		}, ids: []bool{false}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPreBindHarness(t, nil)
			h.useCheckpointAbove()

			f := h.interruptedBlock()
			h.storedWithoutItsRecords(f, interruptionCuts[2])

			_, blockMeta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
			require.NoError(t, err)

			ids := make([]uint32, 0, len(tc.ids))
			for _, stored := range tc.ids {
				if stored {
					ids = append(ids, blockMeta.ID)
				} else {
					ids = append(ids, blockMeta.ID+1000)
				}
			}

			if tc.chain != nil {
				h.bv.blockchainClient = tc.chain(h.bv.blockchainClient)
			}

			healed, err := h.bv.healIfRecordsNameAnUnstoredBlock(h.ctx, f.block.Hash(), ids)
			if tc.wantErr {
				require.Error(t, err)

				if tc.wantNoHeal {
					require.Zero(t, h.bv.blockchainClient.(*faultyChain).getBlocks.Load(), "the heal must not run after a failed lookup")
				}

				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.wantHealed, healed)

			// A block is healed once per process, so a second heal runs only if the first did not.
			again, err := h.bv.healIncompleteQuickValidation(h.ctx, f.block.Hash(), true)
			require.NoError(t, err)
			require.Equal(t, !tc.wantHealed, again, "whether the ids started the heal")
		})
	}
}

// faultyChain fails the reads a test names, and counts GetBlock calls.
type faultyChain struct {
	blockchain.ClientI
	bestHeightErr, blockByIDErr, getBlockErr error
	getBlocks                                atomic.Int64
}

func (c *faultyChain) GetBestHeightAndTime(ctx context.Context) (uint32, uint32, error) {
	if c.bestHeightErr != nil {
		return 0, 0, c.bestHeightErr
	}

	return c.ClientI.GetBestHeightAndTime(ctx)
}

func (c *faultyChain) GetBlockByID(ctx context.Context, id uint64) (*model.Block, error) {
	if c.blockByIDErr != nil {
		return nil, c.blockByIDErr
	}

	return c.ClientI.GetBlockByID(ctx, id)
}

func (c *faultyChain) GetBlock(ctx context.Context, hash *chainhash.Hash) (*model.Block, error) {
	c.getBlocks.Add(1)

	if c.getBlockErr != nil {
		return nil, c.getBlockErr
	}

	return c.ClientI.GetBlock(ctx, hash)
}

// decorateErrStore answers the first record of every BatchDecorate with err.
type decorateErrStore struct {
	utxo.Store
	err error
}

func (s *decorateErrStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	if err := s.Store.BatchDecorate(ctx, items, fieldNames...); err != nil {
		return err
	}

	if len(items) > 0 {
		items[0].Err = s.err
	}

	return nil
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

// A transaction with more outputs than one Aerospike record holds is written as several records,
// each marked creating until the last is in. Kill the process at each of those writes, then recover
// as catch-up does: the block must end as a clean run leaves it, with every record cleared to spend.
func TestQuickValidate_KillInsideAWideTransactionsCreate_CatchupRecovers(t *testing.T) {
	forEachCrashModeOn(t, []string{"aerospike"}, func(t *testing.T, mode crashMode) {
		waits := 0

		for _, wide := range []struct {
			name string
			tx   int
		}{
			{name: "a combined call's transaction", tx: 0},
			{name: "a create-only transaction", tx: 1},
		} {
			for _, order := range [][]int{{0, 1, 2}, {2, 1, 0}} {
				t.Run(fmt.Sprintf("%s records land in order %v", wide.name, order), func(t *testing.T) {
					want, names, failure := wideCrashRun(t, mode, wide.tx, order, "", false, false)
					require.Empty(t, failure, "the clean run must complete the block")

					var inner []string
					for _, name := range names {
						if strings.HasPrefix(name, "aerospike ") || name == "blob.SetFromReader "+fileformat.FileTypeTx.String() {
							inner = append(inner, name)
						}
					}

					require.Len(t, inner, 8, "the lock, the blob, three records and three clears: %v", names)

					for _, name := range inner {
						for _, lostReply := range []bool{false, true} {
							// One kill that leaves the lock waits out a short TTL of its own; the rest delete it.
							waitTTL := name == "aerospike create record 0" && lostReply && !mode.skipLock && wide.tx == 0 && order[0] == 0
							if waitTTL {
								waits++
							}

							t.Run(fmt.Sprintf("%s lost reply %t", name, lostReply), func(t *testing.T) {
								t.Parallel() // each kill run has stores of its own

								got, _, failure := wideCrashRun(t, mode, wide.tx, order, name, lostReply, waitTTL)
								require.Empty(t, failure)
								require.Equal(t, want, got, "every record and spend must match a clean run")
							})
						}
					}
				})
			}
		}

		if !mode.skipLock {
			require.Equal(t, 1, waits, "one kill must wait out the lock's TTL on the server")
		}
	})
}

// wideCrashRun is crashRun with txs[wideTx] three records long on an Aerospike store, killed at
// the write named target, or never when target is "". It returns the recovered records and spends.
func wideCrashRun(t *testing.T, mode crashMode, wideTx int, order []int, target string, lostReply, waitTTL bool) (got map[string]string, names []string, failure string) {
	h := newCrashHarnessWithoutChain(t, mode)
	h.bv.settings.DataFolder = t.TempDir()
	h.openFileChain()

	store, ok := h.utxoStore.(*aerospikestore.Store)
	require.True(t, ok)
	store.SetUtxoBatchSize(2)

	f := h.interruptedBlockWidening(wideTx)
	k := &killSwitch{target: target, lostReply: lostReply}
	w := armWideCreateKill(t, store, f.txs[wideTx], order, k)

	names, failure = h.crashAndRecover(f, k, func(h *preBindHarness, f interruptedBlock) error {
		h.bv.spendRetryBackoff = 10 * time.Millisecond

		if w.disarm() {
			// While the dead process's lock holds, quick validation may fail, as this node's fault
			// and not the peer's; nothing it does then may stop the block finishing once the lock goes.
			if err := h.bv.quickValidateBlock(h.ctx, sameBlock(f.block), "peer", ""); err != nil && !isLocalCatchupFault(err) {
				return errors.NewProcessingError("catch-up would charge the peer for the held lock", err)
			}

			w.expireLock(waitTTL)
		}

		if err := h.recoverByCatchup(f.block); err != nil {
			return err
		}

		got = h.recordsAndSpends(f)

		return spendFromEveryRecord(h, f.txs[wideTx], f.block.Height+1)
	})

	if waitTTL && failure == "" {
		require.True(t, w.expiredByTTL, "the kill must leave the lock held, and the server must expire it")
	}

	return got, names, failure
}

// wideCreateKill makes k count the writes the Aerospike store makes inside one create of a
// transaction three records long: the creation lock, the external blob, each record of the create
// batch in order, each child's creating-flag clear and then the master's.
type wideCreateKill struct {
	t        *testing.T
	k        *killSwitch
	store    *aerospikestore.Store
	external blob.Store
	order    []int
	records  map[string]int

	mu       sync.Mutex
	lockKey  *aerospike.Key
	lockBins []*aerospike.Bin
	lockTTL  uint32
	inFlight bool // the lock is taken and the master's clear has not returned

	// expiredByTTL is set once a lock still held when expireLock began has expired on the server.
	expiredByTTL bool
}

// waitedLockTTL is the TTL in seconds expireLock cuts a held lock to before waiting it out. Its
// deadline is bound to it, so a wait that falls back to the store's own TTL fails.
const waitedLockTTL = 3

func armWideCreateKill(t *testing.T, store *aerospikestore.Store, tx *bt.Tx, order []int, k *killSwitch) *wideCreateKill {
	w := &wideCreateKill{t: t, k: k, store: store, external: store.GetExternalStore(), order: order, records: map[string]int{}}

	for i := range order {
		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(tx.TxIDChainHash(), uint32(i))) //nolint:gosec // i < 3
		require.NoError(t, err)

		w.records[string(key.Digest())] = i
	}

	store.SetLockPutFn(w.putLock)
	store.SetBatchOperateFn(w.batchOperate)
	store.SetExternalStore(&killBlobStore{Store: w.external, k: k})

	return w
}

func (w *wideCreateKill) putLock(policy *aerospike.WritePolicy, key *aerospike.Key, bins ...*aerospike.Bin) aerospike.Error {
	run, err := w.k.gate("aerospike creation lock")
	if !run {
		return aerospike.ErrNetwork
	}

	putErr := w.store.GetClient().PutBins(policy, key, bins...)
	if putErr == nil {
		w.mu.Lock()
		w.lockKey, w.lockBins, w.lockTTL, w.inFlight = key, bins, policy.Expiration, true
		w.mu.Unlock()
	}

	if err != nil {
		w.k.die()

		return aerospike.ErrNetwork
	}

	return putErr
}

// batchOperate lands the create's and the clears' records one at a time in w.order, so a kill can
// fall between two records of one batch. Every other batch runs as it is until the node dies.
func (w *wideCreateKill) batchOperate(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
	client := w.store.GetClient()

	kind, byIndex := w.wideWrite(records)
	if kind == "" {
		if w.k.isDead() {
			return aerospike.ErrNetwork
		}

		return client.BatchOperate(policy, records)
	}

	var (
		landed []aerospike.BatchRecordIfc
		died   bool
	)

	for _, idx := range w.order {
		record, ok := byIndex[idx]
		if !ok {
			continue
		}

		run, err := w.k.gate(fmt.Sprintf("aerospike %s record %d", kind, idx))
		if run {
			landed = append(landed, record)
		}

		if err != nil {
			died = true

			break
		}
	}

	if len(landed) > 0 {
		if opErr := client.BatchOperate(policy, landed); opErr != nil && !died {
			return opErr
		}
	}

	if died {
		w.k.die()

		return aerospike.ErrNetwork
	}

	if _, master := byIndex[0]; kind == "clear" && master {
		w.mu.Lock()
		w.inFlight = false
		w.mu.Unlock()
	}

	return nil
}

// wideWrite names a batch of the wide transaction's own records: "create" for the create, "clear"
// for a clear of the creating flag while the lock is held, or "" for any other batch.
func (w *wideCreateKill) wideWrite(records []aerospike.BatchRecordIfc) (string, map[int]aerospike.BatchRecordIfc) {
	byIndex := map[int]aerospike.BatchRecordIfc{}
	action := aerospike.RecordExistsAction(-1)

	for _, record := range records {
		write, ok := record.(*aerospike.BatchWrite)
		if !ok || write.Policy == nil {
			return "", nil
		}

		idx, ok := w.records[string(write.Key.Digest())]
		if !ok {
			return "", nil
		}

		byIndex[idx] = record
		action = write.Policy.RecordExistsAction
	}

	w.mu.Lock()
	inFlight := w.inFlight
	w.mu.Unlock()

	switch {
	case action == aerospike.CREATE_ONLY:
		return "create", byIndex
	case action == aerospike.UPDATE_ONLY && inFlight:
		return "clear", byIndex
	default:
		return "", nil
	}
}

// disarm stands for the next process: the store's own writes again. It reports whether the dead
// process held the creation lock, and puts that lock back under a token no release matches, since a
// dead process never releases it and the killed run's goroutine still may.
func (w *wideCreateKill) disarm() bool {
	w.store.SetLockPutFn(nil)
	w.store.SetBatchOperateFn(nil)
	w.store.SetExternalStore(w.external)

	w.mu.Lock()
	held := w.inFlight && w.k.isDead()
	w.mu.Unlock()

	if !held {
		return false
	}

	bins := make([]*aerospike.Bin, 0, len(w.lockBins))
	for _, bin := range w.lockBins {
		if bin.Name == "lock_token" {
			bin = aerospike.NewBin(bin.Name, "held by the dead process")
		}

		bins = append(bins, bin)
	}

	policy := aerospike.NewWritePolicy(0, w.lockTTL)
	policy.RecordExistsAction = aerospike.REPLACE
	require.NoError(w.t, w.store.GetClient().PutBins(policy, w.lockKey, bins...))

	return true
}

// expireLock ends the dead process's lock: by waiting out its TTL on the server when waitTTL is
// set, or else by deleting it, which is what the TTL does.
func (w *wideCreateKill) expireLock(waitTTL bool) {
	client := w.store.GetClient()

	if !waitTTL {
		_, err := client.Delete(nil, w.lockKey)
		require.NoError(w.t, err)

		return
	}

	held, err := client.Exists(nil, w.lockKey)
	require.NoError(w.t, err)
	require.True(w.t, held, "the lock must still be held when the wait for its TTL begins")

	// The lock kept the store's own TTL while quick validation ran against it; only now is it cut
	// to seconds, so a slow run cannot see it expire early.
	require.NoError(w.t, client.Touch(aerospike.NewWritePolicy(0, waitedLockTTL), w.lockKey))

	lock, err := client.Get(nil, w.lockKey)
	require.NoError(w.t, err)
	require.LessOrEqual(w.t, lock.Expiration, uint32(waitedLockTTL), "the lock a test waits out must carry the short TTL")

	require.Eventually(w.t, func() bool {
		exists, err := client.Exists(nil, w.lockKey)
		return err == nil && !exists
	}, (waitedLockTTL+15)*time.Second, 250*time.Millisecond, "the lock must expire with its %d s TTL", waitedLockTTL)

	w.expiredByTTL = true
}

// recordsAndSpends describes each of f's records, and who spends each of its outputs, in a form
// a clean run and a recovered run compare by.
func (h *preBindHarness) recordsAndSpends(f interruptedBlock) map[string]string {
	h.t.Helper()

	_, blockMeta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
	require.NoError(h.t, err)

	described := map[string]string{}

	for i, tx := range f.txs {
		record, err := h.utxoStore.Get(h.ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.Locked, fields.Creating)
		require.NoError(h.t, err)

		described[fmt.Sprintf("tx %d record", i)] = fmt.Sprintf("stored block only %t locked %t creating %t",
			slices.Equal(record.BlockIDs, []uint32{blockMeta.ID}), record.Locked, record.Creating)

		for vout, output := range tx.Outputs {
			utxoHash, err := util.UTXOHashFromOutput(tx.TxIDChainHash(), output, uint32(vout)) //nolint:gosec // vout < 5
			require.NoError(h.t, err)

			resp, err := h.utxoStore.GetSpend(h.ctx, &utxo.Spend{TxID: tx.TxIDChainHash(), Vout: uint32(vout), UTXOHash: utxoHash}) //nolint:gosec // vout < 5
			require.NoError(h.t, err)

			spender := ""
			if resp.SpendingData != nil && resp.SpendingData.TxID != nil {
				spender = resp.SpendingData.TxID.String()
			}

			described[fmt.Sprintf("tx %d output %d", i, vout)] = fmt.Sprintf("status %d spender %q", resp.Status, spender)
		}
	}

	return described
}

// spendFromEveryRecord spends an output held in each of wide's records but the master's, which
// fails while a record still carries the creating flag.
func spendFromEveryRecord(h *preBindHarness, wide *bt.Tx, height uint32) error {
	spender := bt.NewTx()

	for _, vout := range []uint32{2, 4} {
		in := &bt.Input{PreviousTxOutIndex: vout, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x00}),
			PreviousTxSatoshis: wide.Outputs[vout].Satoshis, PreviousTxScript: wide.Outputs[vout].LockingScript}
		if err := in.PreviousTxIDAdd(wide.TxIDChainHash()); err != nil {
			return err
		}

		spender.Inputs = append(spender.Inputs, in)
	}

	spender.Outputs = append(spender.Outputs, &bt.Output{Satoshis: 150, LockingScript: wide.Outputs[0].LockingScript})

	_, err := h.utxoStore.Spend(h.ctx, spender, height)

	return err
}

// The heal counts catch-up's checkpoint override only with its hash, as catch-up and the blockchain
// store do.
func TestQuickValidationMayHaveRun(t *testing.T) {
	for _, tc := range []struct {
		name           string
		height         uint32
		overrideHeight int32
		overrideHash   string
		want           bool
	}{
		{name: "at the highest checkpoint", height: 1000, want: true},
		{name: "above it with no override", height: 1001},
		{name: "under the override with its hash", height: 1500, overrideHeight: 2000, overrideHash: "00", want: true},
		{name: "under the override without its hash", height: 1500, overrideHeight: 2000},
		{name: "above the override", height: 2001, overrideHeight: 2000, overrideHash: "00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: 1000}}
			tSettings.BlockValidation.CatchupCheckpointHeight = tc.overrideHeight
			tSettings.BlockValidation.CatchupCheckpointHash = tc.overrideHash

			bv := &BlockValidation{settings: tSettings}
			require.Equal(t, tc.want, bv.quickValidationMayHaveRun(&model.Block{Height: tc.height}))
		})
	}
}

// A lookup that fails says nothing about whether a block holds the id, so the heal's cleanup returns
// the failure and leaves the id on the records.
func TestDropUnstoredIDs_FailedLookupKeepsTheID(t *testing.T) {
	h := newPreBindHarness(t, nil)
	h.useCheckpointAbove()

	f := h.interruptedBlock()
	h.storedWithoutItsRecords(f, interruptionCuts[2])

	stored, err := h.chain.GetBlock(h.ctx, f.block.Hash())
	require.NoError(t, err)

	_, meta, err := h.chain.GetBlockHeader(h.ctx, f.block.Hash())
	require.NoError(t, err)

	existing, _, _, _, err := h.bv.countMissingRecords(h.ctx, stored, nil)
	require.NoError(t, err)

	otherID := meta.ID + 1000
	require.NoError(t, h.bv.setBlockIDOn(h.ctx, stored, otherID, existing, false))

	h.bv.blockchainClient = &faultyChain{ClientI: h.bv.blockchainClient, blockByIDErr: errors.NewServiceError("lookup failed")}

	err = h.bv.dropUnstoredIDs(h.ctx, stored, meta.ID, meta.ID+2000, existing, map[uint32]map[int][]*chainhash.Hash{otherID: existing})
	require.Error(t, err)
	require.Contains(t, h.unstoredIDsOn(f), otherID, "the id stays on the records")
}

// At shadow, the heal deletes the cut run's lane bitmaps files before its first write, so the mined
// step writes them again from the records and its rows hold the records the heal created too. A
// failed delete leaves the block unmarked until a retry.
func TestHealIncompleteQuickValidation_RewritesLaneBitmaps(t *testing.T) {
	for _, tc := range []struct {
		name        string
		failDel     bool
		failMarker  bool
		minedAtOnce bool
	}{
		{name: "the heal finishes", minedAtOnce: true},
		{name: "a heal stopped at its first write has deleted the files", failMarker: true},
		{name: "a failed delete leaves the block unmarked until a retry", failDel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQuickLaneCommitFixtureOn(t, quickLaneStores()[1], "HEAL_LANE_BITMAPS_"+tc.name)
			withSubtreeFiles(t, f)
			require.Greater(t, len(f.layout), 1, "the cut run must leave a subtree unwritten")

			ctx := context.Background()

			// The cut run wrote its first subtree's records, and its lane bitmaps files hold only those.
			attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, 1)
			require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
			storeByFullValidation(t, f)

			subtrees := &delFailingBlobStore{Store: f.bv.subtreeStore, fail: tc.failDel}
			f.bv.subtreeStore = subtrees
			chain := &markerFailingChain{ClientI: f.bv.blockchainClient, fail: tc.failMarker}
			f.bv.blockchainClient = chain

			setMinedErr := f.bv.setTxMinedStatus(ctx, f.block.Hash())
			require.Error(t, setMinedErr, "records are missing")

			err := f.bv.retrySetMinedAfterHeal(ctx, f.block.Hash(), setMinedErr)
			if tc.minedAtOnce {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.False(t, blockMined(t, f))

				for _, hash := range f.block.Subtrees {
					exists, existsErr := subtrees.Exists(ctx, hash[:], fileformat.FileTypeSubtreeLaneBitmaps)
					require.NoError(t, existsErr)
					require.Equal(t, tc.failDel, exists, "the files are deleted before the heal's first write")
				}

				subtrees.fail, chain.fail = false, false
				require.NoError(t, f.bv.retrySetMinedAfterHeal(ctx, f.block.Hash(), setMinedErr))
			}

			require.True(t, blockMined(t, f))
			require.Equal(t, storedRowsWant(t, f, storedLanePositions(t, f.store, f.txs)), storedRows(t, f), "rows hold every record's position and the coinbase's")
		})
	}
}

// delFailingBlobStore fails every delete while fail is set.
type delFailingBlobStore struct {
	blob.Store

	fail bool
}

func (s *delFailingBlobStore) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error {
	if s.fail {
		return errors.NewStorageError("delete failed")
	}

	return s.Store.Del(ctx, key, fileType, opts...)
}

// markerFailingChain fails every id reservation while fail is set, as the heal's marker takes one.
type markerFailingChain struct {
	blockchain.ClientI

	fail bool
}

func (c *markerFailingChain) AssignBlockID(ctx context.Context, blockHash *chainhash.Hash) (uint64, error) {
	if c.fail {
		return 0, errors.NewServiceError("reservation failed")
	}

	return c.ClientI.AssignBlockID(ctx, blockHash)
}
