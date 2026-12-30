package blockvalidation

import (
	"context"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-bt/v2/unlocker"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/settings"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// Scenario numbers shared by the mined-tag tests.
const (
	minedTagBlockHeight      = uint32(1)
	minedTagBlockVersion     = uint32(4)
	minedTagSubtreeLeafCount = 2
	minedTagFundingSatoshis  = uint64(50 * 100000000)
	minedTagSpendSatoshis    = uint64(49 * 100000000)
)

// minedTagHarness is a bare BlockValidation over a real sqlitememory blockchain store and a real
// sqlitememory UTXO store, plus one block at height 1 whose single subtree holds spendTx. There is
// no background setMined worker or subscription, so the only setTxMinedStatus calls are the ones a
// test makes.
type minedTagHarness struct {
	settings   *settings.Settings
	chain      blockchain.ClientI
	utxoStore  utxostore.Store
	validation *BlockValidation
	block      *model.Block
	spendTx    *bt.Tx
}

// newMinedTagHarness builds the harness. The caller defers harness.validation.StopCaches().
func newMinedTagHarness(t *testing.T, ctx context.Context, utxoStoreName string) *minedTagHarness {
	t.Helper()

	initPrometheusMetrics()

	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	blockChainStore, err := blockchain_store.NewStore(logger, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	chain, err := blockchain.NewLocalClient(logger, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	utxoStoreURL, err := url.Parse("sqlitememory:///" + utxoStoreName)
	require.NoError(t, err)

	realUtxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = realUtxoStore.Close(context.Background()) })

	subtreeStore := blobmemory.New()
	txStore := blobmemory.New()

	subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
	subtreeValidationClient.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	fundingTx, spendTx := createMinedTagFundingAndSpend(t, ctx)

	_, _, err = realUtxoStore.SpendAndCreate(ctx, fundingTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 0, BlockHeight: 0}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	_, _, err = realUtxoStore.SpendAndCreate(ctx, spendTx, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	subtree := storeMinedTagSubtreeWith(t, ctx, subtreeStore, spendTx)

	coinbaseTx := coinbaseAtHeight(t, minedTagBlockHeight)

	replicated := subtree.Duplicate()
	replicated.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec

	header := minedBIP34Header(t, minedTagBlockVersion, tSettings.ChainCfgParams.GenesisHash, replicated.RootHash())

	block, err := model.NewBlock(header, coinbaseTx, []*chainhash.Hash{subtree.RootHash()},
		uint64(subtree.Length()), uint64(coinbaseTx.Size()+spendTx.Size()), minedTagBlockHeight, 0) //nolint:gosec
	require.NoError(t, err)

	// The store writes genesis unmined, and ValidateBlock waits for the parent to be mined.
	require.NoError(t, chain.SetBlockMinedSet(ctx, tSettings.ChainCfgParams.GenesisHash, 0))

	validation := &BlockValidation{
		logger:                        logger,
		settings:                      tSettings,
		blockchainClient:              chain,
		subtreeStore:                  subtreeStore,
		txStore:                       txStore,
		utxoStore:                     realUtxoStore,
		subtreeValidationClient:       subtreeValidationClient,
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		subtreeExistsCache:            expiringmap.New[chainhash.Hash, bool](10 * time.Minute),
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		setMinedChan:                  make(chan *chainhash.Hash, 1),
		revalidateBlockChan:           make(chan revalidateBlockData, 1),
		stats:                         gocore.NewStat("blockvalidation"),
	}

	return &minedTagHarness{
		settings:   tSettings,
		chain:      chain,
		utxoStore:  realUtxoStore,
		validation: validation,
		block:      block,
		spendTx:    spendTx,
	}
}

// createMinedTagFundingAndSpend returns a coinbase-style funding transaction paying 50 BSV to a
// fresh key, and a transaction spending it for 49 BSV.
func createMinedTagFundingAndSpend(t *testing.T, ctx context.Context) (fundingTx, spendTx *bt.Tx) {
	t.Helper()

	privateKey, err := bec.NewPrivateKey()
	require.NoError(t, err)
	address, err := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	require.NoError(t, err)

	fundingTx = bt.NewTx()
	require.NoError(t, fundingTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
	fundingTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'F', 'u', 'n', 'd'})
	require.NoError(t, fundingTx.AddP2PKHOutputFromAddress(address.AddressString, minedTagFundingSatoshis))

	spendTx = bt.NewTx()
	require.NoError(t, spendTx.FromUTXOs(&bt.UTXO{
		TxIDHash:      fundingTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: fundingTx.Outputs[0].LockingScript,
		Satoshis:      fundingTx.Outputs[0].Satoshis,
	}))
	require.NoError(t, spendTx.AddP2PKHOutputFromAddress(address.AddressString, minedTagSpendSatoshis))
	require.NoError(t, spendTx.FillAllInputs(ctx, &unlocker.Getter{PrivateKey: privateKey}))

	return fundingTx, spendTx
}

// storeMinedTagSubtreeWith writes a two-leaf subtree (coinbase placeholder, then spendTx) and its
// meta to the subtree store, and returns the subtree.
func storeMinedTagSubtreeWith(t *testing.T, ctx context.Context, subtreeStore *blobmemory.Memory, spendTx *bt.Tx) *subtreepkg.Subtree {
	t.Helper()

	subtree, err := subtreepkg.NewTreeByLeafCount(minedTagSubtreeLeafCount)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*spendTx.TxIDChainHash(), uint64(spendTx.Size()), 0)) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(spendTx))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	return subtree
}

// blockMeta reads the block's header metadata (mined_set, invalid, ID) from the blockchain store.
func (harness *minedTagHarness) blockMeta(t *testing.T, ctx context.Context) *model.BlockHeaderMeta {
	t.Helper()

	_, meta, err := harness.chain.GetBlockHeader(ctx, harness.block.Hash())
	require.NoError(t, err)

	return meta
}

// invalidateBlock marks the harness block invalid, which clears its mined_set flag.
func (harness *minedTagHarness) invalidateBlock(t *testing.T, ctx context.Context) {
	t.Helper()

	_, err := harness.chain.InvalidateBlock(ctx, harness.block.Hash())
	require.NoError(t, err)
}

// revertFailingUtxoStore wraps a real UTXO store and fails SetMinedMulti calls that unset mined
// tags, which is the revert of an invalid block's tags.
type revertFailingUtxoStore struct {
	utxostore.Store

	unsetCalls int
}

func (s *revertFailingUtxoStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxostore.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	if info.UnsetMined {
		s.unsetCalls++

		return nil, errors.NewStorageError("injected SetMinedMulti failure during revert")
	}

	return s.Store.SetMinedMulti(ctx, hashes, info)
}

// TestMinedTagRevertFailure_LeavesMinedSetUnsetAndSurfacesError checks that a failed revert of an
// invalid block's mined tags is reported and does not mark the block as processed.
//
// Spec: BV-COMMIT-011 (tracked as GAP-BV-057, fixed by bsv-blockchain/teranode#2016).
//
// Scenario: Given a block at height 1 that was validated and tagged (mined_set true, its spend
// transaction carries the block's ID), and the block is then invalidated (mined_set cleared, so the
// revert is owed). When the revert runs (setTxMinedStatus with unsetMined) against a UTXO store
// whose unset SetMinedMulti fails. Then setTxMinedStatus returns the error and mined_set stays
// false, so the sweep retries.
//
// The failure is injected with a UTXO-store decorator that fails the unset SetMinedMulti call, not
// with a real I/O fault.
func TestMinedTagRevertFailure_LeavesMinedSetUnsetAndSurfacesError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	harness := newMinedTagHarness(t, ctx, "mined_tag_revert_failure")
	defer harness.validation.StopCaches()

	// Given: the block is validated, stored and tagged normally, so the spend is mined in it.
	require.NoError(t, harness.validation.ValidateBlock(ctx, harness.block, "test"))

	require.NoError(t, harness.validation.setTxMinedStatus(ctx, harness.block.Hash()))

	mined, err := harness.chain.GetBlockIsMined(ctx, harness.block.Hash())
	require.NoError(t, err)
	require.True(t, mined, "precondition: block is mined_set after normal tagging")

	taggedMeta := harness.blockMeta(t, ctx)

	tagged, err := harness.utxoStore.Get(ctx, harness.spendTx.TxIDChainHash())
	require.NoError(t, err)
	require.Contains(t, tagged.BlockIDs, taggedMeta.ID, "precondition: the spend carries the block's tag")

	// Given: the block is invalidated; InvalidateBlock clears mined_set so the revert is owed.
	harness.invalidateBlock(t, ctx)

	invalidatedMeta := harness.blockMeta(t, ctx)
	require.True(t, invalidatedMeta.Invalid, "precondition: block is invalid")
	require.False(t, invalidatedMeta.MinedSet, "precondition: InvalidateBlock cleared mined_set, the revert is owed")

	// When: the revert runs against a UTXO store whose unset SetMinedMulti fails.
	failingStore := &revertFailingUtxoStore{Store: harness.utxoStore}
	harness.validation.utxoStore = failingStore

	const unsetMined = true

	revertErr := harness.validation.setTxMinedStatus(ctx, harness.block.Hash(), unsetMined)

	require.Positive(t, failingStore.unsetCalls, "precondition: the revert reached SetMinedMulti(unset)")

	// Then: mined_set stays false and the failure surfaces.
	revertedMeta := harness.blockMeta(t, ctx)

	require.False(t, revertedMeta.MinedSet,
		"the revert's SetMinedMulti failed (setTxMinedStatus returned err=%v) yet mined_set was set, so the sweep will never retry and the spend keeps a stale tag", revertErr)
	require.Error(t, revertErr, "the revert failure must surface")
}

// awaitResult receives one validation result, failing by name if it never comes.
func awaitResult(t *testing.T, result <-chan error, what string) error {
	t.Helper()

	select {
	case err := <-result:
		return err
	case <-time.After(gateHangGuard):
		require.FailNow(t, "timed out waiting for "+what)

		return nil
	}
}

// racingFullPass stands in for subtree validation's pass over a block. It reads which of the
// block's transactions have records, waits on resume, then creates those it saw missing with no
// block id, as the validator's Create does, and fails.
type racingFullPass struct {
	*subtreevalidation.MockSubtreeValidation

	store       utxostore.Store
	txs         []*bt.Tx
	height      uint32
	snapshotted chan struct{}
	resume      chan struct{}
}

func (pass *racingFullPass) CheckBlockSubtrees(ctx context.Context, _ *model.Block, _, _ string, _ bool) error {
	missing := make([]*bt.Tx, 0, len(pass.txs))

	for _, tx := range pass.txs {
		if _, err := pass.store.Get(ctx, tx.TxIDChainHash()); err != nil {
			if !isRecordMissing(err) {
				return err
			}

			missing = append(missing, tx)
		}
	}

	close(pass.snapshotted)

	select {
	case <-pass.resume:
	case <-ctx.Done():
		return ctx.Err()
	}

	for _, tx := range missing {
		if _, _, err := pass.store.SpendAndCreate(ctx, tx, pass.height, utxostore.WithCreateOnly()); err != nil {
			return err
		}
	}

	return errors.NewProcessingError("injected failure after the pass wrote its records")
}

func isRecordMissing(err error) bool {
	return errors.Is(err, errors.ErrTxNotFound) || errors.Is(err, errors.ErrNotFound)
}

// quickEntryPoints are the two quick validation routes, each run to completion on one block.
var quickEntryPoints = []struct {
	name string
	run  func(t *testing.T, ctx context.Context, validation *BlockValidation, block *model.Block) error
}{
	{
		name: "quickValidateBlock",
		run: func(_ *testing.T, ctx context.Context, validation *BlockValidation, block *model.Block) error {
			return validation.quickValidateBlock(ctx, block, "test", "")
		},
	},
	{
		name: "quickValidateBlockAsync",
		run: func(t *testing.T, ctx context.Context, validation *BlockValidation, block *model.Block) error {
			writeJobs := startTestSubtreeWriteWorker(t, validation)
			waitGroup, _, err := validation.quickValidateBlockAsync(ctx, block, "test", "", writeJobs)

			if waitGroup != nil {
				waitGroup.Wait()
			}

			return err
		},
	},
}

// cloneBlock returns an independent copy, so two validations never share one block value.
func cloneBlock(t *testing.T, block *model.Block) *model.Block {
	t.Helper()

	blockBytes, err := block.Bytes()
	require.NoError(t, err)

	clone, err := model.NewBlockFromBytes(blockBytes)
	require.NoError(t, err)

	return clone
}

// storeQuickValidationFiles gives the harness block the subtree files quick validation reads.
func storeQuickValidationFiles(t *testing.T, ctx context.Context, harness *minedTagHarness) {
	t.Helper()

	subtreeStore := harness.validation.subtreeStore
	subtreeHash := harness.block.Subtrees[0]

	subtreeBytes, err := subtreeStore.Get(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck, subtreeBytes))

	subtree, err := subtreepkg.NewSubtreeFromBytes(subtreeBytes)
	require.NoError(t, err)

	subtreeData := subtreepkg.NewSubtreeData(subtree)
	require.NoError(t, subtreeData.AddTx(harness.block.CoinbaseTx, 0))
	require.NoError(t, subtreeData.AddTx(harness.spendTx, 1))

	subtreeDataBytes, err := subtreeData.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData, subtreeDataBytes))
}

// nextBlockSpend builds the transaction a later block uses to take output 0 of tx.
func nextBlockSpend(t *testing.T, tx *bt.Tx) *bt.Tx {
	t.Helper()

	child := bt.NewTx()
	require.NoError(t, child.FromUTXOs(&bt.UTXO{
		TxIDHash:      tx.TxIDChainHash(),
		Vout:          0,
		LockingScript: tx.Outputs[0].LockingScript,
		Satoshis:      tx.Outputs[0].Satoshis,
	}))
	child.AddOutput(&bt.Output{Satoshis: 1, LockingScript: tx.Outputs[0].LockingScript})

	return child
}

// requireNoUnminedRecord asserts tx has no record, or one stamped with a block id.
func requireNoUnminedRecord(t *testing.T, ctx context.Context, store utxostore.Store, tx *bt.Tx) {
	t.Helper()

	data, err := store.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs)
	if err != nil {
		require.True(t, isRecordMissing(err), "unexpected error reading the record: %v", err)

		return
	}

	require.NotEmpty(t, data.BlockIDs, "the record exists with no block id, so nothing will ever mark it mined")
}

// requireOutputNotUnspent asserts output 0 of tx is spent or its record is gone.
func requireOutputNotUnspent(t *testing.T, ctx context.Context, store utxostore.Store, tx *bt.Tx) {
	t.Helper()

	resp, err := store.GetSpend(ctx, &utxostore.Spend{TxID: tx.TxIDChainHash(), Vout: 0})
	if err != nil {
		require.True(t, isRecordMissing(err), "unexpected error reading the output: %v", err)

		return
	}

	require.NotNil(t, resp.SpendingData, "an output the next block spent reads unspent")
}

// TestWriteGate_QuickAndFullValidationOfOneBlock: quick validation waits for a full validation of the
// same block, so a record the pruner removed is not written back with no block id.
func TestWriteGate_QuickAndFullValidationOfOneBlock(t *testing.T) {
	t.Parallel()

	for _, entry := range quickEntryPoints {
		t.Run(entry.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			harness := newMinedTagHarness(t, ctx, "write_gate_race_"+entry.name)
			defer harness.validation.StopCaches()

			store := harness.utxoStore
			spendTx := harness.spendTx
			validation := harness.validation

			// Block B's transaction has no record when the full pass looks.
			require.NoError(t, store.Delete(ctx, spendTx.TxIDChainHash()))
			storeQuickValidationFiles(t, ctx, harness)

			pass := &racingFullPass{
				MockSubtreeValidation: &subtreevalidation.MockSubtreeValidation{},
				store:                 store,
				txs:                   []*bt.Tx{spendTx},
				height:                minedTagBlockHeight,
				snapshotted:           make(chan struct{}),
				resume:                make(chan struct{}),
			}
			validation.subtreeValidationClient = pass

			var (
				resumeOnce sync.Once
				waited     atomic.Bool
			)

			resumePass := func() { resumeOnce.Do(func() { close(pass.resume) }) }

			// With the gate, quick validation waits on the full one, which only moves on once it
			// resumes. Without it, quick validation never waits and this never runs.
			validation.writeGate.onWait = func(chainhash.Hash) {
				waited.Store(true)
				resumePass()
			}

			fullDone := make(chan error, 1)

			go func() { fullDone <- validation.ValidateBlock(ctx, harness.block, "test") }()

			gateAwait(t, pass.snapshotted, "the full pass to snapshot which records exist")

			quickBlock := cloneBlock(t, harness.block)
			quickDone := make(chan error, 1)

			go func() { quickDone <- entry.run(t, ctx, validation, quickBlock) }()

			nextBlockApplied := false
			applyNextBlock := func() {
				_, _, err := store.SpendAndCreate(ctx, nextBlockSpend(t, spendTx), minedTagBlockHeight+1, utxostore.WithSpendOnly())
				require.NoError(t, err)

				nextBlockApplied = true
			}

			var quickErr error

			select {
			case quickErr = <-quickDone:
				// Quick validation finished before the pass resumed: later blocks spend, and
				// the pruner removes the fully spent record.
				applyNextBlock()
				require.NoError(t, store.Delete(ctx, spendTx.TxIDChainHash()))
				resumePass()
			case <-pass.resume:
				quickErr = awaitResult(t, quickDone, "quick validation after the gate released it")
			case <-ctx.Done():
				require.FailNow(t, "neither quick validation finished nor the gate made it wait")
			}

			require.Error(t, awaitResult(t, fullDone, "the full validation"), "the full pass fails")
			require.NoError(t, quickErr)

			if !nextBlockApplied {
				applyNextBlock()
			}

			requireNoUnminedRecord(t, ctx, store, spendTx)
			requireOutputNotUnspent(t, ctx, store, spendTx)
			require.True(t, waited.Load(), "quick validation waited for the full validation")
			require.Zero(t, gateEntryCount(&validation.writeGate), "the block's gate is free once both validations return")
		})
	}
}

// TestWriteGate_QuickValidationSkipsStoredBlock: a quick validation of a block that is already
// stored writes nothing, so a record the pruner removed does not come back.
func TestWriteGate_QuickValidationSkipsStoredBlock(t *testing.T) {
	t.Parallel()

	for _, entry := range quickEntryPoints {
		t.Run(entry.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			harness := newMinedTagHarness(t, ctx, "write_gate_stored_"+entry.name)
			defer harness.validation.StopCaches()

			require.NoError(t, harness.validation.ValidateBlock(ctx, harness.block, "test"))
			require.NoError(t, harness.utxoStore.Delete(ctx, harness.spendTx.TxIDChainHash()))
			storeQuickValidationFiles(t, ctx, harness)

			require.NoError(t, entry.run(t, ctx, harness.validation, cloneBlock(t, harness.block)))

			_, err := harness.utxoStore.Get(ctx, harness.spendTx.TxIDChainHash())
			require.Error(t, err)
			require.True(t, isRecordMissing(err), "the stored block's record was written back: %v", err)
			require.Zero(t, gateEntryCount(&harness.validation.writeGate), "the block's gate is free once quick validation returns")
		})
	}
}

// headerFailingChain fails the failOnCall-th GetBlockHeaders call and signals when it does.
type headerFailingChain struct {
	blockchain.ClientI

	failOnCall int32
	calls      atomic.Int32
	reached    chan struct{}
}

func (chain *headerFailingChain) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, count uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if chain.calls.Add(1) == chain.failOnCall {
		close(chain.reached)

		return nil, nil, errors.NewServiceError("injected parent header failure")
	}

	return chain.ClientI.GetBlockHeaders(ctx, hash, count)
}

// TestWriteGate_ReleasedBeforeRevalidationIsQueued: after a "failed to get block headers" the
// block's gate is free while the revalidation queue is full and the enqueue blocks.
func TestWriteGate_ReleasedBeforeRevalidationIsQueued(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		failOnCall     int32
		disableOptimal bool
	}{
		{name: "optimistic branch", failOnCall: 1},
		{name: "non-optimistic branch", failOnCall: 2, disableOptimal: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			harness := newMinedTagHarness(t, ctx, "write_gate_enqueue_"+tt.name)
			defer harness.validation.StopCaches()

			validation := harness.validation
			chain := &headerFailingChain{ClientI: harness.chain, failOnCall: tt.failOnCall, reached: make(chan struct{})}
			validation.blockchainClient = chain

			// A running worker that never drains makes the enqueue block once the queue is full.
			validation.revalidateWorkerRunning.Store(true)
			validation.revalidateWorkerStopped = make(chan struct{})
			validation.revalidateBlockChan <- revalidateBlockData{}

			validateDone := make(chan error, 1)

			go func() {
				validateDone <- validation.ValidateBlockWithOptions(ctx, harness.block, "test", &ValidateBlockOptions{DisableOptimisticMining: tt.disableOptimal})
			}()

			gateAwait(t, chain.reached, "the parent header read to fail")

			// The validation is either still before its release or already past it, blocked on
			// the full queue. Only a released gate lets this acquire return.
			acquired := gateAcquireAsync(&validation.writeGate, ctx, *harness.block.Hash())

			var got gateAcquireResult
			select {
			case got = <-acquired:
			case <-time.After(gateHangGuard):
				cancel()
				require.FailNow(t, "the gate stayed held while the revalidation enqueue was blocked")
			}

			require.NoError(t, got.err)
			got.release()

			// Drain the queue so the blocked enqueue completes and the validation returns.
			<-validation.revalidateBlockChan

			queued := <-validation.revalidateBlockChan
			require.True(t, queued.queuedUnstored, "the block is queued as unstored")

			err := awaitResult(t, validateDone, "the validation to return")
			require.Error(t, err)
			require.ErrorContains(t, err, "failed to get block headers")
		})
	}
}

// quickProbeChain fails or answers GetBlockExists as set and counts AssignBlockID calls.
type quickProbeChain struct {
	blockchain.ClientI

	existsErr error
	assigned  atomic.Int32
}

func (chain *quickProbeChain) GetBlockExists(ctx context.Context, hash *chainhash.Hash) (bool, error) {
	if chain.existsErr != nil {
		return false, chain.existsErr
	}

	return chain.ClientI.GetBlockExists(ctx, hash)
}

func (chain *quickProbeChain) AssignBlockID(ctx context.Context, hash *chainhash.Hash) (uint64, error) {
	chain.assigned.Add(1)

	return chain.ClientI.AssignBlockID(ctx, hash)
}

// TestWriteGate_QuickValidationStopsWhenStoredCheckFails: when the stored check fails on an unstored
// block, quick validation returns the error, frees the gate and writes nothing.
func TestWriteGate_QuickValidationStopsWhenStoredCheckFails(t *testing.T) {
	for _, entry := range quickEntryPoints {
		t.Run(entry.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			harness := newMinedTagHarness(t, ctx, "write_gate_exists_err_"+entry.name)
			defer harness.validation.StopCaches()

			chain := &quickProbeChain{ClientI: harness.chain, existsErr: errors.NewServiceError("injected stored check failure")}
			harness.validation.blockchainClient = chain

			require.NoError(t, harness.utxoStore.Delete(ctx, harness.spendTx.TxIDChainHash()))
			storeQuickValidationFiles(t, ctx, harness)

			err := entry.run(t, ctx, harness.validation, cloneBlock(t, harness.block))
			require.Error(t, err)
			require.ErrorContains(t, err, "failed to check whether the block is stored")

			require.Zero(t, gateEntryCount(&harness.validation.writeGate), "the block's gate is free")
			require.Zero(t, chain.assigned.Load(), "no block id was taken")

			_, getErr := harness.utxoStore.Get(ctx, harness.spendTx.TxIDChainHash())
			require.Error(t, getErr)
			require.True(t, isRecordMissing(getErr), "nothing was written: %v", getErr)
		})
	}
}

// A failed stored check must stop full validation before it can recreate a pruned record.
func TestWriteGate_FullValidationStopsWhenStoredCheckFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	harness := newMinedTagHarness(t, ctx, "write_gate_full_exists_err")
	defer harness.validation.StopCaches()

	storeQuickValidationFiles(t, ctx, harness)
	require.NoError(t, harness.validation.quickValidateBlock(ctx, harness.block, "test", ""))
	require.NoError(t, harness.utxoStore.Delete(ctx, harness.spendTx.TxIDChainHash()))
	harness.validation.blockExistsCache.Delete(*harness.block.Hash())

	lookupErr := errors.NewServiceError("injected stored check failure")
	harness.validation.blockchainClient = &quickProbeChain{ClientI: harness.chain, existsErr: lookupErr}
	pass := &racingFullPass{
		MockSubtreeValidation: &subtreevalidation.MockSubtreeValidation{},
		store:                 harness.utxoStore,
		txs:                   []*bt.Tx{harness.spendTx},
		height:                minedTagBlockHeight,
		snapshotted:           make(chan struct{}),
		resume:                make(chan struct{}),
	}
	close(pass.resume)
	harness.validation.subtreeValidationClient = pass

	err := harness.validation.ValidateBlock(ctx, cloneBlock(t, harness.block), "test")
	requireNoUnminedRecord(t, ctx, harness.utxoStore, harness.spendTx)
	require.ErrorIs(t, err, lookupErr)
	require.Zero(t, gateEntryCount(&harness.validation.writeGate), "the block's gate is free")
}

// storingFullPass is a subtree check that waits on resume and then passes, so the full validation
// holding the gate goes on to store the block.
type storingFullPass struct {
	*subtreevalidation.MockSubtreeValidation

	entered chan struct{}
	resume  chan struct{}
}

func (pass *storingFullPass) CheckBlockSubtrees(ctx context.Context, _ *model.Block, _, _ string, _ bool) error {
	close(pass.entered)

	select {
	case <-pass.resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestWriteGate_QuickValidationSkipsBlockStoredWhileItWaited: a full validation holds the gate and
// stores the block while quick validation waits, so quick validation writes nothing afterwards.
func TestWriteGate_QuickValidationSkipsBlockStoredWhileItWaited(t *testing.T) {
	t.Parallel()

	for _, entry := range quickEntryPoints {
		t.Run(entry.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			harness := newMinedTagHarness(t, ctx, "write_gate_stored_while_waiting_"+entry.name)
			defer harness.validation.StopCaches()

			validation := harness.validation
			storeQuickValidationFiles(t, ctx, harness)

			pass := &storingFullPass{
				MockSubtreeValidation: &subtreevalidation.MockSubtreeValidation{},
				entered:               make(chan struct{}),
				resume:                make(chan struct{}),
			}
			validation.subtreeValidationClient = pass

			var resumeOnce sync.Once

			validation.writeGate.onWait = func(chainhash.Hash) {
				resumeOnce.Do(func() { close(pass.resume) })
			}

			fullDone := make(chan error, 1)

			go func() { fullDone <- validation.ValidateBlock(ctx, harness.block, "test") }()

			gateAwait(t, pass.entered, "the full validation to reach its subtree check")

			quickDone := make(chan error, 1)
			quickBlock := cloneBlock(t, harness.block)

			go func() { quickDone <- entry.run(t, ctx, validation, quickBlock) }()

			require.NoError(t, awaitResult(t, fullDone, "the full validation"))
			require.NoError(t, awaitResult(t, quickDone, "quick validation"))

			stored, err := harness.chain.GetBlockExists(ctx, harness.block.Hash())
			require.NoError(t, err)
			require.True(t, stored, "the full validation stored the block")

			data, err := harness.utxoStore.Get(ctx, harness.spendTx.TxIDChainHash(), fields.BlockIDs)
			require.NoError(t, err)
			require.Empty(t, data.BlockIDs, "quick validation stamped a record of a block another route stored")
			require.Zero(t, gateEntryCount(&validation.writeGate))
		})
	}
}

// TestWriteGate_FullValidationWaitsForQuickHolder: a full validation waits while another validation
// holds the block's gate, writes nothing once the holder has stored the block, and stops waiting
// when its context ends.
func TestWriteGate_FullValidationWaitsForQuickHolder(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		cancel bool
	}{
		{name: "holder stores the block while the full validation waits"},
		{name: "context ends while the full validation waits", cancel: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			harness := newMinedTagHarness(t, ctx, "write_gate_full_waits_"+strings.ReplaceAll(tt.name, " ", "_"))
			defer harness.validation.StopCaches()

			validation := harness.validation
			require.NoError(t, harness.utxoStore.Delete(ctx, harness.spendTx.TxIDChainHash()))

			pass := &subtreevalidation.MockSubtreeValidation{}
			pass.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
			validation.subtreeValidationClient = pass

			validateCtx, cancelValidate := context.WithCancel(ctx)
			defer cancelValidate()

			waiting := make(chan struct{}, 1)
			validation.writeGate.onWait = func(chainhash.Hash) {
				if tt.cancel {
					cancelValidate()
				}

				waiting <- struct{}{}
			}

			// The test holds the gate as a quick validation would.
			holder, err := validation.writeGate.acquire(ctx, *harness.block.Hash())
			require.NoError(t, err)

			fullDone := make(chan error, 1)

			go func() { fullDone <- validation.ValidateBlock(validateCtx, harness.block, "test") }()

			gateAwait(t, waiting, "the full validation to find the gate held")

			if tt.cancel {
				err = awaitResult(t, fullDone, "the cancelled full validation")
				require.Error(t, err)
				require.ErrorContains(t, err, "stopped waiting for another validation of this block")
				require.Equal(t, 1, gateEntryCount(&validation.writeGate), "only the holder's entry is left")

				holder()
			} else {
				pass.AssertNotCalled(t, "CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything)

				require.NoError(t, harness.chain.AddBlock(ctx, harness.block, "test", options.WithSubtreesSet(true), options.WithMinedSet(true)))
				holder()

				require.NoError(t, awaitResult(t, fullDone, "the full validation after the holder stored the block"))
			}

			pass.AssertNotCalled(t, "CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			require.Zero(t, gateEntryCount(&validation.writeGate), "the block's gate is free")

			_, getErr := harness.utxoStore.Get(ctx, harness.spendTx.TxIDChainHash())
			require.Error(t, getErr)
			require.True(t, isRecordMissing(getErr), "the full validation wrote a record: %v", getErr)
		})
	}
}
