package blockvalidation

import (
	"context"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jarcoal/httpmock"
	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestOptimisticCorrupt_InvalidateFailure_EscalatesNotSilentlyAccepted pins the escalation guarantee
// (bitcoin-sv/teranode#4692): on the opt-in optimistic-background path a corrupt body was already
// AddBlock'd before block.Valid ran, so if the invalidate route's InvalidateBlock FAILS the block
// must NOT be left quietly on-chain — the guard escalates by re-queuing the block for revalidation
// (u.ReValidateBlock), which retries until the store recovers. Fault injection: InvalidateBlock is
// mocked to fail. Behaviour asserted: (1) InvalidateBlock is attempted, and (2) the block is
// re-queued on revalidateBlockChan (proving it is not silently accepted). A struct-literal
// BlockValidation is used (no background revalidate worker) so the re-queue can be observed on the
// channel directly — the same pattern existing revalidation tests use.
func TestOptimisticCorrupt_InvalidateFailure_EscalatesNotSilentlyAccepted(t *testing.T) {
	initPrometheusMetrics()
	httpmock.Activate()
	defer httpmock.DeactivateAndReset()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	// Opt in to optimistic mining on peer paths so the add-before-validate path runs.
	tSettings.BlockValidation.OptimisticMining = true
	tSettings.BlockValidation.OptimisticMiningPeerBlocks = true

	// Build a corrupt-body block: a real coinbase and a bound subtree that repeats a transaction, so
	// the integrity floor lets it be added and the background block.Valid returns ERR_BLOCK_CORRUPT.
	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	subtree, merkleRoot := boundDuplicateTxSubtree(t, coinbaseTx)
	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeStore := blobmemory.New()
	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	nBits, _ := model.NewNBitFromString("2000ffff")
	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  tSettings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: merkleRoot,
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           *nBits,
		Nonce:          0,
	}
	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}
		blockHeader.Nonce++
	}

	block, err := model.NewBlock(blockHeader, coinbaseTx, []*chainhash.Hash{subtree.RootHash()}, uint64(subtree.Length()), uint64(coinbaseTx.Size()), 100, 0) //nolint:gosec
	require.NoError(t, err)

	// Fault injection: InvalidateBlock always fails, and signals that it was attempted.
	invalidateAttempted := make(chan struct{}, 1)
	mockBlockchain := &blockchain.Mock{}
	mockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
	mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil)
	mockBlockchain.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{1}, nil)
	mockBlockchain.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(nBits, nil).Maybe()
	mockBlockchain.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil).Maybe()
	mockBlockchain.On("GetBlockHeader", mock.Anything, mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 99, MinedSet: true}, nil).Maybe()
	mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100}, nil).Maybe()
	mockBlockchain.On("AddBlock", mock.Anything, block, mock.Anything, mock.Anything).Return(nil)
	mockBlockchain.On("InvalidateBlock", mock.Anything, block.Header.Hash()).Return([]chainhash.Hash{}, errors.NewError("invalidate store unavailable")).Run(func(mock.Arguments) {
		select {
		case invalidateAttempted <- struct{}{}:
		default:
		}
	})

	// The block carries a subtree, so validateBlockSubtrees runs before the optimistic AddBlock;
	// let it pass so the corrupt verdict comes from the background block.Valid (repeated tx).
	subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
	subtreeValidationClient.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)
	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

	// Buffered so the escalation's ReValidateBlock enqueue never blocks and can be observed here.
	revalidateChan := make(chan revalidateBlockData, 2)

	bv := &BlockValidation{
		logger:                        logger,
		settings:                      tSettings,
		blockchainClient:              mockBlockchain,
		subtreeStore:                  subtreeStore,
		txStore:                       blobmemory.New(),
		utxoStore:                     utxoStore,
		subtreeValidationClient:       subtreeValidationClient,
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		subtreeExistsCache:            expiringmap.New[chainhash.Hash, bool](10 * time.Minute),
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		setMinedChan:                  make(chan *chainhash.Hash, 1),
		revalidateBlockChan:           revalidateChan,
		stats:                         gocore.NewStat("blockvalidation"),
	}
	defer bv.StopCaches()

	// Optimistic path: ValidateBlock returns nil after the optimistic AddBlock; the corrupt verdict
	// and the escalation happen in the background goroutine.
	err = bv.ValidateBlock(ctx, block, "test")
	require.NoError(t, err)

	select {
	case <-invalidateAttempted:
		// good: the invalidate route was taken (block not left silently accepted)
	case <-time.After(2 * time.Second):
		t.Fatal("InvalidateBlock was not attempted on the optimistic-background corrupt path")
	}

	// The invalidate FAILED, so the escalation must re-queue the block for revalidation rather than
	// leave the optimistically-added corrupt body quietly on-chain.
	select {
	case data := <-revalidateChan:
		require.Equal(t, block.Hash(), data.block.Hash(), "the corrupt block must be re-queued for revalidation after InvalidateBlock fails")
	case <-time.After(2 * time.Second):
		t.Fatal("InvalidateBlock failed but the block was NOT re-queued: a corrupt tip would be left silently accepted")
	}
}

// invalidateFailsFirstNClient wraps a real blockchain client and makes the first N InvalidateBlock
// calls fail, delegating every later call (and every other method) to the real client. This is the
// fault injection the convergence test needs: the optimistic path's InvalidateBlock must fail so the
// block is re-queued, and the retry's InvalidateBlock must then genuinely land in the store so the
// end state can be asserted against real persisted metadata rather than against a mock's own return.
type invalidateFailsFirstNClient struct {
	blockchain.ClientI

	failFirst int

	mu    sync.Mutex
	calls int
}

func (c *invalidateFailsFirstNClient) InvalidateBlock(ctx context.Context, blockHash *chainhash.Hash) ([]chainhash.Hash, error) {
	c.mu.Lock()
	c.calls++
	attempt := c.calls
	c.mu.Unlock()

	if attempt <= c.failFirst {
		return nil, errors.NewError("invalidate store unavailable")
	}

	return c.ClientI.InvalidateBlock(ctx, blockHash)
}

func (c *invalidateFailsFirstNClient) attempts() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.calls
}

// coinbaseAtHeight builds a coinbase whose BIP34 scriptSig encodes the given height, using
// production's own canonical minimal encoder so ExtractCoinbaseHeight accepts it. The "/Test" tag is
// not decoration: EncodeCoinbaseHeightPush emits a single opcode for heights <= 16, and a 1-byte
// scriptSig fails the 2-byte consensus minimum in block.Valid.
//
// Tests that drive a REAL blockchain store must use a height matching the height the store will
// derive from the parent, not the height carried on the model block. StoreBlock re-derives the height
// from the parent chain and applies its own BIP34 coinbase-height guard to every non-invalid write,
// so a coinbase encoding some other height couples the test to the network's BIP34 activation height
// for no reason.
func coinbaseAtHeight(t *testing.T, height uint32) *bt.Tx {
	t.Helper()

	privateKey, err := bec.NewPrivateKey()
	require.NoError(t, err)
	address, err := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	require.NoError(t, err)

	scriptSig := util.EncodeCoinbaseHeightPush(height)
	scriptSig = append(scriptSig, "/Test"...)

	coinbaseTx := bt.NewTx()
	require.NoError(t, coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes(scriptSig)
	require.NoError(t, coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000))
	require.True(t, coinbaseTx.IsCoinbase())

	return coinbaseTx
}

// boundDuplicateTxSubtree builds the corrupt body the optimistic invalidate route is tested with: a
// subtree holding the coinbase placeholder and then one transaction twice, and the header merkle
// root that commits to it with coinbaseTx in the placeholder's slot. The body is bound to its header
// and its coinbase is sound, so the integrity floor passes it and the block is added early. The
// background block.Valid then finds the repeated transaction (CVE-2012-2459) and returns corrupt,
// which is the verdict only the background run can reach.
func boundDuplicateTxSubtree(t *testing.T, coinbaseTx *bt.Tx) (*subtreepkg.Subtree, *chainhash.Hash) {
	t.Helper()

	subtree, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(chainhash.Hash{0xD0}, 1, 100))
	require.NoError(t, subtree.AddNode(chainhash.Hash{0xD0}, 1, 100))

	merkleRoot, err := subtree.RootHashWithReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	require.NoError(t, err)

	return subtree, merkleRoot
}

// TestOptimisticCorrupt_ReValidationConvergesOnInvalidation is the end-to-end half of bitcoin-sv/teranode#4692. TestOptimisticCorrupt_InvalidateFailure_EscalatesNotSilentlyAccepted
// proves the optimistic path RE-QUEUES when InvalidateBlock fails; this proves the re-queue actually
// CONVERGES, which is what the promise in that path's comment claims and what the old reValidateBlock
// gate could never deliver (a corrupt error matched neither ErrBlockInvalid nor ErrBlockIncomplete,
// so the retry re-failed corrupt and returned without invalidating — forever).
//
// Everything but the first InvalidateBlock is real: a sqlitememory blockchain store, so the closing
// assertion is that the corrupt tip is genuinely recorded Invalid in the store, not that a mock was
// called.
func TestOptimisticCorrupt_ReValidationConvergesOnInvalidation(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	// Opt in to optimistic mining on peer paths so the body is AddBlock'd before block.Valid runs —
	// the only path on which invalidating a corrupt body is correct, because it is already on-chain.
	tSettings.BlockValidation.OptimisticMining = true
	tSettings.BlockValidation.OptimisticMiningPeerBlocks = true

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	realClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// waitForPreviousBlocksToBeProcessed gates on the parent being mined, and the store writes
	// genesis unmined; without this the optimistic AddBlock is never reached.
	require.NoError(t, realClient.SetBlockMinedSet(ctx, tSettings.ChainCfgParams.GenesisHash, 0))

	blockchainClient := &invalidateFailsFirstNClient{ClientI: realClient, failFirst: 1}

	// The whole test hinges on the FIRST AddBlock succeeding: the corrupt tip has to reach the store
	// before background block.Valid condemns it, otherwise there is no on-chain block for the retry to
	// converge on. The parent is genesis, so StoreBlock derives height 1 and applies its own BIP34
	// coinbase-height guard to that (non-invalid) write. Encode height 1 in the coinbase and carry the
	// same height on the model block, so the model height, the store-derived height and the
	// coinbase-encoded height all agree and the fixture does not depend on where BIP34 activates.
	// The coinbase does NOT need to be bad: the corrupt verdict comes from the repeated
	// transaction, which the duplicate check finds well before the BIP34 and fee checks.
	const blockHeight = uint32(1)

	coinbaseTx := coinbaseAtHeight(t, blockHeight)

	// A bound subtree, stored, that repeats a transaction: the integrity floor passes it, so it is
	// added, and the duplicate check returns ERR_BLOCK_CORRUPT in the background block.Valid.
	subtree, merkleRoot := boundDuplicateTxSubtree(t, coinbaseTx)

	subtreeStore := blobmemory.New()
	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	// Mined to the regtest 207fffff target so the real GetNextWorkRequired/difficulty gate accepts it.
	hdr := minedBIP34Header(t, 4, tSettings.ChainCfgParams.GenesisHash, merkleRoot)

	block, err := model.NewBlock(hdr, coinbaseTx, []*chainhash.Hash{subtree.RootHash()},
		uint64(subtree.Length()), uint64(coinbaseTx.Size()), blockHeight, 0) //nolint:gosec
	require.NoError(t, err)

	subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
	subtreeValidationClient.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)
	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

	// Buffered, and with no background revalidate worker, so the re-queue can be observed and then
	// driven deterministically from the test rather than raced against a worker.
	revalidateChan := make(chan revalidateBlockData, 2)

	bv := &BlockValidation{
		logger:                        logger,
		settings:                      tSettings,
		blockchainClient:              blockchainClient,
		subtreeStore:                  subtreeStore,
		txStore:                       blobmemory.New(),
		utxoStore:                     utxoStore,
		subtreeValidationClient:       subtreeValidationClient,
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		subtreeExistsCache:            expiringmap.New[chainhash.Hash, bool](10 * time.Minute),
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		setMinedChan:                  make(chan *chainhash.Hash, 1),
		revalidateBlockChan:           revalidateChan,
		stats:                         gocore.NewStat("blockvalidation"),
	}
	defer bv.StopCaches()

	require.NoError(t, bv.ValidateBlock(ctx, block, "test"),
		"the optimistic path returns once the block is added; the corrupt verdict lands in the background")

	var requeued revalidateBlockData

	select {
	case requeued = <-revalidateChan:
		// good: InvalidateBlock failed, so the block was re-queued instead of left silently accepted
	case <-time.After(10 * time.Second):
		t.Fatal("the corrupt body was not re-queued after InvalidateBlock failed")
	}

	require.Equal(t, 1, blockchainClient.attempts(), "the optimistic path must have attempted the invalidate exactly once")
	require.Equal(t, block.Hash(), requeued.block.Hash())

	// The premise of the whole branch: the body really is on-chain, because it was added before
	// block.Valid ran.
	exists, err := realClient.GetBlockExists(ctx, block.Header.Hash())
	require.NoError(t, err)
	require.True(t, exists, "the optimistic path added the block before validating it")

	_, metaBefore, err := realClient.GetBlockHeader(ctx, block.Header.Hash())
	require.NoError(t, err)
	require.NotNil(t, metaBefore)
	require.False(t, metaBefore.Invalid, "the failed invalidate left the corrupt tip accepted — this is the state the retry must fix")

	// The re-queued revalidation: it re-fails corrupt (nothing about the body changed), and THAT is
	// the case the old gate dropped on the floor. It must now invalidate, because the block is stored.
	revalidateErr := bv.reValidateBlock(context.Background(), requeued)
	require.Error(t, revalidateErr)
	require.True(t, errors.IsBlockCorrupt(revalidateErr), "the body is still corrupt on the retry, got: %v", revalidateErr)

	require.Equal(t, 2, blockchainClient.attempts(), "the retry must attempt the invalidate again rather than return silently")

	_, metaAfter, err := realClient.GetBlockHeader(ctx, block.Header.Hash())
	require.NoError(t, err)
	require.NotNil(t, metaAfter)
	require.True(t, metaAfter.Invalid,
		"the re-queue must CONVERGE: the optimistically-added corrupt tip has to end up invalid in the store")
}

// newCorruptRevalidationHarness builds a block whose body fails CheckMerkleRoot (a real coinbase and
// subtree with a zeroed header merkle root, so block.Valid returns ERR_BLOCK_CORRUPT) together with a
// BlockValidation wired to drive reValidateBlock directly. blockIsStored controls what
// GetBlockExists reports, which is the on-chain guard the corrupt branch keys on. The returned
// channel receives one value per InvalidateBlock call.
func newCorruptRevalidationHarness(ctx context.Context, t *testing.T, blockIsStored bool) (*BlockValidation, *model.Block, chan struct{}) {
	t.Helper()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	privateKey, err := bec.NewPrivateKey()
	require.NoError(t, err)
	address, err := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	require.NoError(t, err)

	coinbaseTx := bt.NewTx()
	require.NoError(t, coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	require.NoError(t, coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000))

	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	subtreeStore := blobmemory.New()
	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	nBits, err := model.NewNBitFromString("2000ffff")
	require.NoError(t, err)

	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  tSettings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: &chainhash.Hash{},         // zeroed -> CheckMerkleRoot fails -> corrupt
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           *nBits,
		Nonce:          0,
	}

	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	block, err := model.NewBlock(blockHeader, coinbaseTx, []*chainhash.Hash{subtree.RootHash()},
		uint64(subtree.Length()), uint64(coinbaseTx.Size()), 100, 0) //nolint:gosec
	require.NoError(t, err)

	invalidateCalled := make(chan struct{}, 2)

	mockBlockchain := &blockchain.Mock{}
	mockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(blockIsStored, nil).Maybe()
	mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil).Maybe()
	mockBlockchain.On("GetBlockHeader", mock.Anything, mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 99, MinedSet: true}, nil).Maybe()
	mockBlockchain.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(nBits, nil).Maybe()
	mockBlockchain.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil).Maybe()
	mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100}, nil).Maybe()
	mockBlockchain.On("InvalidateBlock", mock.Anything, mock.Anything).Return([]chainhash.Hash{}, nil).Run(func(mock.Arguments) {
		select {
		case invalidateCalled <- struct{}{}:
		default:
		}
	}).Maybe()

	subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
	subtreeValidationClient.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)
	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

	bv := &BlockValidation{
		logger:                        logger,
		settings:                      tSettings,
		blockchainClient:              mockBlockchain,
		subtreeStore:                  subtreeStore,
		txStore:                       blobmemory.New(),
		utxoStore:                     utxoStore,
		subtreeValidationClient:       subtreeValidationClient,
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		subtreeExistsCache:            expiringmap.New[chainhash.Hash, bool](10 * time.Minute),
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		setMinedChan:                  make(chan *chainhash.Hash, 1),
		revalidateBlockChan:           make(chan revalidateBlockData, 2),
		stats:                         gocore.NewStat("blockvalidation"),
	}

	return bv, block, invalidateCalled
}

// TestReValidateBlock_CorruptConvergesOnlyWhenOptimisticallyAdded covers bitcoin-sv/teranode#4692.
// The optimistic path re-queues revalidation when InvalidateBlock fails, promising to "converge on
// invalidation" — but reValidateBlock's gate matched only ErrBlockInvalid and ErrBlockIncomplete,
// and a corrupt body matches neither, so the retry re-ran block.Valid, failed corrupt again and
// returned WITHOUT invalidating: it could never converge.
//
// The fix gates the corrupt→invalidate decision on the explicit optimisticallyAdded flag carried by
// the requeue, NOT on GetBlockExists. Gating on existence was too loose: ANY already-accepted block
// re-validated to a corrupt verdict (e.g. a bad local subtree read) satisfies GetBlockExists and
// would be wrongly poisoned. With the flag, only the one post-AddBlock optimistic requeue can
// invalidate; every other revalidation of an on-chain block leaves it untouched.
func TestReValidateBlock_CorruptConvergesOnlyWhenOptimisticallyAdded(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	t.Run("optimistically-added corrupt body converges on invalidation", func(t *testing.T) {
		bv, block, invalidateCalled := newCorruptRevalidationHarness(ctx, t, true)
		defer bv.StopCaches()

		err := bv.reValidateBlock(context.Background(), revalidateBlockData{block: block, baseURL: "test", optimisticallyAdded: true})
		require.Error(t, err)
		require.True(t, errors.IsBlockCorrupt(err), "the retry must still see a corrupt body, got: %v", err)

		select {
		case <-invalidateCalled:
			// good: the re-queued revalidation converged instead of returning silently
		default:
			t.Fatal("an optimistically-added corrupt body must be invalidated on revalidation, otherwise the re-queue can never converge")
		}
	})

	t.Run("corrupt body on chain but NOT optimistically added is never invalidated", func(t *testing.T) {
		// The block IS in the store (GetBlockExists true) — exactly the case the old GetBlockExists
		// gate wrongly poisoned. With optimisticallyAdded false it must NOT be invalidated.
		bv, block, invalidateCalled := newCorruptRevalidationHarness(ctx, t, true)
		defer bv.StopCaches()

		err := bv.reValidateBlock(context.Background(), revalidateBlockData{block: block, baseURL: "test", optimisticallyAdded: false})
		require.Error(t, err)
		require.True(t, errors.IsBlockCorrupt(err), "got: %v", err)

		select {
		case <-invalidateCalled:
			t.Fatal("a corrupt body that was not optimistically added must NOT be invalidated — that would poison a hash we hold no bound evidence against")
		default:
			// good: the flag gate held even though the block is on chain
		}
	})
}

// corruptSubtreeValidationClient replaces the harness's pass-through CheckBlockSubtrees stub with one
// that returns ERR_BLOCK_CORRUPT, so subtree validation — not the later block.Valid merkle check — is
// the first detector. That is the only way to exercise reValidateBlock's EARLY RETURN from
// validateBlockSubtrees (bitcoin-sv/teranode#4692).
func corruptSubtreeValidationClient(t *testing.T, bv *BlockValidation) {
	t.Helper()

	corruptClient := &subtreevalidation.MockSubtreeValidation{}
	corruptClient.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(errors.NewBlockCorruptError("[ValidateSubtreeInternal] duplicate transaction in subtree at index 1"))
	bv.subtreeValidationClient = corruptClient
}

// TestReValidateBlock_CorruptInSubtreeValidationConvergesWhenOptimisticallyAdded covers the second
// half of the corrupt→invalidate convergence (bitcoin-sv/teranode#4692).
//
// reValidateBlock returned the validateBlockSubtrees error immediately, BEFORE the
// invalidateCorruptOnChain gate that sits in the block.Valid failure branch below it. So an
// optimistically-added block whose retry failed corrupt INSIDE subtree validation — the
// CVE-2012-2459 duplicate case, which ValidateSubtreeInternal detects and which never reaches
// block.Valid at all — never reached InvalidateBlock and stayed on-chain unvalidated once the bounded
// retries exhausted. That is the silently-accepted corrupt tip the flag exists to prevent.
//
// This is the sibling of TestReValidateBlock_CorruptConvergesOnlyWhenOptimisticallyAdded, which
// covers the same convergence when block.Valid is the detector. Both halves matter because the two
// corrupt sources are reached on different branches of the same function.
//
// Only reachable in production under the peer-blocks opt-in (OptimisticMiningPeerBlocks, default
// false), which is why this was a latent hole rather than a live one.
func TestReValidateBlock_CorruptInSubtreeValidationConvergesWhenOptimisticallyAdded(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bv, block, invalidateCalled := newCorruptRevalidationHarness(ctx, t, true)
	defer bv.StopCaches()

	corruptSubtreeValidationClient(t, bv)

	err := bv.reValidateBlock(context.Background(), revalidateBlockData{block: block, baseURL: "test", optimisticallyAdded: true})
	require.Error(t, err)
	require.True(t, errors.IsBlockCorrupt(err), "the retry must still see a corrupt body, got: %v", err)
	require.False(t, errors.Is(err, errors.ErrBlockInvalid), "a corrupt verdict must never be returned as invalid")

	select {
	case <-invalidateCalled:
		// good: the early return no longer skips the invalidate decision
	default:
		t.Fatal("an optimistically-added block whose retry fails corrupt inside subtree validation must be invalidated, otherwise it stays on-chain unvalidated")
	}
}

// TestReValidateBlock_CorruptInSubtreeValidationNotInvalidatedWhenNotOptimisticallyAdded is the
// never-poison direction of the gate added above (bitcoin-sv/teranode#4692). The new invalidate is
// conditioned on optimisticallyAdded exactly as the block.Valid gate below it is, so with the flag
// false — every ordinary path, every retry, every already-validated block — a corrupt verdict from
// subtree validation must still return unwrapped and leave the hash untouched. Poisoning here would
// condemn a hash on the strength of a body we hold no bound evidence against.
func TestReValidateBlock_CorruptInSubtreeValidationNotInvalidatedWhenNotOptimisticallyAdded(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// The block IS in the store, so this also pins that the gate keys on the flag rather than on
	// GetBlockExists.
	bv, block, invalidateCalled := newCorruptRevalidationHarness(ctx, t, true)
	defer bv.StopCaches()

	corruptSubtreeValidationClient(t, bv)

	err := bv.reValidateBlock(context.Background(), revalidateBlockData{block: block, baseURL: "test", optimisticallyAdded: false})
	require.Error(t, err)
	require.True(t, errors.IsBlockCorrupt(err), "got: %v", err)

	select {
	case <-invalidateCalled:
		t.Fatal("a corrupt subtree body that was not optimistically added must NOT be invalidated — that would poison a hash we hold no bound evidence against")
	default:
		// good: the flag gate held even though the block is on chain
	}
}

// TestReValidateBlock_WrongFileUnderRightKeyIsStorageNotCorrupt pins the READ-SIDE leg of the
// invariant that licenses the optimisticallyAdded flag (bitcoin-sv/teranode#4692): a corrupt verdict on
// a flagged retry is attributable to the received body, because local state cannot produce one. The
// load path re-binds every subtree file to the key it was read under (ValidateSubtreeMatchesKey in
// model.Block.GetAndValidateSubtrees) and reports a mismatch as a STORAGE error, which is not
// IsBlockCorrupt and therefore cannot satisfy the invalidate gate.
//
// The fault injected here is precisely the one the flag was read as exposing: a stale or foreign
// blob — a different but internally valid subtree file — sitting under the hash the block names. The
// verdict must be a retryable storage error and the block must NOT be invalidated, even though this
// block's header merkle root is bogus and would produce a corrupt verdict if the file loaded.
//
// The write-side leg (every producer binds content to key — the two peer-keyed writers by verifying
// the bytes hash to the requested hash, the legacy writer by keying on the root it computes from the
// object it serialises) is a property of those call sites and is covered where they live, not here.
//
// Mutation proof: removing the ValidateSubtreeMatchesKey call from GetAndValidateSubtrees turns this
// red — the verdict becomes corrupt and the block is invalidated. The positive control is
// TestReValidateBlock_CorruptConvergesOnlyWhenOptimisticallyAdded's first case, where a genuinely
// body-derived corrupt verdict on a flagged retry DOES invalidate, so this test cannot pass by
// disabling the route.
func TestReValidateBlock_WrongFileUnderRightKeyIsStorageNotCorrupt(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bv, block, invalidateCalled := newCorruptRevalidationHarness(ctx, t, true)
	defer bv.StopCaches()

	namedHash := block.Subtrees[0]

	// A DIFFERENT, internally valid subtree: it deserializes cleanly and its own header root claim
	// matches its own content — it simply is not the subtree the block named.
	foreign, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, foreign.AddCoinbaseNode())
	require.NoError(t, foreign.AddNode(chainhash.HashH([]byte("foreign-subtree-node")), 1, 1))
	require.False(t, foreign.RootHash().IsEqual(namedHash), "the substituted file must belong to a different hash")

	foreignBytes, err := foreign.Serialize()
	require.NoError(t, err)

	require.NoError(t, bv.subtreeStore.Del(ctx, namedHash[:], fileformat.FileTypeSubtree))
	require.NoError(t, bv.subtreeStore.Set(ctx, namedHash[:], fileformat.FileTypeSubtree, foreignBytes))

	err = bv.reValidateBlock(context.Background(), revalidateBlockData{block: block, baseURL: "test", optimisticallyAdded: true})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrStorageError), "a wrong file under the right key is a storage fault, got: %v", err)
	require.False(t, errors.IsBlockCorrupt(err), "local state must never produce a corrupt verdict, got: %v", err)

	select {
	case <-invalidateCalled:
		t.Fatal("a storage fault must never invalidate: that is what keeps a flagged retry from poisoning an honest hash on a bad local read")
	default:
		// good: the verdict is transient, so the block stays on chain and the read is re-driven
	}
}

// TestValidateBlock_SubtreeCorrupt_StrikeGatedOnRevalidation covers the fourth corrupt-strike gate
// (bitcoin-sv/teranode#4692): when subtree validation returns a corrupt-body verdict, the serving
// peer is struck on a normal (serving) delivery but NOT on the revalidation path — RevalidateBlock
// carries the original announcing peer's stale ID, which neither served this read nor is
// necessarily connected. Fault injection: CheckBlockSubtrees returns corrupt. Behaviour: a strike
// on the non-revalidation run, none on the revalidation run.
func TestValidateBlock_SubtreeCorrupt_StrikeGatedOnRevalidation(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// A mined block carrying a subtree, so the flow reaches validateBlockSubtrees.
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})

	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	nBits, _ := model.NewNBitFromString("2000ffff")
	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  tSettings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           *nBits,
		Nonce:          0,
	}
	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}
		blockHeader.Nonce++
	}

	block, err := model.NewBlock(blockHeader, coinbaseTx, []*chainhash.Hash{subtree.RootHash()}, uint64(subtree.Length()), uint64(coinbaseTx.Size()), 100, 0) //nolint:gosec
	require.NoError(t, err)

	// run drives ValidateBlockWithOptions with a corrupt subtree verdict and returns the strikes the
	// fake p2p client recorded.
	run := func(isRevalidation bool) []corruptBanScoreCall {
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)
		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)
		t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

		mockBlockchain := &blockchain.Mock{}
		mockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		// Revalidation requires the block to currently be marked invalid.
		mockBlockchain.On("GetBlockHeader", mock.Anything, block.Header.Hash()).Return(block.Header, &model.BlockHeaderMeta{Invalid: true}, nil).Maybe()
		mockBlockchain.On("GetBlockHeader", mock.Anything, mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 99, MinedSet: true}, nil).Maybe()
		mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil).Maybe()
		mockBlockchain.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(nBits, nil).Maybe()
		mockBlockchain.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil).Maybe()
		mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100}, nil).Maybe()

		subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
		subtreeValidationClient.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(errors.NewBlockCorruptError("corrupt subtree body"))

		fake := &corruptStrikeP2PClient{}

		bv := &BlockValidation{
			logger:                        logger,
			settings:                      tSettings,
			blockchainClient:              mockBlockchain,
			subtreeStore:                  blobmemory.New(),
			txStore:                       blobmemory.New(),
			utxoStore:                     utxoStore,
			subtreeValidationClient:       subtreeValidationClient,
			p2pClient:                     fake,
			lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			subtreeExistsCache:            expiringmap.New[chainhash.Hash, bool](10 * time.Minute),
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			setMinedChan:                  make(chan *chainhash.Hash, 1),
			revalidateBlockChan:           make(chan revalidateBlockData, 2),
			stats:                         gocore.NewStat("blockvalidation"),
		}
		defer bv.StopCaches()

		err = bv.ValidateBlockWithOptions(ctx, block, "test", &ValidateBlockOptions{
			IsRevalidation:          isRevalidation,
			DisableOptimisticMining: true,
			PeerID:                  "announcing-peer",
		})
		require.Error(t, err)
		require.True(t, errors.IsBlockCorrupt(err), "a corrupt subtree body must surface as corrupt, got: %v", err)

		return fake.recorded()
	}

	// Normal serving delivery: the serving peer IS struck.
	serving := run(false)
	require.Len(t, serving, 1, "a non-revalidation corrupt subtree must strike the serving peer once")
	require.Equal(t, "announcing-peer", serving[0].peerID)

	// Revalidation: the stale announcing peer must NOT be struck.
	require.Empty(t, run(true), "revalidation must NOT strike the stale announcing peer (bitcoin-sv/teranode#4692)")
}

// addBlockTolerantInvalidateRecordingClient wraps a REAL blockchain client. It absorbs the
// ErrBlockExists an AddBlock of an already-stored block returns, and signals each InvalidateBlock
// call on a channel. Every other method, and every read, goes to the real client.
//
// The tolerance is what makes the optimistic-background REVALIDATION path reachable at all, and is
// itself evidence for the unreachability argument recorded at the gate: a revalidation only happens
// for a block that is already stored, so the optimistic branch's AddBlock would return
// ErrBlockExists and ValidateBlockWithOptions would bail with a ServiceError long before the
// background block.Valid ran. Production never builds this option combination (the only
// IsRevalidation:true producer sets DisableOptimisticMining:true in the same literal); the gate
// exists so a future call site cannot introduce the divergence, and a test is the only way to
// exercise it.
type addBlockTolerantInvalidateRecordingClient struct {
	blockchain.ClientI

	// invalidateDone carries the real InvalidateBlock's error and is signalled AFTER that call
	// returns, never before it. A test receiving from it therefore knows the invalidation has
	// COMPLETED — and, since the corrupt branch takes its strike decision strictly earlier
	// (penalizeCorruptBlockPeer sits immediately above the InvalidateBlock call), that the strike
	// decision is final too. Signalling on entry instead would let the test assert "no strike"
	// while the branch had not yet reached the strike, which is a vacuous green.
	invalidateDone chan error
}

func (c *addBlockTolerantInvalidateRecordingClient) AddBlock(ctx context.Context, block *model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) error {
	err := c.ClientI.AddBlock(ctx, block, peerID, opts...)
	if err != nil && errors.Is(err, errors.ErrBlockExists) {
		return nil
	}

	return err
}

func (c *addBlockTolerantInvalidateRecordingClient) InvalidateBlock(ctx context.Context, blockHash *chainhash.Hash) ([]chainhash.Hash, error) {
	hashes, err := c.ClientI.InvalidateBlock(ctx, blockHash)

	select {
	case c.invalidateDone <- err:
	default:
	}

	return hashes, err
}

// TestOptimisticCorrupt_StrikeGatedOnRevalidation pins the M3 gate (bitcoin-sv/teranode#4692): the
// optimistic-BACKGROUND corrupt branch must skip the serving-peer strike on operator revalidation,
// exactly like its two sibling corrupt sites (the subtree-validation verdict and the non-optimistic
// block.Valid verdict). The peerID carried on a revalidation is the original announcing peer's stale
// ID: it neither served this read nor is necessarily still connected.
//
// The invalidate route stays UNGATED, and that is asserted here too: a corrupt body that is already
// on-chain must still be taken down whatever triggered the revalidation.
//
// Both runs use a real sqlitememory blockchain store and a real local client, so the corrupt verdict
// and the invalidation are produced by real code rather than by a mock's return value. The
// revalidation run additionally pre-stores the block and marks it invalid, because that is what the
// revalidation precheck requires.
//
// Both runs WAIT for the background branch before asserting, and fail loudly if it never arrives:
// the "zero strikes" assertion would otherwise be satisfiable by a branch that had not yet reached
// the strike, which is a vacuous green for the exact property this test exists to pin. See the
// two-stage wait in run for what each stage guarantees.
//
// Mutation proof: remove the !opts.IsRevalidation gate and the revalidation run records a strike
// against the stale announcing peer, reddening the "no strike" assertion.
func TestOptimisticCorrupt_StrikeGatedOnRevalidation(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.NewErrorTestLogger(t)
	// On the SUCCESSFUL-invalidate ending the branch logs once more after the invalidate returns
	// (BlockValidation.go's "invalidated (invalidate route…)" line), which is past the last point a
	// test can observe from outside. ErrorTestLogger routes Errorf to t.Logf, and t.Logf after the
	// test completes races with tRunner's teardown, so detach the logger from t before this test
	// returns. Shutdown is the logger's own guard for exactly this (an atomic flag checked inside
	// Errorf), not a timing workaround; it suppresses only log output, since Errorf here does not
	// fail the test. Deferred first, so it runs last.
	defer logger.Shutdown()

	const announcingPeer = "announcing-peer"

	// run drives ValidateBlockWithOptions down the OPTIMISTIC path (OptimisticMining on,
	// DisableOptimisticMining off) with a body that fails the duplicate-transaction check in the
	// background, and returns the strikes recorded plus whether the invalidate route ran.
	run := func(isRevalidation bool) ([]corruptBanScoreCall, bool) {
		tSettings := test.CreateBaseTestSettings(t)
		// Opt in so the body is AddBlock'd BEFORE block.Valid runs — the branch under test.
		tSettings.BlockValidation.OptimisticMining = true
		tSettings.BlockValidation.OptimisticMiningPeerBlocks = true

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
		require.NoError(t, err)

		realClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
		require.NoError(t, err)

		// waitForPreviousBlocksToBeProcessed gates on the parent being mined, and the store writes
		// genesis unmined; without this the optimistic AddBlock is never reached.
		require.NoError(t, realClient.SetBlockMinedSet(ctx, tSettings.ChainCfgParams.GenesisHash, 0))

		// Height 1, so the model height, the store-derived height and the BIP34 coinbase-encoded
		// height all agree (StoreBlock re-derives the height from the parent chain).
		const blockHeight = uint32(1)

		coinbaseTx := coinbaseAtHeight(t, blockHeight)

		// A bound, stored subtree that repeats a transaction: the integrity floor passes it, so it is
		// added, and the duplicate check returns ERR_BLOCK_CORRUPT in the background.
		subtree, merkleRoot := boundDuplicateTxSubtree(t, coinbaseTx)

		subtreeStore := blobmemory.New()
		subtreeBytes, err := subtree.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

		hdr := minedBIP34Header(t, 4, tSettings.ChainCfgParams.GenesisHash, merkleRoot)

		block, err := model.NewBlock(hdr, coinbaseTx, []*chainhash.Hash{subtree.RootHash()},
			uint64(subtree.Length()), uint64(coinbaseTx.Size()), blockHeight, 0) //nolint:gosec
		require.NoError(t, err)

		if isRevalidation {
			// The revalidation precheck requires the block to be stored AND currently invalid.
			require.NoError(t, realClient.AddBlock(ctx, block, announcingPeer))
			_, err = realClient.InvalidateBlock(ctx, block.Header.Hash())
			require.NoError(t, err)

			_, meta, metaErr := realClient.GetBlockHeader(ctx, block.Header.Hash())
			require.NoError(t, metaErr)
			require.True(t, meta.Invalid, "the fixture must present an invalid block, or the revalidation precheck bails")
		}

		invalidateDone := make(chan error, 1)
		blockchainClient := &addBlockTolerantInvalidateRecordingClient{ClientI: realClient, invalidateDone: invalidateDone}

		// Buffered, and drained below when the invalidate fails: that enqueue is the background
		// goroutine's LAST action on this branch (enqueueRevalidation logs before its send), so
		// receiving it means the goroutine has finished.
		revalidateChan := make(chan revalidateBlockData, 2)

		subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
		subtreeValidationClient.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)
		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)
		t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

		fake := &corruptStrikeP2PClient{}

		bv := &BlockValidation{
			logger:                        logger,
			settings:                      tSettings,
			blockchainClient:              blockchainClient,
			subtreeStore:                  subtreeStore,
			txStore:                       blobmemory.New(),
			utxoStore:                     utxoStore,
			subtreeValidationClient:       subtreeValidationClient,
			p2pClient:                     fake,
			lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			subtreeExistsCache:            expiringmap.New[chainhash.Hash, bool](10 * time.Minute),
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			setMinedChan:                  make(chan *chainhash.Hash, 1),
			revalidateBlockChan:           revalidateChan,
			stats:                         gocore.NewStat("blockvalidation"),
		}
		defer bv.StopCaches()

		// The optimistic path returns once the block is added; the corrupt verdict, the (gated)
		// strike and the invalidate all happen in the background goroutine.
		require.NoError(t, bv.ValidateBlockWithOptions(ctx, block, "http://peer", &ValidateBlockOptions{
			IsRevalidation:          isRevalidation,
			DisableOptimisticMining: false,
			PeerID:                  announcingPeer,
		}))

		// WAIT FOR THE BACKGROUND BRANCH, bounded, before asserting anything about it. Two stages,
		// because the branch has two possible endings:
		//
		//  1. invalidateDone is signalled after the real InvalidateBlock RETURNS. Since the corrupt
		//     branch takes its strike decision immediately above that call, receiving here means the
		//     strike decision is final — the "zero strikes" assertion cannot pass merely because the
		//     strike had not happened yet.
		//  2. If the invalidate failed, the branch re-queues revalidation, and that enqueue is its
		//     last action. Draining it means the goroutine is done.
		//
		// Failing loudly on timeout rather than returning a quiet false: a fixture that never
		// reaches the branch must not read as "gated".
		invalidated := false

		var invErr error

		select {
		case invErr = <-invalidateDone:
			invalidated = true
		case <-time.After(10 * time.Second):
			require.Fail(t, "the optimistic-background corrupt branch never completed InvalidateBlock")
		}

		if invErr != nil {
			select {
			case <-revalidateChan:
			case <-time.After(10 * time.Second):
				require.Fail(t, "a failed invalidate must re-queue revalidation; the background goroutine never finished")
			}
		}

		return fake.recorded(), invalidated
	}

	// Normal serving delivery: the serving peer IS struck, and the block is invalidated.
	serving, servingInvalidated := run(false)
	require.True(t, servingInvalidated, "the optimistic-background corrupt branch must take the invalidate route")
	require.Len(t, serving, 1, "a non-revalidation optimistic-background corrupt body must strike the serving peer once")
	require.Equal(t, announcingPeer, serving[0].peerID)

	// Revalidation: the stale announcing peer must NOT be struck — but the corrupt body that is
	// already on-chain must STILL be taken down.
	revalidation, revalidationInvalidated := run(true)
	require.True(t, revalidationInvalidated,
		"the invalidate route stays ungated: an on-chain corrupt body must be taken down whatever triggered the revalidation")
	require.Empty(t, revalidation,
		"revalidation must NOT strike the stale announcing peer on the optimistic-background branch (bitcoin-sv/teranode#4692)")
}

// TestReValidateBlock_QueuedUnstoredBlockStoredByAnotherRoute: a block queued before any route stored
// it is left alone once one has, and every other combination still runs the subtree check.
func TestReValidateBlock_QueuedUnstoredBlockStoredByAnotherRoute(t *testing.T) {
	tests := []struct {
		name                string
		queuedUnstored      bool
		stored              bool
		storedCheckFails    bool
		optimisticallyAdded bool
		wantSubtreeCheck    bool
		wantErr             bool
	}{
		{name: "queued unstored and now stored is left alone", queuedUnstored: true, stored: true, wantSubtreeCheck: false},
		{name: "queued unstored and still unstored is revalidated", queuedUnstored: true, stored: false, wantSubtreeCheck: true},
		{name: "optimistic requeue of a stored block is revalidated", queuedUnstored: false, stored: true, optimisticallyAdded: true, wantSubtreeCheck: true},
		{name: "queued unstored and the stored check fails stops without a subtree check", queuedUnstored: true, storedCheckFails: true, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			initPrometheusMetrics()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			bv, block, _ := newCorruptRevalidationHarness(ctx, t, tt.stored)
			defer bv.StopCaches()

			if tt.storedCheckFails {
				chain, isMock := bv.blockchainClient.(*blockchain.Mock)
				require.True(t, isMock)

				chain.ExpectedCalls = filterMockCalls(chain.ExpectedCalls, "GetBlockExists")
				chain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, errors.NewServiceError("injected stored check failure"))
			}

			err := bv.reValidateBlock(ctx, revalidateBlockData{
				block:               block,
				baseURL:             "test",
				queuedUnstored:      tt.queuedUnstored,
				optimisticallyAdded: tt.optimisticallyAdded,
			})

			require.Zero(t, gateEntryCount(&bv.writeGate), "the block's gate is free once reValidateBlock returns")

			subtreeClient, ok := bv.subtreeValidationClient.(*subtreevalidation.MockSubtreeValidation)
			require.True(t, ok)

			if tt.wantSubtreeCheck {
				subtreeClient.AssertCalled(t, "CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything)

				return
			}

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			subtreeClient.AssertNotCalled(t, "CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// TestProcessRevalidation_WriteGateHeldDoesNotHoldWorker: while another validation holds the
// block's write gate or owns its validation, the worker writes nothing and returns at once, and the
// block is queued again with its flags and no retry spent, only once that validation is done.
func TestProcessRevalidation_WriteGateHeldDoesNotHoldWorker(t *testing.T) {
	initPrometheusMetrics()

	queuedBlock := func(block *model.Block) revalidateBlockData {
		return revalidateBlockData{block: block, baseURL: "test", optimisticallyAdded: true, queuedUnstored: true}
	}
	retryBlock := func(block *model.Block) revalidateBlockData {
		return revalidateBlockData{block: block, baseURL: "test", useFullValidation: true}
	}

	tests := []struct {
		name     string
		item     func(block *model.Block) revalidateBlockData
		inFlight bool
	}{
		{name: "revalidation of a queued block", item: queuedBlock},
		{name: "full validation retry of a block never stored", item: retryBlock},
		{name: "full validation retry while another attempt validates the block", item: retryBlock, inFlight: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			bv, block, _ := newCorruptRevalidationHarness(ctx, t, false)
			defer bv.StopCaches()

			waiting := make(chan struct{}, 1)
			bv.writeGate.onWait = func(chainhash.Hash) { waiting <- struct{}{} }

			var finish func()

			if tt.inFlight {
				attempt := &validationResult{done: make(chan struct{})}
				bv.blocksCurrentlyValidating.Set(*block.Hash(), attempt)
				finish = func() {
					close(attempt.done)
					bv.blocksCurrentlyValidating.Delete(*block.Hash())
				}
			} else {
				holder, err := bv.writeGate.acquire(ctx, *block.Hash())
				require.NoError(t, err)

				finish = holder
			}

			item := tt.item(block)
			bv.processRevalidation(ctx, item)

			subtreeClient, ok := bv.subtreeValidationClient.(*subtreevalidation.MockSubtreeValidation)
			require.True(t, ok)
			subtreeClient.AssertNotCalled(t, "CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything)

			if !tt.inFlight {
				gateAwait(t, waiting, "the re-queue to wait for the gate off the worker")
			}

			require.Empty(t, bv.revalidateBlockChan, "the block was queued again before the other validation was done")

			if tt.inFlight {
				// The gate is free, so only the in-flight attempt holds the re-queue back.
				select {
				case early := <-bv.revalidateBlockChan:
					t.Fatalf("the block was queued again while another attempt still validated it (retries=%d)", early.retries)
				case <-time.After(2 * revalidateFromScratchDelay):
				}
			}

			finish()

			var requeued revalidateBlockData
			select {
			case requeued = <-bv.revalidateBlockChan:
			case <-time.After(5 * time.Second):
				t.Fatal("the block was never queued again after the other validation was done")
			}

			require.Zero(t, requeued.retries, "a busy block must not spend the retry budget")
			require.Equal(t, item, requeued, "the re-queue must keep the block's flags")
			require.Zero(t, gateEntryCount(&bv.writeGate), "the block's gate is free once the re-queue has run")

			if item.useFullValidation {
				// The re-queued retry validates for real: its own busy result has expired.
				err := bv.ValidateBlockWithOptions(ctx, requeued.block, requeued.baseURL, requeued.retryOptions())
				var gateBusy *blockWriteGateBusyError
				require.False(t, errors.As(err, &gateBusy), "the re-queued retry read a busy result: %v", err)

				return
			}

			_ = bv.reValidateBlock(ctx, requeued)
			subtreeClient.AssertCalled(t, "CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			require.Zero(t, gateEntryCount(&bv.writeGate), "the block's gate is free once reValidateBlock returns")
		})
	}
}
